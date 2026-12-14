// Copyright (c) YugabyteDB, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.  You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied.  See the License for the specific language governing permissions and limitations
// under the License.
//

#include "yb/master/cluster_balance_util.h"

#include <algorithm>

#include "yb/gutil/map-util.h"

#include "yb/common/common_net.h"
#include "yb/master/catalog_entity_info.h"
#include "yb/master/master_cluster.pb.h"

#include "yb/util/atomic.h"
#include "yb/util/format.h"
#include "yb/util/status_format.h"
#include "yb/util/sync_point.h"

using std::string;
using std::vector;


DECLARE_int32(leader_balance_threshold);


DECLARE_int32(replication_factor);

DECLARE_bool(allow_leader_balancing_dead_node);

DECLARE_bool(enable_tiered_storage);

namespace yb {
namespace master {

namespace {
Result<bool> IsReplicaConsensusReady(
    const std::string& ts_uuid, const TabletId& tablet_id, const TabletReplica& replica) {
  switch (replica.state) {
    case tablet::NOT_STARTED: FALLTHROUGH_INTENDED;
    case tablet::BOOTSTRAPPING: FALLTHROUGH_INTENDED;
    case tablet::FAILED: FALLTHROUGH_INTENDED;
    case tablet::QUIESCING: FALLTHROUGH_INTENDED;
    case tablet::SHUTDOWN:
      return false;
    case tablet::UNKNOWN: FALLTHROUGH_INTENDED;
    case tablet::RUNNING:
      break;
  }
  VLOG(3) << "Replica " << replica.ToString() << " has " << RaftGroupStatePB_Name(replica.state)
          << " state. Using consensus state (" << PeerMemberType_Name(replica.member_type)
          << ") to determine if it is consensus ready";
  // When a new peer is undergoing remote bootstrap, it fetches data from the rbs source and then
  // opens the table locally (undergoes local bootstrap, starts consensus, switches state from
  // BOOTSTRAPPING to RUNNING). After this point, the leader notices a peer in PRE_VOTER and
  // promotes it to VOTER only if the leader has the required WAL records to catch the peer up.
  //
  // Hence, a peer with state RUNNING but with PRE_VOTER type is still treated and not consensus
  // ready and contributes to ongoing remote boostraps.
  switch (replica.member_type) {
    case consensus::OBSERVER: FALLTHROUGH_INTENDED;
    case consensus::VOTER:
      return true;
    case consensus::PRE_OBSERVER: FALLTHROUGH_INTENDED;
    case consensus::PRE_VOTER:
      return false;
    default:
      return STATUS_FORMAT(
          IllegalState, "Unexpected member type $0 for peer $1 of tablet $2", replica.member_type,
          ts_uuid, tablet_id);
  }
}
}  // namespace

bool CBTabletMetadata::CanAddTSToMissingPlacements(
    const std::shared_ptr<TSDescriptor> ts_descriptor) const {
  for (const auto& under_replicated_ci : under_replicated_placements) {
    VLOG(3) << "Checking if ts " << ts_descriptor->ToString()
            << " is in missing placement " << under_replicated_ci.ShortDebugString();
    // A prefix.
    if (ts_descriptor->MatchesCloudInfo(under_replicated_ci)) {
      VLOG(3) << "TS " << ts_descriptor->permanent_uuid() << " matches";
      return true;
    }
  }
  return false;
}

std::string CBTabletMetadata::ToString() const {
  return YB_STRUCT_TO_STRING(
      running, starting, is_under_replicated, under_replicated_placements,
      is_over_replicated, is_split_parent, over_replicated_tablet_servers, over_max_placements,
      wrong_placement_tablet_servers, removal_pending_tablet_servers, blacklisted_tablet_servers,
      leader_blacklisted_tablet_servers, leader_uuid, leader_stepdown_failures, size);
}

void PerRunState::ResetCounters() {
  tablets_in_wrong_placement_ = 0;
  blacklisted_leaders_ = 0;
  total_table_load_difference_ = 0;
  estimated_data_to_balance_bytes_ = 0;
}

int GlobalLoadState::GetGlobalLoad(const TabletServerId& ts_uuid) const {
  const auto& ts_meta = per_ts_global_meta_.at(ts_uuid);
  return ts_meta.starting_tablets_count + ts_meta.running_tablets_count -
         ts_meta.split_parents_count;
}

int GlobalLoadState::GetGlobalLeaderLoad(const TabletServerId& ts_uuid) const {
  const auto& ts_meta = per_ts_global_meta_.at(ts_uuid);
  return ts_meta.leaders_count;
}

uint64_t GlobalLoadState::GetEstimatedDiskUsedBytes(const TabletServerId& ts_uuid) const {
  const auto it = per_ts_global_meta_.find(ts_uuid);
  // Replaces an unreachable branch: the callers pass a tserver that is in per_ts_global_meta_.
  CHECK(it != per_ts_global_meta_.end()) << "TS " << ts_uuid;
  return it->second.disk_used_bytes + it->second.starting_tablets_size;
}

bool GlobalLoadState::HasFreeDiskSpaceFor(
    const TabletServerId& ts_uuid, uint64_t additional_bytes) const {
  const uint64_t min_free_pct =
      std::min<uint64_t>(FLAGS_load_balancer_min_free_disk_space_pct, 100);
  if (min_free_pct == 0) {
    return true;
  }
  const auto it = per_ts_global_meta_.find(ts_uuid);
  if (it == per_ts_global_meta_.end() || it->second.disk_capacity_bytes == 0) {
    return true;
  }
  const auto capacity = it->second.disk_capacity_bytes;
  const auto max_used_bytes = capacity - capacity * min_free_pct / 100;
  const auto estimated_used_bytes = it->second.disk_used_bytes + it->second.starting_tablets_size;
  return estimated_used_bytes + additional_bytes <= max_used_bytes;
}

std::vector<std::string> GlobalLoadState::DescribeTabletServersLowOnDiskSpace() const {
  std::vector<std::string> descriptions;
  for (const auto& [ts_uuid, ts_meta] : per_ts_global_meta_) {
    if (HasFreeDiskSpaceFor(ts_uuid, 0 /* additional_bytes */)) {
      continue;
    }
    descriptions.push_back(Format("$0 ($1 of $2 bytes in use)", ts_uuid,
        GetEstimatedDiskUsedBytes(ts_uuid), ts_meta.disk_capacity_bytes));
  }
  return descriptions;
}

void GlobalLoadState::ChangeCount(
    CBTabletSet set, const TabletServerId& ts_uuid, int count_delta, int64_t size_delta) {
  auto& meta = per_ts_global_meta_[ts_uuid];
  switch (set) {
    case CBTabletSet::kRunning:
      meta.running_tablets_count += count_delta;
      break;
    case CBTabletSet::kStarting:
      meta.starting_tablets_count += count_delta;
      meta.starting_tablets_size += size_delta;
      ChangePlacementTotal(ts_uuid, &PlacementTotals::starting_tablets, count_delta);
      break;
    case CBTabletSet::kLeaders:
      meta.leaders_count += count_delta;
      break;
    case CBTabletSet::kSplitParents:
      meta.split_parents_count += count_delta;
      break;
  }
  if (count_delta != 0) {
    GlobalLoadChanged(ts_uuid, set == CBTabletSet::kLeaders);
  }
}

void GlobalLoadState::AddSortedLoadTable(
    const TabletServerId& ts_uuid, PerTableLoadState* table_state) {
  sorted_load_tables_[ts_uuid].insert(table_state);
}

void GlobalLoadState::RemoveSortedLoadTable(
    const TabletServerId& ts_uuid, PerTableLoadState* table_state) {
  auto it = sorted_load_tables_.find(ts_uuid);
  if (it != sorted_load_tables_.end() && it->second.erase(table_state) > 0 &&
      it->second.empty()) {
    sorted_load_tables_.erase(it);
  }
}

void GlobalLoadState::GlobalLoadChanged(const TabletServerId& ts_uuid, bool leaders) {
  if (defer_global_load_changes_) {
    deferred_global_load_changes_[leaders].insert(ts_uuid);
    return;
  }
  auto it = sorted_load_tables_.find(ts_uuid);
  if (it == sorted_load_tables_.end()) {
    return;
  }
  // `ts_uuid` can be a reference to an entry of a sorted_load_, which moves below.
  const TabletServerId moved_ts_uuid = ts_uuid;
  for (auto* table_state : it->second) {
    if (leaders) {
      table_state->UpdateSortedLeaderLoad(moved_ts_uuid);
    } else {
      table_state->UpdateSortedLoad(moved_ts_uuid);
    }
  }
}

void GlobalLoadState::SetDeferGlobalLoadChanges(bool defer) {
  defer_global_load_changes_ = defer;
  if (defer) {
    return;
  }
  for (const bool leaders : {false, true}) {
    const auto ts_uuids = std::move(deferred_global_load_changes_[leaders]);
    deferred_global_load_changes_[leaders].clear();
    for (const auto& ts_uuid : ts_uuids) {
      GlobalLoadChanged(ts_uuid, leaders);
    }
  }
}

bool GlobalLoadState::AddToTabletSet(
    CBTabletSet set, const TableId& table_id, const TabletServerId& ts_uuid,
    const TabletId& tablet_id, uint64_t starting_size) {
  const auto set_index = std::to_underlying(set);
  auto& table = table_sets_[table_id];
  if (!table.per_ts[ts_uuid][set_index].emplace(tablet_id, starting_size).second) {
    return false;
  }
  auto& facts = tablet_facts_[tablet_id];
  if (facts.table_id.empty()) {
    SetTabletTable(tablet_id, &facts, table_id);
  }
  facts.in_sets[set_index].push_back(ts_uuid);
  if (table.counted) {
    ChangeCount(set, ts_uuid, 1, starting_size);
  }
  return true;
}

bool GlobalLoadState::RemoveFromTabletSet(
    CBTabletSet set, const TableId& table_id, const TabletServerId& ts_uuid,
    const TabletId& tablet_id) {
  const auto set_index = std::to_underlying(set);
  auto table_it = table_sets_.find(table_id);
  if (table_it == table_sets_.end()) {
    return false;
  }
  auto ts_it = table_it->second.per_ts.find(ts_uuid);
  if (ts_it == table_it->second.per_ts.end()) {
    return false;
  }
  auto& tablets = ts_it->second[set_index];
  auto tablet_it = tablets.find(tablet_id);
  if (tablet_it == tablets.end()) {
    return false;
  }
  const auto starting_size = tablet_it->second;
  tablets.erase(tablet_it);
  auto facts_it = tablet_facts_.find(tablet_id);
  if (facts_it != tablet_facts_.end()) {
    std::erase(facts_it->second.in_sets[set_index], ts_uuid);
  }
  if (table_it->second.counted) {
    ChangeCount(set, ts_uuid, -1, -static_cast<int64_t>(starting_size));
  }
  return true;
}

void GlobalLoadState::SetTableCounted(const TableId& table_id, bool counted) {
  if (!keeps_table_sets_) {
    return;
  }
  auto& table = table_sets_[table_id];
  if (table.counted == counted) {
    return;
  }
  table.counted = counted;
  const int sign = counted ? 1 : -1;
  for (const auto& [ts_uuid, sets] : table.per_ts) {
    for (auto set : CBTabletSetList()) {
      const auto& tablets = sets[std::to_underlying(set)];
      int64_t size = 0;
      for (const auto& [_, starting_size] : tablets) {
        size += starting_size;
      }
      ChangeCount(set, ts_uuid, sign * narrow_cast<int>(tablets.size()), sign * size);
    }
  }
  for (const auto& tablet_id : table.tier_tablets) {
    auto facts_it = tablet_facts_.find(tablet_id);
    if (facts_it == tablet_facts_.end()) {
      continue;
    }
    for (const auto& [ts_uuid, _] : facts_it->second.tier_sources) {
      SetTierMigrationInFlight(tablet_id, ts_uuid, counted);
    }
  }
}

bool GlobalLoadState::TableCounted(const TableId& table_id) const {
  auto it = table_sets_.find(table_id);
  return it != table_sets_.end() && it->second.counted;
}

void GlobalLoadState::SetTierMigrationInFlight(
    const TabletId& tablet_id, const TabletServerId& ts_uuid, bool in_flight) {
  int delta;
  if (in_flight) {
    if (!tier_migrations_in_flight_[ts_uuid].insert(tablet_id).second) {
      return;
    }
    delta = 1;
  } else {
    auto it = tier_migrations_in_flight_.find(ts_uuid);
    if (it == tier_migrations_in_flight_.end() || it->second.erase(tablet_id) == 0) {
      return;
    }
    delta = -1;
  }
  total_tier_migrations_in_flight_ += delta;
  ChangePlacementTotal(ts_uuid, &PlacementTotals::tier_migrations_in_flight, delta);
}

void GlobalLoadState::SetTabletTable(
    const TabletId& tablet_id, TabletFacts* facts, const TableId& table_id) {
  if (!facts->tier_sources.empty()) {
    auto old_table_it = table_sets_.find(facts->table_id);
    if (old_table_it != table_sets_.end()) {
      old_table_it->second.tier_tablets.erase(tablet_id);
    }
    table_sets_[table_id].tier_tablets.insert(tablet_id);
  }
  EraseTableTablet(facts->table_id, tablet_id);
  table_tablets_[table_id].insert(tablet_id);
  facts->table_id = table_id;
  const bool counted = TableCounted(table_id);
  for (const auto& [ts_uuid, _] : facts->tier_sources) {
    SetTierMigrationInFlight(tablet_id, ts_uuid, counted);
  }
}

void GlobalLoadState::EraseTableTablet(const TableId& table_id, const TabletId& tablet_id) {
  auto it = table_tablets_.find(table_id);
  if (it != table_tablets_.end() && it->second.erase(tablet_id) > 0 && it->second.empty()) {
    table_tablets_.erase(it);
  }
}

const std::unordered_set<TabletId>* GlobalLoadState::TabletsOfTable(
    const TableId& table_id) const {
  auto it = table_tablets_.find(table_id);
  return it == table_tablets_.end() ? nullptr : &it->second;
}

bool GlobalLoadState::IsTabletRunning(const TabletId& tablet_id) const {
  auto it = tablet_facts_.find(tablet_id);
  return it != tablet_facts_.end() && it->second.running;
}

std::shared_ptr<const TabletReplicaMap> GlobalLoadState::TabletReplicas(
    const TabletId& tablet_id) const {
  auto it = tablet_facts_.find(tablet_id);
  return it == tablet_facts_.end() ? nullptr : it->second.replicas;
}

void GlobalLoadState::ChangePlacementTotal(
    const TabletServerId& ts_uuid, int PlacementTotals::* total, int delta) {
  auto it = ts_placement_uuid_.find(ts_uuid);
  if (it != ts_placement_uuid_.end()) {
    placement_totals_[it->second].*total += delta;
  }
}

void GlobalLoadState::SetTabletServerPlacement(
    const TabletServerId& ts_uuid, const std::optional<std::string>& placement_uuid) {
  const int starting_tablets = per_ts_global_meta_[ts_uuid].starting_tablets_count;
  const int tier_migrations = TierMigrationsInFlightOn(ts_uuid);
  ChangePlacementTotal(ts_uuid, &PlacementTotals::starting_tablets, -starting_tablets);
  ChangePlacementTotal(ts_uuid, &PlacementTotals::tier_migrations_in_flight, -tier_migrations);
  if (!placement_uuid) {
    ts_placement_uuid_.erase(ts_uuid);
    return;
  }
  ts_placement_uuid_[ts_uuid] = *placement_uuid;
  ChangePlacementTotal(ts_uuid, &PlacementTotals::starting_tablets, starting_tablets);
  ChangePlacementTotal(ts_uuid, &PlacementTotals::tier_migrations_in_flight, tier_migrations);
}

int GlobalLoadState::TotalStartingTablets() const {
  if (!keeps_table_sets_) {
    return total_starting_tablets_;
  }
  auto it = placement_totals_.find(pass_placement_uuid_);
  return it == placement_totals_.end() ? 0 : it->second.starting_tablets;
}

int GlobalLoadState::TotalTierMigrationsInFlight() const {
  if (!keeps_table_sets_) {
    return total_tier_migrations_in_flight_;
  }
  auto it = placement_totals_.find(pass_placement_uuid_);
  return it == placement_totals_.end() ? 0 : it->second.tier_migrations_in_flight;
}

void GlobalLoadState::SetTierMigrationSource(
    const TabletId& tablet_id, const TabletServerId& ts_uuid, uint8_t source, bool on) {
  auto facts_it = tablet_facts_.find(tablet_id);
  if (facts_it == tablet_facts_.end()) {
    if (!on) {
      return;
    }
    facts_it = tablet_facts_.try_emplace(tablet_id).first;
  }
  auto& sources = facts_it->second.tier_sources;
  auto sources_it = sources.find(ts_uuid);
  const uint8_t old_mask = sources_it == sources.end() ? 0 : sources_it->second;
  const auto new_mask = static_cast<uint8_t>(on ? old_mask | source : old_mask & ~source);
  if (new_mask == old_mask) {
    return;
  }
  if (new_mask == 0) {
    sources.erase(sources_it);
  } else {
    sources[ts_uuid] = new_mask;
  }
  const auto& table_id = facts_it->second.table_id;
  if (!table_id.empty()) {
    auto& tier_tablets = table_sets_[table_id].tier_tablets;
    if (sources.empty()) {
      tier_tablets.erase(tablet_id);
    } else {
      tier_tablets.insert(tablet_id);
    }
  }
  SetTierMigrationInFlight(tablet_id, ts_uuid, new_mask != 0 && TableCounted(table_id));
}

void GlobalLoadState::ClearTierMigrations(const TabletId& tablet_id, TabletFacts* facts) {
  const auto sources = facts->tier_sources;
  for (const auto& [ts_uuid, mask] : sources) {
    SetTierMigrationSource(tablet_id, ts_uuid, mask, false /* on */);
  }
}

void GlobalLoadState::SetTableSkipped(const TableId& table_id, size_t num_tablets) {
  if (!keeps_table_sets_) {
    num_tablets_in_skipped_tables_ += num_tablets;
    return;
  }
  auto& table = table_sets_[table_id];
  num_tablets_in_skipped_tables_ += num_tablets;
  num_tablets_in_skipped_tables_ -= table.skipped_tablets;
  table.skipped_tablets = num_tablets;
}

void GlobalLoadState::SetTabletState(
    const TabletId& tablet_id, const TableId& table_id, bool running, bool hidden,
    const std::vector<TabletId>& split_children) {
  auto& facts = tablet_facts_[tablet_id];
  if (facts.table_id != table_id) {
    // The sets are per table: take the tablet out of the sets of the old table first.
    for (auto set : CBTabletSetList()) {
      const auto ts_uuids = facts.in_sets[std::to_underlying(set)];
      for (const auto& ts_uuid : ts_uuids) {
        RemoveFromTabletSet(set, facts.table_id, ts_uuid, tablet_id);
      }
    }
    SetTabletTable(tablet_id, &facts, table_id);
  }
  facts.running = running;
  facts.hidden = hidden;
  for (const auto& child_id : facts.split_children) {
    auto it = split_parent_of_.find(child_id);
    if (it != split_parent_of_.end() && it->second == tablet_id) {
      split_parent_of_.erase(it);
    }
  }
  facts.split_children = split_children;
  for (const auto& child_id : split_children) {
    split_parent_of_[child_id] = tablet_id;
  }
  UpdateTabletSets(tablet_id);
  UpdateSplitParentOf(tablet_id);
}

void GlobalLoadState::SetTabletReplicas(
    const TabletId& tablet_id, std::shared_ptr<const TabletReplicaMap> replicas) {
  auto& facts = tablet_facts_[tablet_id];
  if (facts.replicas) {
    for (const auto& [ts_uuid, _] : *facts.replicas) {
      ts_tablets_[ts_uuid].erase(tablet_id);
    }
  }
  facts.replicas = std::move(replicas);
  if (facts.replicas) {
    for (const auto& [ts_uuid, _] : *facts.replicas) {
      ts_tablets_[ts_uuid].insert(tablet_id);
    }
  }
  UpdateTabletSets(tablet_id);
}

bool GlobalLoadState::UpdateDeadTServer(const TabletServerId& ts_uuid) {
  const auto& ts_desc = FindTsDesc(ts_uuid);
  const bool dead = ts_desc && check_ts_liveness_ && !ts_desc->IsLiveAndHasReported() &&
                    !blacklisted_servers_.contains(ts_uuid);
  return dead ? dead_tservers_.insert(ts_uuid).second : dead_tservers_.erase(ts_uuid) > 0;
}

const std::unordered_set<TabletId>* GlobalLoadState::TabletsOf(
    const TabletServerId& ts_uuid) const {
  auto it = ts_tablets_.find(ts_uuid);
  return it == ts_tablets_.end() ? nullptr : &it->second;
}

CBTabletReplicaState GlobalLoadState::TabletReplicaState(
    const TabletId& tablet_id, ReplicaType type, const std::string& placement_uuid,
    const std::string& live_placement_uuid) const {
  CBTabletReplicaState result;
  auto it = tablet_facts_.find(tablet_id);
  if (it == tablet_facts_.end() || !it->second.running || !it->second.replicas) {
    return result;
  }
  const auto& facts = it->second;
  const auto in_cluster = [&](const TSDescriptorPtr& desc) {
    const bool in_live_placement = desc->placement_uuid() == live_placement_uuid;
    return type == ReplicaType::kLive
        ? in_live_placement : !in_live_placement && desc->placement_uuid() == placement_uuid;
  };
  TabletServerId leader_uuid;
  for (const auto& [ts_uuid, replica] : *facts.replicas) {
    if (replica.role == PeerRole::LEADER) {
      leader_uuid = ts_uuid;
    }
    const auto& ts_desc = FindTsDesc(ts_uuid);
    if (!ts_desc) {
      // The descriptor of the replica is of a tablet server that was replaced, or that
      // registered and is not in ts_descs_ yet.
      const auto replica_ts_desc = replica.ts_desc.lock();
      if (replica_ts_desc && in_cluster(replica_ts_desc) && !result.unknown_ts) {
        result.unknown_ts = ts_uuid;
      }
      continue;
    }
    if (replica.ts_desc.expired() || !in_cluster(ts_desc)) {
      continue;
    }
    ++result.replica_count;
    result.replica_on.push_back(ts_uuid);
    // Tiered storage: a replica the tserver is moving toward its target (IN_PROGRESS) counts
    // against the migration caps until the tserver reports it on the target tier, converged (DONE)
    // or gave up (FAILED). NONE is a replica not open yet (still bootstrapping, or a FAILED peer)
    // or one no pass has scanned since its tserver started, so nothing is moving it; DONE with
    // another current tier is a replica on a tserver with no disk on its target, which runs on
    // its home disk and never moves. Neither, like a replica on a dead tserver, may hold a slot.
    // The Raft state is not consulted: a follower is UNKNOWN here for a heartbeat after every term
    // or config change, and its migration does not pause for that.
    if (!replica.target_storage_tier.empty() &&
        replica.current_storage_tier != replica.target_storage_tier &&
        replica.tier_migration_state == tserver::TierMigrationStatusPB::IN_PROGRESS &&
        ts_desc->HasStorageTier(replica.target_storage_tier) &&
        (!check_ts_liveness_ || ts_desc->IsLiveAndHasReported())) {
      result.tier_migration_in_progress = true;
    }
    if (dead_tservers_.contains(ts_uuid)) {
      result.on_dead_ts = true;
      result.dead_ts = ts_uuid;
    }
    if (replica.role == PeerRole::LEADER) {
      result.leaders.emplace_back(ts_uuid, replica.fs_data_dir);
    }
    auto ready = IsReplicaConsensusReady(ts_uuid, tablet_id, replica);
    if (!ready.ok()) {
      if (result.replica_error.ok()) {
        result.replica_error = ready.status();
      }
      continue;
    }
    if (*ready) {
      result.running.emplace_back(ts_uuid, replica.fs_data_dir);
    } else {
      result.starting.push_back(ts_uuid);
      result.starting_on.emplace_back(ts_uuid, replica.fs_data_dir);
    }
    if (replica.should_disable_lb_move) {
      result.disabled_on.push_back(ts_uuid);
    }
    if (blacklisted_servers_.contains(ts_uuid)) {
      result.blacklisted.push_back(ts_uuid);
    }
    if (replica.role == PeerRole::LEADER && leader_blacklisted_servers_.contains(ts_uuid)) {
      result.leader_blacklisted.push_back(ts_uuid);
    }
  }

  // The same steps as the pending tasks in ClusterLoadBalancer::AnalyzeTablets and
  // CountPendingTasks did in each run.
  const auto& add_ts = facts.pending_task_ts[std::to_underlying(
      ClusterBalancerTaskType::kAddReplica)];
  const auto& remove_ts = facts.pending_task_ts[std::to_underlying(
      ClusterBalancerTaskType::kRemoveReplica)];
  const auto& stepdown_ts = facts.pending_task_ts[std::to_underlying(
      ClusterBalancerTaskType::kStepDownLeader)];
  const auto on_ts = [](const TabletServerId& ts_uuid) {
    return [&ts_uuid](const auto& ts_and_path) { return ts_and_path.first == ts_uuid; };
  };
  if (remove_ts) {
    result.pending_remove_not_running = std::erase_if(result.running, on_ts(*remove_ts)) == 0;
    // With no running replica there, the run leaves the table out.
    if (!result.pending_remove_not_running) {
      result.removal_pending = *remove_ts;
      if (leader_uuid == *remove_ts) {
        std::erase_if(result.leaders, on_ts(*remove_ts));
        leader_uuid.clear();
      }
    }
  }
  if (stepdown_ts) {
    result.pending_stepdown_leader_unknown = !FindTsDesc(leader_uuid);
    std::erase_if(result.leaders, on_ts(leader_uuid));
    if (!stepdown_ts->empty() && FindTsDesc(*stepdown_ts)) {
      result.leaders.emplace_back(*stepdown_ts, "");
    }
    leader_uuid = *stepdown_ts;
  }
  result.leader_uuid = leader_uuid;
  if (add_ts && FindTsDesc(*add_ts) &&
      std::ranges::find(result.starting, *add_ts) == result.starting.end()) {
    result.starting.push_back(*add_ts);
  }
  return result;
}

void GlobalLoadState::UpdateTabletSetsOf(const TabletServerId& ts_uuid) {
  auto it = ts_tablets_.find(ts_uuid);
  if (it == ts_tablets_.end()) {
    return;
  }
  for (const auto& tablet_id : it->second) {
    UpdateTabletSets(tablet_id);
  }
}

void GlobalLoadState::SetTabletTask(
    const TabletId& tablet_id, ClusterBalancerTaskType task_type, const TabletServerId& ts_uuid,
    bool added) {
  if (task_type == ClusterBalancerTaskType::kAlterTabletTier) {
    SetTierMigrationSource(tablet_id, ts_uuid, kTierPendingTask, added);
    return;
  }
  auto& pending_ts = tablet_facts_[tablet_id].pending_task_ts[std::to_underlying(task_type)];
  if (added) {
    pending_ts = ts_uuid;
  } else if (pending_ts && *pending_ts == ts_uuid) {
    pending_ts.reset();
  } else {
    return;
  }
  UpdateTabletSets(tablet_id);
}

void GlobalLoadState::RemoveTablet(const TabletId& tablet_id) {
  auto facts_it = tablet_facts_.find(tablet_id);
  if (facts_it == tablet_facts_.end()) {
    return;
  }
  auto& facts = facts_it->second;
  for (auto set : CBTabletSetList()) {
    const auto ts_uuids = facts.in_sets[std::to_underlying(set)];
    for (const auto& ts_uuid : ts_uuids) {
      RemoveFromTabletSet(set, facts.table_id, ts_uuid, tablet_id);
    }
  }
  for (const auto& child_id : facts.split_children) {
    auto it = split_parent_of_.find(child_id);
    if (it != split_parent_of_.end() && it->second == tablet_id) {
      split_parent_of_.erase(it);
    }
  }
  ClearTierMigrations(tablet_id, &facts);
  if (facts.replicas) {
    for (const auto& [ts_uuid, _] : *facts.replicas) {
      ts_tablets_[ts_uuid].erase(tablet_id);
    }
  }
  EraseTableTablet(facts.table_id, tablet_id);
  tablet_facts_.erase(facts_it);
  UpdateSplitParentOf(tablet_id);
}

const TableId& GlobalLoadState::TableOfTablet(const TabletId& tablet_id) const {
  static const TableId kNoTable;
  auto it = tablet_facts_.find(tablet_id);
  return it == tablet_facts_.end() ? kNoTable : it->second.table_id;
}

const std::string* GlobalLoadState::PlacementUuidOf(const TabletServerId& ts_uuid) const {
  auto it = ts_placement_uuid_.find(ts_uuid);
  return it == ts_placement_uuid_.end() ? nullptr : &it->second;
}

std::unordered_set<TableId> GlobalLoadState::TablesWithReplicasIn(
    const std::string& placement_uuid, const std::string& live_placement_uuid) const {
  std::unordered_set<TableId> tables;
  for (const auto& [ts_uuid, tablets] : ts_tablets_) {
    const auto* ts_placement_uuid = PlacementUuidOf(ts_uuid);
    // The same rule as PerTableLoadState::UpdateSortedLoadMember for a read replica cluster.
    if (ts_placement_uuid &&
        (*ts_placement_uuid == live_placement_uuid ||
         (!ts_placement_uuid->empty() && *ts_placement_uuid != placement_uuid))) {
      continue;
    }
    for (const auto& tablet_id : tablets) {
      const auto& table_id = TableOfTablet(tablet_id);
      if (!table_id.empty()) {
        tables.insert(table_id);
      }
    }
  }
  return tables;
}

void GlobalLoadState::ClearTablets() {
  for (auto& [_, table] : table_sets_) {
    table.per_ts.clear();
    table.tier_tablets.clear();
  }
  tablet_facts_.clear();
  table_tablets_.clear();
  ts_tablets_.clear();
  split_parent_of_.clear();
  // The balancer's records of AlterTabletTier come back when the pass sees them again.
  tier_migrations_in_flight_.clear();
  total_tier_migrations_in_flight_ = 0;
  for (auto& [_, totals] : placement_totals_) {
    totals = PlacementTotals();
  }
  for (auto& [_, meta] : per_ts_global_meta_) {
    meta.running_tablets_count = 0;
    meta.starting_tablets_count = 0;
    meta.starting_tablets_size = 0;
    meta.leaders_count = 0;
    meta.split_parents_count = 0;
  }
}

void GlobalLoadState::ResetForPass() {
  activity_info_ = ClusterBalancerActivityInfo();
}

bool GlobalLoadState::AddPendingTask(const TableId& table_id, PendingTask pending_task) {
  auto& tasks = pending_tasks_[table_id];
  for (const auto& existing : tasks) {
    if (existing.task == pending_task.task) {
      return false;
    }
  }
  tasks.push_back(std::move(pending_task));
  return true;
}

std::optional<GlobalLoadState::PendingTask> GlobalLoadState::RemovePendingTask(
    const TableId& table_id, const RetryingRpcTask* task) {
  auto tasks_it = pending_tasks_.find(table_id);
  if (tasks_it == pending_tasks_.end()) {
    return std::nullopt;
  }
  auto& tasks = tasks_it->second;
  auto it = std::find_if(tasks.begin(), tasks.end(), [task](const PendingTask& pending_task) {
    return pending_task.task.get() == task;
  });
  if (it == tasks.end()) {
    return std::nullopt;
  }
  auto removed = std::move(*it);
  tasks.erase(it);
  if (tasks.empty()) {
    pending_tasks_.erase(tasks_it);
  }
  return removed;
}

const GlobalLoadState::PendingTask* GlobalLoadState::FindPendingTask(
    const TableId& table_id, ClusterBalancerTaskType task_type, const TabletId& tablet_id,
    const TabletServerId* ts_uuid) const {
  auto tasks_it = pending_tasks_.find(table_id);
  if (tasks_it == pending_tasks_.end()) {
    return nullptr;
  }
  for (const auto& pending_task : tasks_it->second) {
    if (pending_task.task_type == task_type && pending_task.tablet_id == tablet_id &&
        (!ts_uuid || pending_task.ts_uuid == *ts_uuid)) {
      return &pending_task;
    }
  }
  return nullptr;
}

void PerTableLoadState::SetPendingTask(
    ClusterBalancerTaskType task_type, const TabletId& tablet_id, const TabletServerId& ts_uuid,
    bool added) {
  if (task_type == ClusterBalancerTaskType::kAlterTabletTier) {
    if (added) {
      pending_tier_migration_tasks_[tablet_id].insert(ts_uuid);
      return;
    }
    auto it = pending_tier_migration_tasks_.find(tablet_id);
    if (it != pending_tier_migration_tasks_.end() && it->second.erase(ts_uuid) &&
        it->second.empty()) {
      pending_tier_migration_tasks_.erase(it);
    }
    return;
  }
  auto& tasks =
      task_type == ClusterBalancerTaskType::kAddReplica ? pending_add_replica_tasks_[table_id_]
      : task_type == ClusterBalancerTaskType::kRemoveReplica
          ? pending_remove_replica_tasks_[table_id_]
          : pending_stepdown_leader_tasks_[table_id_];
  if (added) {
    tasks[tablet_id] = ts_uuid;
  } else {
    tasks.erase(tablet_id);
  }
}

bool GlobalLoadState::IsSplitParent(const TabletFacts& facts) const {
  return facts.running && !facts.hidden &&
      std::ranges::any_of(facts.split_children, [this, &facts](const auto& child_id) {
        auto it = tablet_facts_.find(child_id);
        return it != tablet_facts_.end() && it->second.running &&
               it->second.table_id == facts.table_id;
      });
}

bool GlobalLoadState::IsSplitParent(const TabletId& tablet_id) const {
  auto it = tablet_facts_.find(tablet_id);
  return it != tablet_facts_.end() && IsSplitParent(it->second);
}

const TabletId* GlobalLoadState::SplitParentOf(const TabletId& tablet_id) const {
  auto it = split_parent_of_.find(tablet_id);
  return it == split_parent_of_.end() ? nullptr : &it->second;
}

uint64_t GlobalLoadState::TabletSize(const TabletId& tablet_id) const {
  auto it = tablet_facts_.find(tablet_id);
  if (it == tablet_facts_.end() || !it->second.replicas) {
    return 0;
  }
  uint64_t size = 0;
  for (const auto& [_, replica] : *it->second.replicas) {
    size = std::max<uint64_t>(size, replica.drive_info.total_size);
  }
  return size;
}

const LeaderStepDownFailureTimes* GlobalLoadState::LeaderStepDownFailures(
    const TabletId& tablet_id) const {
  auto it = tablet_facts_.find(tablet_id);
  return it == tablet_facts_.end() ? nullptr : &it->second.leader_stepdown_failures;
}

void GlobalLoadState::SetLeaderStepDownFailure(
    const TabletId& tablet_id, const TabletServerId& ts_uuid, MonoTime failure_time) {
  auto it = tablet_facts_.find(tablet_id);
  if (it != tablet_facts_.end()) {
    it->second.leader_stepdown_failures[ts_uuid] = failure_time;
  }
}

namespace {

void EraseFailure(
    LeaderStepDownFailureTimes* failures, const TabletServerId& ts_uuid, MonoTime failure_time) {
  auto it = failures->find(ts_uuid);
  if (it != failures->end() && it->second == failure_time) {
    failures->erase(it);
  }
}

} // namespace

void GlobalLoadState::EraseLeaderStepDownFailure(
    const TabletId& tablet_id, const TabletServerId& ts_uuid, MonoTime failure_time) {
  auto it = tablet_facts_.find(tablet_id);
  if (it != tablet_facts_.end()) {
    EraseFailure(&it->second.leader_stepdown_failures, ts_uuid, failure_time);
  }
}

void GlobalLoadState::UpdateSplitParentOf(const TabletId& tablet_id) {
  auto it = split_parent_of_.find(tablet_id);
  if (it != split_parent_of_.end() && tablet_facts_.contains(it->second)) {
    UpdateTabletSets(it->second);
  }
}

// The same rules as ClusterLoadBalancer::CountPendingTasks, ClusterLoadBalancer::AnalyzeTablets
// and PerTableLoadState::UpdateTablet, for one tablet and for the tablet servers of all
// placements.
void GlobalLoadState::UpdateTabletSets(const TabletId& tablet_id) {
  auto& facts = tablet_facts_[tablet_id];
  // For each set: tablet server -> size counted in starting_tablets_size.
  CBTabletSetArray<std::unordered_map<TabletServerId, uint64_t>> wanted;
  auto& running = wanted[std::to_underlying(CBTabletSet::kRunning)];
  auto& starting = wanted[std::to_underlying(CBTabletSet::kStarting)];
  auto& leaders = wanted[std::to_underlying(CBTabletSet::kLeaders)];
  auto& split_parents = wanted[std::to_underlying(CBTabletSet::kSplitParents)];

  if (!facts.table_id.empty()) {
    const auto& add_ts = facts.pending_task_ts[std::to_underlying(
        ClusterBalancerTaskType::kAddReplica)];
    const auto& remove_ts = facts.pending_task_ts[std::to_underlying(
        ClusterBalancerTaskType::kRemoveReplica)];
    const auto& stepdown_ts = facts.pending_task_ts[std::to_underlying(
        ClusterBalancerTaskType::kStepDownLeader)];
    // CBTabletMetadata::GetSizeOrDefault.
    const uint64_t default_size = 1_GB;

    // A pending add is counted before the size of the tablet is known.
    if (add_ts) {
      starting.emplace(*add_ts, default_size);
    }
    TabletServerId leader_uuid;
    if (facts.running && facts.replicas) {
      uint64_t size = 0;
      for (const auto& [ts_uuid, replica] : *facts.replicas) {
        if (replica.role == PeerRole::LEADER) {
          leader_uuid = ts_uuid;
        }
        size = std::max(size, replica.drive_info.total_size);
        if (replica.ts_desc.expired()) {
          continue;
        }
        if (replica.role == PeerRole::LEADER) {
          leaders.emplace(ts_uuid, 0);
        }
        auto ready = IsReplicaConsensusReady(ts_uuid, tablet_id, replica);
        if (!ready.ok()) {
          continue;
        }
        if (*ready) {
          running.emplace(ts_uuid, 0);
        } else {
          starting.emplace(ts_uuid, size == 0 ? default_size : size);
        }
      }
    }
    if (remove_ts) {
      running.erase(*remove_ts);
      if (leader_uuid == *remove_ts) {
        leaders.erase(*remove_ts);
        leader_uuid.clear();
      }
    }
    if (stepdown_ts) {
      leaders.erase(leader_uuid);
      // An empty tablet server: the leader steps down and the next leader is not known.
      if (!stepdown_ts->empty()) {
        leaders.emplace(*stepdown_ts, 0);
      }
    }
    if (IsSplitParent(facts)) {
      for (const auto& [ts_uuid, _] : running) {
        split_parents.emplace(ts_uuid, 0);
      }
      for (const auto& [ts_uuid, _] : starting) {
        split_parents.emplace(ts_uuid, 0);
      }
    }
  }

  for (auto set : CBTabletSetList()) {
    const auto set_index = std::to_underlying(set);
    const auto current = facts.in_sets[set_index];
    for (const auto& ts_uuid : current) {
      if (!wanted[set_index].contains(ts_uuid)) {
        RemoveFromTabletSet(set, facts.table_id, ts_uuid, tablet_id);
      }
    }
    for (const auto& [ts_uuid, starting_size] : wanted[set_index]) {
      if (AddToTabletSet(set, facts.table_id, ts_uuid, tablet_id, starting_size)) {
        continue;
      }
      if (set == CBTabletSet::kStarting &&
          table_sets_[facts.table_id].per_ts[ts_uuid][set_index][tablet_id] != starting_size) {
        RemoveFromTabletSet(set, facts.table_id, ts_uuid, tablet_id);
        AddToTabletSet(set, facts.table_id, ts_uuid, tablet_id, starting_size);
      }
    }
  }

  // The replicas that report a tier migration in flight: the same rule as
  // PerTableLoadState::UpdateTablet.
  std::set<TabletServerId> reported;
  if (!facts.table_id.empty() && facts.running && facts.replicas) {
    for (const auto& [ts_uuid, replica] : *facts.replicas) {
      auto ts_desc = replica.ts_desc.lock();
      if (ts_desc && !replica.target_storage_tier.empty() &&
          replica.current_storage_tier != replica.target_storage_tier &&
          replica.tier_migration_state == tserver::TierMigrationStatusPB::IN_PROGRESS &&
          ts_desc->HasStorageTier(replica.target_storage_tier) &&
          (!check_ts_liveness_ || ts_desc->IsLiveAndHasReported())) {
        reported.insert(ts_uuid);
      }
    }
  }
  const auto sources = facts.tier_sources;
  for (const auto& [ts_uuid, mask] : sources) {
    if ((mask & kTierReported) && !reported.contains(ts_uuid)) {
      SetTierMigrationSource(tablet_id, ts_uuid, kTierReported, false /* on */);
    }
  }
  for (const auto& ts_uuid : reported) {
    SetTierMigrationSource(tablet_id, ts_uuid, kTierReported, true /* on */);
  }
}

PerTableLoadState::PerTableLoadState(GlobalLoadState* global_state)
    : global_state_(global_state) {}

PerTableLoadState::~PerTableLoadState() {
  ClearSortedLoad();
  if (cluster_sets_) {
    cluster_sets_->missing_replicas.erase(this);
    cluster_sets_->to_check.erase(this);
    cluster_sets_->metrics_changed.erase(this);
    cluster_sets_->run_data.erase(this);
    auto& metrics = cluster_sets_->metrics;
    metrics.load_difference -= counted_metrics_.load_difference;
    metrics.data_to_balance_bytes -= counted_metrics_.data_to_balance_bytes;
    metrics.tablets_in_wrong_placement -= counted_metrics_.tablets_in_wrong_placement;
    metrics.blacklisted_leaders -= counted_metrics_.blacklisted_leaders;
  }
}

void PerTableLoadState::SetClusterSets(ClusterTableSets* cluster_sets) {
  cluster_sets_ = cluster_sets;
  MissingReplicasChanged();
  CheckSetsChanged();
  MetricsChanged();
  if (!tablets_added_.empty() || skipped_by_run_ || has_replicas_this_run_) {
    RunDataChanged();
  }
}

bool PerTableLoadState::skipped() const {
  return skipped_by_events_ || skipped_by_run_ ||
         (cluster_type_ == ReplicaType::kReadOnly && global_state_->keeps_table_sets_ &&
          !has_read_replica_placement_ && !has_replicas_this_run_);
}

void PerTableLoadState::SetSkippedByEvents(bool skipped) {
  if (skipped_by_events_ == skipped) {
    return;
  }
  skipped_by_events_ = skipped;
  MetricsChanged();
}

void PerTableLoadState::SetSkippedByRun(bool skipped) {
  if (skipped_by_run_ == skipped) {
    return;
  }
  skipped_by_run_ = skipped;
  MetricsChanged();
  if (skipped) {
    RunDataChanged();
  }
}

void PerTableLoadState::SetHasReplicasThisRun(bool has_replicas) {
  if (has_replicas_this_run_ == has_replicas) {
    return;
  }
  has_replicas_this_run_ = has_replicas;
  MetricsChanged();
  if (has_replicas) {
    RunDataChanged();
  }
}

void PerTableLoadState::SetHasReadReplicaPlacement(bool has_placement) {
  if (has_read_replica_placement_ == has_placement) {
    return;
  }
  has_read_replica_placement_ = has_placement;
  MetricsChanged();
}

void PerTableLoadState::MissingReplicasChanged() {
  if (!cluster_sets_) {
    return;
  }
  if (tablets_missing_replicas_.empty()) {
    cluster_sets_->missing_replicas.erase(this);
  } else {
    cluster_sets_->missing_replicas.insert(this);
  }
}

void PerTableLoadState::CheckSetsChanged() {
  if (!cluster_sets_) {
    return;
  }
  if (tablets_on_unknown_ts_.empty() && tablets_with_tier_migration_.empty() &&
      tablets_on_dead_ts_.empty() && tablets_with_replica_error_.empty() &&
      tablets_with_starting_replica_.empty()) {
    cluster_sets_->to_check.erase(this);
  } else {
    cluster_sets_->to_check.insert(this);
  }
}

void PerTableLoadState::MetricsChanged() {
  if (cluster_sets_) {
    cluster_sets_->metrics_changed.insert(this);
  }
}

void PerTableLoadState::RunDataChanged() {
  if (cluster_sets_) {
    cluster_sets_->run_data.insert(this);
  }
}

void PerTableLoadState::ResetLoadEstimate() {
  load_estimate_.reset();
  MetricsChanged();
}

bool PerTableLoadState::CompareLoad(
    const TabletServerId& a, const TabletServerId& b, optional_ref<const TabletId> tablet_id) {
  auto load_a = GetLoad(a);
  auto load_b = GetLoad(b);
  if (load_a != load_b) {
    return load_a < load_b;
  }
  // Use global load as a heuristic to help break ties.
  load_a = global_state_->GetGlobalLoad(a);
  load_b = global_state_->GetGlobalLoad(b);
  if (load_a != load_b) {
    return load_a < load_b;
  }
  if (tablet_id) {
    load_a = GetTabletDriveLoad(a, *tablet_id);
    load_b = GetTabletDriveLoad(b, *tablet_id);
    if (load_a != load_b) {
      return load_a < load_b;
    }
  }
  return a < b;
}

const CBTabletServerMetadata& PerTableLoadState::TsMeta(const TabletServerId& ts_uuid) const {
  static const CBTabletServerMetadata kEmpty;
  auto it = per_ts_meta_.find(ts_uuid);
  return it == per_ts_meta_.end() ? kEmpty : it->second;
}

const TSDescriptorPtr& PerTableLoadState::TsDesc(const TabletServerId& ts_uuid) const {
  auto it = per_ts_meta_.find(ts_uuid);
  return it == per_ts_meta_.end() ? global_state_->FindTsDesc(ts_uuid) : it->second.descriptor;
}

CBTabletServerMetadata* PerTableLoadState::GetOrAddTsMeta(const TabletServerId& ts_uuid) {
  auto it = per_ts_meta_.find(ts_uuid);
  if (it == per_ts_meta_.end()) {
    const auto& ts_desc = global_state_->FindTsDesc(ts_uuid);
    if (!ts_desc) {
      return nullptr;
    }
    it = per_ts_meta_.try_emplace(ts_uuid).first;
    it->second.descriptor = ts_desc;
  }
  return &it->second;
}

CBTabletMetadata& PerTableLoadState::AddRunningTablet(const TabletId& tablet_id) {
  auto& tablet_meta = per_tablet_meta_[tablet_id];
  if (!tablet_meta.counted_as_running) {
    tablet_meta.counted_as_running = true;
    ++num_running_tablets_;
    ResetLoadEstimate();
    tablet_meta.size = global_state_->TabletSize(tablet_id);
    tablet_meta.is_split_parent = global_state_->IsSplitParent(tablet_id);
    total_tablet_size_ += tablet_meta.size;
    if (tablet_meta.is_split_parent) {
      ++num_split_parents_;
    }
    UpdateAverageTabletSize();
    if (const auto* failures = global_state_->LeaderStepDownFailures(tablet_id)) {
      tablet_meta.leader_stepdown_failures = *failures;
    }
    UpdateTabletReplicaCounts(tablet_id);
  }
  return tablet_meta;
}

void PerTableLoadState::TakeOutOfTsSets(
    const TabletServerId& ts_uuid, const TabletId& tablet_id) {
  auto ts_it = per_ts_meta_.find(ts_uuid);
  if (ts_it == per_ts_meta_.end()) {
    return;
  }
  auto& ts_meta = ts_it->second;
  if (ts_meta.running_tablets.erase(tablet_id) > 0) {
    --total_running_;
  }
  if (ts_meta.starting_tablets.erase(tablet_id) > 0) {
    --total_starting_;
  }
  ts_meta.leaders.erase(tablet_id);
  ts_meta.split_parent_tablets.erase(tablet_id);
  for (auto* paths : {&ts_meta.path_to_tablets, &ts_meta.path_to_leaders}) {
    std::erase_if(*paths, [&tablet_id](auto& path_and_tablets) {
      return path_and_tablets.second.erase(tablet_id) > 0 && path_and_tablets.second.empty();
    });
  }
}

void PerTableLoadState::UpdateTabletReplicaCounts(const TabletId& tablet_id) {
  auto meta_it = per_tablet_meta_.find(tablet_id);
  if (meta_it == per_tablet_meta_.end()) {
    return;
  }
  auto& tablet_meta = meta_it->second;
  static const CBTabletReplicaState kNoReplicas;
  auto state_it = tablet_replica_states_.find(tablet_id);
  const auto& replica_state =
      state_it == tablet_replica_states_.end() ? kNoReplicas : state_it->second;
  tablet_meta.running = narrow_cast<int>(replica_state.running.size());
  tablet_meta.starting = narrow_cast<int>(replica_state.starting.size());
  tablet_meta.leader_uuid = replica_state.leader_uuid;
  tablet_meta.blacklisted_tablet_servers.clear();
  tablet_meta.blacklisted_tablet_servers.insert(
      replica_state.blacklisted.begin(), replica_state.blacklisted.end());
  tablet_meta.leader_blacklisted_tablet_servers.clear();
  tablet_meta.leader_blacklisted_tablet_servers.insert(
      replica_state.leader_blacklisted.begin(), replica_state.leader_blacklisted.end());
  if (tablet_meta.has_badly_placed_leader()) {
    tablets_with_badly_placed_leaders_.insert(tablet_id);
  } else {
    tablets_with_badly_placed_leaders_.erase(tablet_id);
  }
  tablet_meta.removal_pending_tablet_servers.clear();
  if (replica_state.removal_pending) {
    tablet_meta.removal_pending_tablet_servers.insert(*replica_state.removal_pending);
  }
  tablet_meta.replica_count = replica_state.replica_count;
  const auto num_replicas = this->num_replicas();
  const auto replica_count = static_cast<int32_t>(tablet_meta.replica_count);
  tablet_meta.is_under_replicated = num_replicas > replica_count;
  // A pending remove takes the tablet out of the over-replicated and the wrong placement
  // tablets, as AnalyzeTablets did in each run before.
  tablet_meta.is_over_replicated = !replica_state.removal_pending && num_replicas < replica_count;
  tablet_meta.placement_replica_counts.clear();
  tablet_meta.wrong_placement_tablet_servers.clear();
  tablet_meta.under_replicated_placements.clear();
  tablet_meta.over_max_placements.clear();
  tablet_meta.over_replicated_tablet_servers.clear();
  // Before the first SetPlacement there are no placement blocks to match.
  if (!placement_.placement_blocks().empty()) {
    std::unordered_map<CloudInfoPB, std::vector<TabletServerId>, cloud_hash, cloud_equal_to>
        block_tservers;
    std::unordered_map<CloudInfoPB, size_t, cloud_hash, cloud_equal_to> min_replicas;
    for (const auto& pb : placement_.placement_blocks()) {
      tablet_meta.placement_replica_counts[pb.cloud_info()] = 0;
      min_replicas[pb.cloud_info()] = pb.min_num_replicas();
    }
    for (const auto& ts_uuid : replica_state.replica_on) {
      if (!TsDesc(ts_uuid)) {
        continue;
      }
      const auto& ci = GetValidPlacement(ts_uuid);
      if (ci.has_value()) {
        ++tablet_meta.placement_replica_counts[*ci];
        block_tservers[*ci].push_back(ts_uuid);
      } else {
        tablet_meta.wrong_placement_tablet_servers.insert(ts_uuid);
      }
    }
    for (const auto& [cloud_info, count] : tablet_meta.placement_replica_counts) {
      if (min_replicas[cloud_info] > count) {
        // Placements that are under-replicated should be handled ASAP.
        tablet_meta.under_replicated_placements.insert(cloud_info);
      } else if (count > PlacementBlockMaxReplicas(cloud_info)) {
        tablet_meta.over_max_placements.insert(cloud_info);
      }
    }
    // If this tablet is over-replicated, choose the removal candidates. If any placement exceeds
    // its maximum, only its replicas are candidates, so the remove fixes the maximum violation.
    // Otherwise, consider all the placements that have more than the minimum number of replicas
    // (as that means there is at least one of them we can remove, and still respect the minimum).
    // A pending remove does not count here: the number of replicas decides.
    if (num_replicas < replica_count) {
      for (const auto& [cloud_info, ts_uuids] : block_tservers) {
        const bool is_candidate = tablet_meta.has_over_max_placements()
            ? tablet_meta.over_max_placements.contains(cloud_info)
            : ts_uuids.size() > min_replicas[cloud_info];
        if (is_candidate) {
          tablet_meta.over_replicated_tablet_servers.insert(ts_uuids.begin(), ts_uuids.end());
        }
      }
    }
  }
  if (tablet_meta.is_missing_replicas()) {
    tablets_missing_replicas_.insert(tablet_id);
  } else {
    tablets_missing_replicas_.erase(tablet_id);
  }
  // A maximum violation is only repaired by an add-before-remove move if nothing else owns the
  // tablet: missing replicas are added first (ProcessUnderReplicatedTablets), and an
  // over-replicated tablet has its removal steered to the offending block instead.
  if (tablet_meta.has_over_max_placements() && num_replicas >= replica_count &&
      !tablet_meta.is_missing_replicas()) {
    tablets_over_max_placements_.insert(tablet_id);
  } else {
    tablets_over_max_placements_.erase(tablet_id);
  }
  if (tablet_meta.is_over_replicated) {
    tablets_over_replicated_.insert(tablet_id);
  } else {
    tablets_over_replicated_.erase(tablet_id);
  }
  if (tablet_meta.has_wrong_placements() && !replica_state.removal_pending) {
    tablets_wrong_placement_.insert(tablet_id);
  } else {
    tablets_wrong_placement_.erase(tablet_id);
  }
  MissingReplicasChanged();
  MetricsChanged();
  const auto set_split_parent = [this, &tablet_id, &tablet_meta](const TabletServerId& ts_uuid) {
    auto ts_it = per_ts_meta_.find(ts_uuid);
    if (ts_it == per_ts_meta_.end()) {
      return;
    }
    const bool changed = tablet_meta.is_split_parent
        ? ts_it->second.split_parent_tablets.insert(tablet_id).second
        : ts_it->second.split_parent_tablets.erase(tablet_id) > 0;
    if (changed) {
      UpdateSortedLoad(ts_uuid);
    }
  };
  for (const auto& [ts_uuid, _] : replica_state.running) {
    set_split_parent(ts_uuid);
  }
  for (const auto& ts_uuid : replica_state.starting) {
    set_split_parent(ts_uuid);
  }
}

void PerTableLoadState::SetTabletReplicaState(
    const TabletId& tablet_id, CBTabletReplicaState replica_state) {
  const auto set_member = [&tablet_id](std::unordered_set<TabletId>& tablets, bool member) {
    if (member) {
      tablets.insert(tablet_id);
    } else {
      tablets.erase(tablet_id);
    }
  };
  set_member(tablets_on_dead_ts_, replica_state.on_dead_ts);
  allow_only_leader_balancing_ = !tablets_on_dead_ts_.empty();
  set_member(tablets_on_unknown_ts_, replica_state.unknown_ts.has_value());
  set_member(tablets_with_tier_migration_, replica_state.tier_migration_in_progress);
  set_member(tablets_with_starting_replica_, !replica_state.starting_on.empty());
  set_member(tablets_with_replica_error_, !replica_state.replica_error.ok());
  CheckSetsChanged();

  // A run can have changed the sets of the tablet servers of the tablet after the last call
  // (AddReplica, RemoveReplica, MoveLeader). So the tablet is taken out of the tablet servers
  // it was on and of the ones it goes to, and then put in.
  std::set<TabletServerId> ts_uuids;
  const auto collect = [&ts_uuids](const CBTabletReplicaState& state) {
    for (const auto& [ts_uuid, _] : state.running) {
      ts_uuids.insert(ts_uuid);
    }
    ts_uuids.insert(state.starting.begin(), state.starting.end());
    for (const auto& [ts_uuid, _] : state.leaders) {
      ts_uuids.insert(ts_uuid);
    }
  };
  collect(replica_state);
  // The tablet servers whose drive loads can change: the ones above and the ones of starting_on.
  std::set<TabletServerId> starting_on_ts_uuids;
  for (const auto& [ts_uuid, _] : replica_state.starting_on) {
    starting_on_ts_uuids.insert(ts_uuid);
  }
  std::set<TabletServerId> replica_ts_uuids(
      replica_state.replica_on.begin(), replica_state.replica_on.end());
  for (const auto& ts_uuid : replica_state.replica_on) {
    ++ts_replica_counts_[ts_uuid];
  }
  auto old_it = tablet_replica_states_.find(tablet_id);
  if (old_it != tablet_replica_states_.end()) {
    collect(old_it->second);
    for (const auto& ts_uuid : old_it->second.replica_on) {
      replica_ts_uuids.insert(ts_uuid);
      auto count_it = ts_replica_counts_.find(ts_uuid);
      if (count_it != ts_replica_counts_.end() && --count_it->second <= 0) {
        ts_replica_counts_.erase(count_it);
      }
    }
    // The entry of a tablet server that was removed and registered again does not have it.
    for (const auto& ts_uuid : old_it->second.disabled_on) {
      auto ts_it = per_ts_meta_.find(ts_uuid);
      if (ts_it != per_ts_meta_.end()) {
        ts_it->second.disabled_by_ts_tablets.erase(tablet_id);
      }
    }
    for (const auto& [ts_uuid, path] : old_it->second.starting_on) {
      starting_on_ts_uuids.insert(ts_uuid);
      auto ts_it = per_ts_meta_.find(ts_uuid);
      if (ts_it == per_ts_meta_.end()) {
        continue;
      }
      auto& counts = ts_it->second.path_to_starting_tablets_count;
      auto count_it = counts.find(path);
      if (count_it != counts.end() && --count_it->second <= 0) {
        counts.erase(count_it);
      }
    }
    tablet_replica_states_.erase(old_it);
  }
  for (const auto& ts_uuid : ts_uuids) {
    TakeOutOfTsSets(ts_uuid, tablet_id);
  }

  std::erase_if(replica_state.disabled_on, [this, &tablet_id](const TabletServerId& ts_uuid) {
    auto* ts_meta = GetOrAddTsMeta(ts_uuid);
    if (!ts_meta) {
      return true;
    }
    ts_meta->disabled_by_ts_tablets.insert(tablet_id);
    return false;
  });
  std::erase_if(replica_state.starting_on, [this](const auto& ts_and_path) {
    auto* ts_meta = GetOrAddTsMeta(ts_and_path.first);
    if (!ts_meta) {
      return true;
    }
    ++ts_meta->path_to_starting_tablets_count[ts_and_path.second];
    return false;
  });
  std::erase_if(replica_state.running, [this, &tablet_id](const auto& ts_and_path) {
    auto* ts_meta = GetOrAddTsMeta(ts_and_path.first);
    if (!ts_meta) {
      return true;
    }
    if (ts_meta->running_tablets.insert(tablet_id).second) {
      ++total_running_;
    }
    ts_meta->path_to_tablets[ts_and_path.second].insert(tablet_id);
    return false;
  });
  std::erase_if(replica_state.starting, [this, &tablet_id](const TabletServerId& ts_uuid) {
    auto* ts_meta = GetOrAddTsMeta(ts_uuid);
    if (!ts_meta) {
      return true;
    }
    if (ts_meta->starting_tablets.insert(tablet_id).second) {
      ++total_starting_;
    }
    return false;
  });
  std::erase_if(replica_state.leaders, [this, &tablet_id](const auto& ts_and_path) {
    auto* ts_meta = GetOrAddTsMeta(ts_and_path.first);
    if (!ts_meta) {
      return true;
    }
    ts_meta->leaders.insert(tablet_id);
    ts_meta->path_to_leaders[ts_and_path.second].insert(tablet_id);
    return false;
  });
  if (!replica_state.IsDefault()) {
    tablet_replica_states_[tablet_id] = std::move(replica_state);
  }
  UpdateTabletReplicaCounts(tablet_id);
  for (const auto& ts_uuid : replica_ts_uuids) {
    UpdateTsOutsidePlacement(ts_uuid);
  }
  starting_on_ts_uuids.insert(ts_uuids.begin(), ts_uuids.end());
  for (const auto& ts_uuid : starting_on_ts_uuids) {
    UpdateSortedPathLoad(ts_uuid);
    UpdateSortedLoad(ts_uuid);
    UpdateSortedLeaderLoad(ts_uuid);
  }
}

void PerTableLoadState::UpdateTsOutsidePlacement(const TabletServerId& ts_uuid) {
  // Before the first SetPlacement there are no placement blocks to match.
  if (!placement_.placement_blocks().empty() && TsDesc(ts_uuid) &&
      !ts_replica_counts_.contains(ts_uuid) && !GetValidPlacement(ts_uuid)) {
    ts_outside_placement_.insert(ts_uuid);
  } else {
    ts_outside_placement_.erase(ts_uuid);
  }
  UpdateSortedLoadMember(ts_uuid);
}

Status PerTableLoadState::ApplyPendingTasks() {
  // A task of a tablet that was removed from the table can still be pending.
  const auto in_table = [this](const TabletId& tablet_id) {
    return global_state_->TableOfTablet(tablet_id) == table_id_;
  };
  if (auto it = pending_remove_replica_tasks_.find(table_id_);
      it != pending_remove_replica_tasks_.end()) {
    for (const auto& [tablet_id, from_ts] : it->second) {
      if (in_table(tablet_id)) {
        VLOG(3) << Format("Adding pending remove replica task for tablet $0 from TS $1",
            tablet_id, from_ts);
        RETURN_NOT_OK(ApplyPendingRemove(tablet_id, from_ts));
      }
    }
  }
  if (auto it = pending_stepdown_leader_tasks_.find(table_id_);
      it != pending_stepdown_leader_tasks_.end()) {
    for (const auto& [tablet_id, to_ts] : it->second) {
      if (in_table(tablet_id)) {
        VLOG(3) << Format("Adding pending leader stepdown task for tablet $0 to TS $1",
            tablet_id, to_ts);
        RETURN_NOT_OK(ApplyPendingStepDown(tablet_id, to_ts));
      }
    }
  }
  if (auto it = pending_add_replica_tasks_.find(table_id_);
      it != pending_add_replica_tasks_.end()) {
    for (const auto& [tablet_id, to_ts] : it->second) {
      if (in_table(tablet_id)) {
        VLOG(3) << Format("Adding pending add replica task for tablet $0 to TS $1",
            tablet_id, to_ts);
        tablets_added_.insert(tablet_id);
        RunDataChanged();
      }
    }
  }
  return Status::OK();
}

Status PerTableLoadState::ApplyPendingRemove(
    const TabletId& tablet_id, const TabletServerId& from_ts) {
  auto state_it = tablet_replica_states_.find(tablet_id);
  if (state_it == tablet_replica_states_.end() || state_it->second.pending_remove_not_running) {
    return STATUS_FORMAT(
        IllegalState, "Could not find running tablet to remove: ts_uuid: $0, tablet_id: $1",
        from_ts, tablet_id);
  }
  return Status::OK();
}

Status PerTableLoadState::ApplyPendingStepDown(
    const TabletId& tablet_id, const TabletServerId& to_ts) {
  auto state_it = tablet_replica_states_.find(tablet_id);
  SCHECK(state_it != tablet_replica_states_.end() &&
             !state_it->second.pending_stepdown_leader_unknown,
         IllegalState,
         Format("Tablet $0 of table $1 has a pending leader step down, and the master does not "
                "know the tablet server of its leader", tablet_id, table_id_));
  SCHECK(to_ts.empty() || GetOrAddTsMeta(to_ts), IllegalState,
         Format(uninitialized_ts_meta_format_msg_, to_ts, table_id_));
  return Status::OK();
}

void PerTableLoadState::TabletServerChanged(const TabletServerId& ts_uuid) {
  ts_valid_placement_.erase(ts_uuid);
  storage_tier_enforced_by_block_.clear();
  ResetLoadEstimate();
  UpdateTsOutsidePlacement(ts_uuid);
  // Its zone can be another one.
  UpdateSortedLeaderLoadMember(ts_uuid);
}

void PerTableLoadState::BlacklistChanged() {
  storage_tier_enforced_by_block_.clear();
  ResetLoadEstimate();
}

void PerTableLoadState::UpdateAllTabletReplicaCounts() {
  ResetLoadEstimate();
  for (const auto& [tablet_id, _] : per_tablet_meta_) {
    UpdateTabletReplicaCounts(tablet_id);
  }
}

void PerTableLoadState::ClearTabletServers() {
  per_ts_meta_.clear();
  total_running_ = 0;
  total_starting_ = 0;
  for (auto& [tablet_id, tablet_meta] : per_tablet_meta_) {
    tablet_meta.running = 0;
    tablet_meta.starting = 0;
  }
  ts_valid_placement_.clear();
  storage_tier_enforced_by_block_.clear();
  tablets_on_dead_ts_.clear();
  tablets_on_unknown_ts_.clear();
  tablets_with_tier_migration_.clear();
  tablets_with_starting_replica_.clear();
  tablets_with_replica_error_.clear();
  tablet_replica_states_.clear();
  ts_replica_counts_.clear();
  ts_outside_placement_.clear();
  allow_only_leader_balancing_ = false;
  CheckSetsChanged();
  ClearSortedLoad();
}

void PerTableLoadState::SetLeaderStepDownFailure(
    const TabletId& tablet_id, const TabletServerId& ts_uuid, MonoTime failure_time) {
  auto it = per_tablet_meta_.find(tablet_id);
  if (it != per_tablet_meta_.end()) {
    it->second.leader_stepdown_failures[ts_uuid] = failure_time;
  }
}

void PerTableLoadState::EraseLeaderStepDownFailure(
    const TabletId& tablet_id, const TabletServerId& ts_uuid, MonoTime failure_time) {
  auto it = per_tablet_meta_.find(tablet_id);
  if (it != per_tablet_meta_.end()) {
    EraseFailure(&it->second.leader_stepdown_failures, ts_uuid, failure_time);
  }
}

void PerTableLoadState::UpdateAverageTabletSize() {
  average_tablet_size_ =
      num_running_tablets_ == 0 ? 0 : total_tablet_size_ / num_running_tablets_;
  MetricsChanged();
}

void PerTableLoadState::SetTabletSize(const TabletId& tablet_id, uint64_t size) {
  auto it = per_tablet_meta_.find(tablet_id);
  if (it == per_tablet_meta_.end()) {
    return;
  }
  if (it->second.counted_as_running) {
    total_tablet_size_ += size - it->second.size;
    UpdateAverageTabletSize();
  }
  it->second.size = size;
}

void PerTableLoadState::SetSplitParent(const TabletId& tablet_id, bool is_split_parent) {
  auto it = per_tablet_meta_.find(tablet_id);
  if (it == per_tablet_meta_.end()) {
    return;
  }
  if (it->second.counted_as_running && it->second.is_split_parent != is_split_parent) {
    num_split_parents_ += is_split_parent ? 1 : -1;
    ResetLoadEstimate();
  }
  it->second.is_split_parent = is_split_parent;
}

void PerTableLoadState::SetTsDescriptor(const TSDescriptorPtr& ts_desc) {
  auto it = per_ts_meta_.find(ts_desc->permanent_uuid());
  if (it != per_ts_meta_.end()) {
    it->second.descriptor = ts_desc;
  }
}

void PerTableLoadState::EraseTablet(const TabletId& tablet_id) {
  SetTabletReplicaState(tablet_id, CBTabletReplicaState());
  // A tablet with no replicas is missing replicas, so the call above can leave it there.
  tablets_missing_replicas_.erase(tablet_id);
  MissingReplicasChanged();
  MetricsChanged();
  tablets_over_max_placements_.erase(tablet_id);
  auto it = per_tablet_meta_.find(tablet_id);
  if (it == per_tablet_meta_.end()) {
    return;
  }
  if (it->second.counted_as_running) {
    --num_running_tablets_;
    ResetLoadEstimate();
    total_tablet_size_ -= it->second.size;
    if (it->second.is_split_parent) {
      --num_split_parents_;
    }
    UpdateAverageTabletSize();
  }
  per_tablet_meta_.erase(it);
}

void PerTableLoadState::AddTabletServerEntry(const TabletServerId& ts_uuid) {
  GetOrAddTsMeta(ts_uuid);
}

void PerTableLoadState::EraseTsMetaIfEmpty(const TabletServerId& ts_uuid) {
  auto it = per_ts_meta_.find(ts_uuid);
  if (it != per_ts_meta_.end() && it->second.running_tablets.empty() &&
      it->second.starting_tablets.empty() && it->second.leaders.empty() &&
      it->second.disabled_by_ts_tablets.empty() &&
      it->second.path_to_starting_tablets_count.empty()) {
    per_ts_meta_.erase(it);
  }
}

size_t PerTableLoadState::GetLoad(const TabletServerId& ts_uuid) const {
  const auto& ts_meta = TsMeta(ts_uuid);
  // split_parent_tablets is a subset of the other two sets, so this does not wrap.
  return ts_meta.starting_tablets.size() + ts_meta.running_tablets.size() -
         ts_meta.split_parent_tablets.size();
}

size_t PerTableLoadState::GetPossiblyTransientLoad(const TabletServerId& ts_uuid) const {
  return std::ranges::count_if(
      TsMeta(ts_uuid).running_tablets, [this](const auto& tablet_id) {
        const auto& tablet_meta = per_tablet_meta_.at(tablet_id);
        // A split parent is already left out of GetLoad, so it is not discounted again here.
        return tablet_meta.is_over_replicated && !tablet_meta.is_split_parent;
      });
}

size_t PerTableLoadState::GetTabletDriveLoad(
    const TabletServerId& ts_uuid, const TabletId& tablet_id) const {
  const auto& ts_meta = TsMeta(ts_uuid);
  for (const auto& [_, tablets] : ts_meta.path_to_tablets) {
    if (tablets.contains(tablet_id)) {
      return tablets.size();
    }
  }
  // Replaces an unreachable return of 0: a running replica is in path_to_tablets.
  FATAL_ERROR(Format("Did not find tablet $0 on tserver $1", tablet_id, ts_uuid));
}

size_t PerTableLoadState::GetLeaderLoad(const TabletServerId& ts_uuid) const {
  return TsMeta(ts_uuid).leaders.size();
}

bool PerTableLoadState::ShouldSkipReplica(const TabletReplica& replica) {
  auto desc = replica.ts_desc.lock();
  return !desc || !IsTsInRunPlacement(desc);
}

Status PerTableLoadState::CheckTablets() {
  if (!tablets_on_unknown_ts_.empty()) {
    const auto& tablet_id = *tablets_on_unknown_ts_.begin();
    return STATUS_FORMAT(
        IllegalState, "TServer $0 has a replica of tablet $1 but is not in the master's tserver "
        "list (replaced, or registered after this load-balancer run started)",
        *tablet_replica_states_.at(tablet_id).unknown_ts, tablet_id);
  }
  if (!tablets_with_tier_migration_.empty()) {
    global_state_->activity_info_.has_ongoing_tier_migrations_ = true;
  }
  // If the TS of a replica is deemed DEAD then perform LBing only if it is blacklisted.
  if (!tablets_on_dead_ts_.empty()) {
    const auto& ts_uuid = tablet_replica_states_.at(*tablets_on_dead_ts_.begin()).dead_ts;
    if (!FLAGS_allow_leader_balancing_dead_node) {
      return STATUS_FORMAT(LeaderNotReadyToServe, "Master leader has not yet received "
          "heartbeat from ts $0. Aborting load balancing.", ts_uuid);
    }
    YB_LOG_EVERY_N_SECS_OR_VLOG(INFO, 30, 3)
        << Format("Master leader not received heartbeat from ts $0. "
                  "Only performing leader balancing for tables with replicas"
                  " in this TS.", ts_uuid);
  }
  if (!tablets_with_replica_error_.empty()) {
    return tablet_replica_states_.at(*tablets_with_replica_error_.begin()).replica_error;
  }
  if (!tablets_with_starting_replica_.empty()) {
    // Usually an in-progress remote bootstrap, but SHUTDOWN / QUIESCING peers land here too and
    // are counted as starting.
    // If there are any starting tablets, there are ongoing remote bootstraps, so the cluster
    // balancer is not idle.
    global_state_->activity_info_.has_ongoing_remote_bootstraps_ = true;
  }
  return Status::OK();
}

void PerTableLoadState::SetCluster(
    ReplicaType type, const std::string& placement_uuid,
    const std::string& live_placement_uuid) {
  if (cluster_set_ && cluster_type_ == type && cluster_placement_uuid_ == placement_uuid &&
      cluster_live_placement_uuid_ == live_placement_uuid) {
    return;
  }
  cluster_set_ = true;
  cluster_type_ = type;
  cluster_placement_uuid_ = placement_uuid;
  cluster_live_placement_uuid_ = live_placement_uuid;
  for (const auto& [ts_uuid, _] : global_state_->ts_descs_) {
    UpdateSortedLoadMember(ts_uuid);
    UpdateSortedLeaderLoadMember(ts_uuid);
  }
}

void PerTableLoadState::UpdateSortedLoadMember(const TabletServerId& ts_uuid) {
  const auto& ts_desc = global_state_->FindTsDesc(ts_uuid);
  // A tablet server that is perceived as DEAD is not in the list.
  bool member = cluster_set_ && ts_desc &&
                (!global_state_->check_ts_liveness_ || ts_desc->IsLiveAndHasReported()) &&
                !ts_outside_placement_.contains(ts_uuid);
  if (member) {
    const auto placement_uuid = ts_desc->placement_uuid();
    const bool ts_in_live_placement = placement_uuid == cluster_live_placement_uuid_;
    if (cluster_type_ == ReplicaType::kLive) {
      member = ts_in_live_placement;
    } else {
      member = !ts_in_live_placement &&
               (placement_uuid.empty() || placement_uuid == cluster_placement_uuid_);
    }
  }
  auto pos_it = sorted_load_pos_.find(ts_uuid);
  if (member == (pos_it != sorted_load_pos_.end())) {
    return;
  }
  ResetLoadEstimate();
  if (!member) {
    global_state_->RemoveSortedLoadTable(ts_uuid, this);
    sorted_load_.erase(pos_it->second);
    sorted_load_pos_.erase(pos_it);
    UpdateSortedLeaderLoadMember(ts_uuid);
    return;
  }
  if (cluster_type_ == ReplicaType::kReadOnly && ts_desc->placement_uuid().empty()) {
    LOG(WARNING) << "Read only ts " << ts_uuid << " has empty placement uuid";
  }
  global_state_->per_ts_global_meta_.try_emplace(ts_uuid);
  auto it = sorted_load_.insert(SortedLoadEntry {
      .load = GetLoad(ts_uuid),
      .global_load = global_state_->GetGlobalLoad(ts_uuid),
      .ts_uuid = ts_uuid,
  }).first;
  sorted_load_pos_.emplace(ts_uuid, it);
  global_state_->AddSortedLoadTable(ts_uuid, this);
  UpdateSortedLeaderLoadMember(ts_uuid);
}

void PerTableLoadState::UpdateSortedLoad(const TabletServerId& ts_uuid) {
  auto pos_it = sorted_load_pos_.find(ts_uuid);
  if (pos_it == sorted_load_pos_.end()) {
    return;
  }
  const auto load = GetLoad(ts_uuid);
  const auto global_load = global_state_->GetGlobalLoad(ts_uuid);
  if (pos_it->second->load != load) {
    ResetLoadEstimate();
  }
  if (pos_it->second->load == load && pos_it->second->global_load == global_load) {
    return;
  }
  // `ts_uuid` can be a reference to this entry, so it is not read after the extract.
  auto node = sorted_load_.extract(pos_it->second);
  node.value().load = load;
  node.value().global_load = global_load;
  pos_it->second = sorted_load_.insert(std::move(node)).position;
}

void PerTableLoadState::ClearSortedLoad() {
  for (const auto& [ts_uuid, _] : sorted_load_pos_) {
    global_state_->RemoveSortedLoadTable(ts_uuid, this);
  }
  ResetLoadEstimate();
  sorted_load_pos_.clear();
  sorted_load_.clear();
  sorted_leader_load_pos_.clear();
  sorted_leader_load_.clear();
}

void PerTableLoadState::UpdateSortedLeaderLoadMember(const TabletServerId& ts_uuid) {
  // A tablet server gets leaders only if it is part of the live cluster, is not blacklisted and
  // it has heartbeated recently enough to be considered responsive for leader balancing.
  const bool member =
      cluster_type_ == ReplicaType::kLive && sorted_load_pos_.contains(ts_uuid) &&
      !global_state_->blacklisted_servers_.contains(ts_uuid) &&
      !global_state_->quiet_tservers_.contains(ts_uuid);
  size_t priority = 0;
  bool leader_blacklisted = false;
  if (member) {
    leader_blacklisted = global_state_->leader_blacklisted_servers_.contains(ts_uuid);
    if (leader_blacklisted) {
      // Consider as non affinitized
      priority = affinitized_zones_.size();
    } else if (!affinitized_zones_.empty()) {
      auto ci = TsDesc(ts_uuid)->GetRegistration().cloud_info();
      for (; priority < affinitized_zones_.size(); priority++) {
        if (std::any_of(
                affinitized_zones_[priority].begin(), affinitized_zones_[priority].end(),
                [&ci](const CloudInfoPB& zone) {
                  return CloudInfoContainsCloudInfo(zone, ci);
                })) {
          break;
        }
      }
    }
  }
  auto pos_it = sorted_leader_load_pos_.find(ts_uuid);
  if (pos_it != sorted_leader_load_pos_.end()) {
    if (member && pos_it->second.priority == priority &&
        pos_it->second.it->leader_blacklisted == leader_blacklisted) {
      return;
    }
    sorted_leader_load_[pos_it->second.priority].erase(pos_it->second.it);
    sorted_leader_load_pos_.erase(pos_it);
    while (!sorted_leader_load_.empty() && sorted_leader_load_.back().empty()) {
      sorted_leader_load_.pop_back();
    }
  }
  if (!member) {
    return;
  }
  if (sorted_leader_load_.size() <= priority) {
    sorted_leader_load_.resize(priority + 1);
  }
  auto it = sorted_leader_load_[priority].insert(SortedLeaderLoadEntry {
      .leader_blacklisted = leader_blacklisted,
      .leader_load = GetLeaderLoad(ts_uuid),
      .global_leader_load = global_state_->GetGlobalLeaderLoad(ts_uuid),
      .ts_uuid = ts_uuid,
  }).first;
  sorted_leader_load_pos_.emplace(ts_uuid, SortedLeaderLoadPos { .priority = priority, .it = it });
}

void PerTableLoadState::UpdateSortedLeaderLoad(const TabletServerId& ts_uuid) {
  auto pos_it = sorted_leader_load_pos_.find(ts_uuid);
  if (pos_it == sorted_leader_load_pos_.end()) {
    return;
  }
  const auto leader_load = GetLeaderLoad(ts_uuid);
  const auto global_leader_load = global_state_->GetGlobalLeaderLoad(ts_uuid);
  auto& pos = pos_it->second;
  if (pos.it->leader_load == leader_load && pos.it->global_leader_load == global_leader_load) {
    return;
  }
  // `ts_uuid` can be a reference to this entry, so it is not read after the extract.
  auto& leader_set = sorted_leader_load_[pos.priority];
  auto node = leader_set.extract(pos.it);
  node.value().leader_load = leader_load;
  node.value().global_leader_load = global_leader_load;
  pos.it = leader_set.insert(std::move(node)).position;
}

void PerTableLoadState::AffinitizedZonesChanged() {
  std::string zones;
  for (const auto& zone_set : affinitized_zones_) {
    std::vector<std::string> zone_strings;
    for (const auto& zone : zone_set) {
      zone_strings.push_back(zone.ShortDebugString());
    }
    std::sort(zone_strings.begin(), zone_strings.end());
    for (const auto& zone_string : zone_strings) {
      zones += zone_string;
      zones += ';';
    }
    zones += '|';
  }
  if (last_affinitized_zones_ == zones) {
    return;
  }
  last_affinitized_zones_ = std::move(zones);
  for (const auto& entry : sorted_load_) {
    UpdateSortedLeaderLoadMember(entry.ts_uuid);
  }
}

bool PerTableLoadState::RefusesAllTablets(const TabletServerId& to_ts) {
  const auto& ts_desc = TsDesc(to_ts);
  if (!ts_desc) {
    return false;
  }
  if (global_state_->check_ts_liveness_ && !ts_desc->IsLiveAndHasReported()) {
    return true;
  }
  if (global_state_->blacklisted_servers_.count(to_ts)) {
    return true;
  }
  if (!GetValidPlacement(to_ts).has_value()) {
    return true;
  }
  const auto global_it = global_state_->per_ts_global_meta_.find(to_ts);
  return global_it != global_state_->per_ts_global_meta_.end() &&
         global_it->second.starting_tablets_count >= options_->kMaxInboundRemoteBootstrapsPerTs;
}

Result<bool> PerTableLoadState::CanAddTabletToTabletServer(
    const TabletId& tablet_id, const TabletServerId& to_ts, const TabletServerId& from_ts) {
  const auto& ts_meta = TsMeta(to_ts);
  const auto& ts_desc = TsDesc(to_ts);

  // If this server is deemed DEAD then don't add it.
  if (global_state_->check_ts_liveness_ && !ts_desc->IsLiveAndHasReported()) {
    VLOG(4) << "TS " << to_ts << " is DEAD so cannot add tablet " << tablet_id;
    return false;
  }

  // If this tablet has already been added to a new tablet server, don't add it again.
  if (tablets_added_.count(tablet_id)) {
    VLOG(4) << "Tablet " << tablet_id << " has already been added once skipping another ADD";
    return false;
  }

  // We do not add load to blacklisted servers.
  if (global_state_->blacklisted_servers_.count(to_ts)) {
    VLOG(4) << "TS " << to_ts << " is blacklisted, so cannot add tablet " << tablet_id;
    return false;
  }

  // We cannot add a tablet to a tablet server if it is already serving it.
  if (ts_meta.running_tablets.count(tablet_id) || ts_meta.starting_tablets.count(tablet_id)) {
    VLOG(4) << "TS " << to_ts << " already has one replica either starting or running of tablet "
            << tablet_id;
    return false;
  }

  if (per_tablet_meta_.at(tablet_id).removal_pending_tablet_servers.count(to_ts)) {
    VLOG(4) << "TS " << to_ts << " has a pending remove of tablet " << tablet_id
            << ", so cannot add a replica back to it";
    return false;
  }

  // If we ask to use placement information, check against it.
  const auto& to_placement = GetValidPlacement(to_ts);
  if (!to_placement.has_value()) {
    YB_LOG_EVERY_N_SECS_OR_VLOG(INFO, 30, 4) << "tablet server " << to_ts << " has placement info "
        << "incompatible with tablet " << tablet_id << ". Not allowing it to host this tablet.";
    return false;
  }

  // A placement that names a storage tier only gets load on servers with a disk on it, while
  // another server that could take the replica has one (IsStorageTierEnforced, per block). Two
  // exemptions keep repair and drains unblocked: a server whose tiers are unknown (registered
  // none: an older binary, --enable_tiered_storage off, or not re-registered yet) is accepted,
  // and so is any server when no eligible one in its block has the tier. Create-time placement
  // stays strict in CatalogManager::GetTsDescsFromPlacementInfo.
  if (IsStorageTierEnforced(to_placement)) {
    const auto tiers = ts_desc->GetStorageTiers();
    if (!tiers.empty() && !tiers.contains(placement_.storage_tier())) {
      VLOG(4) << "TS " << to_ts << " has no " << placement_.storage_tier()
              << " disk, so cannot add tablet " << tablet_id;
      return false;
    }
  }

  const auto& tablet_meta = per_tablet_meta_.at(tablet_id);
  auto projected_count =
      FindWithDefault(tablet_meta.placement_replica_counts, *to_placement, 0uz);
  // The source is only removed once the add makes the tablet over-replicated, which an
  // under-replicated tablet never reaches.
  if (!from_ts.empty() && !tablet_meta.is_under_replicated) {
    const auto& from_placement = GetValidPlacement(from_ts);
    if (from_placement && cloud_equal_to()(*from_placement, *to_placement)) {
      DCHECK_GT(projected_count, 0);
      --projected_count;
    }
  }
  if (projected_count >= PlacementBlockMaxReplicas(*to_placement)) {
    VLOG(4) << "Placement " << to_placement->ShortDebugString()
            << " is at its maximum for tablet " << tablet_id;
    return false;
  }

  auto& ts_global_meta = global_state_->per_ts_global_meta_.at(to_ts);
  if (ts_global_meta.starting_tablets_count >= options_->kMaxInboundRemoteBootstrapsPerTs) {
    VLOG(4) << "TS " << to_ts << " already has "
            << global_state_->per_ts_global_meta_.at(to_ts).starting_tablets_count
            << " starting tablets. Not allowing it to host another tablet.";
    return false;
  }

  // If this tablet server already has enough starting tablets to satisfy the desired parallelism
  // and enough pending data to keep it busy until the next cluster balancer run, do not add more
  // starting tablets.
  if (ts_global_meta.starting_tablets_count >= options_->kMinInboundRemoteBootstrapsPerTs &&
      tablet_meta.GetSizeOrDefault() + ts_global_meta.starting_tablets_size >
          options_->kMaxInboundBytesPerTs) {
    VLOG(4) << Format("TS $0 already has $1 bytes of inbound data scheduled. Not allowing it to "
                      "host tablet $2 with size $3 bytes. Max inbound bytes per ts: $4",
                      to_ts, ts_global_meta.starting_tablets_size, tablet_id,
                      tablet_meta.GetSizeOrDefault(), options_->kMaxInboundBytesPerTs);
    return false;
  }

  // Skip tservers that are (or would be) too full.
  if (!global_state_->HasFreeDiskSpaceFor(to_ts, tablet_meta.GetSizeOrDefault())) {
    YB_LOG_EVERY_N_SECS_OR_VLOG(INFO, 300, 4) << Format(
        "tablet server $0 has an estimated $1 of $2 bytes of disk in use. Not allowing it to host "
        "tablet $3 with size $4 bytes, which would leave less than $5% of its capacity free.",
        to_ts, global_state_->GetEstimatedDiskUsedBytes(to_ts), ts_global_meta.disk_capacity_bytes,
        tablet_id, tablet_meta.GetSizeOrDefault(), FLAGS_load_balancer_min_free_disk_space_pct);
    return false;
  }

  // If this server has a pending tablet delete for this tablet, don't use it.
  auto ts_it = global_state_->pending_deletes_.find(to_ts);
  if (ts_it != global_state_->pending_deletes_.end() && ts_it->second.contains(tablet_id)) {
    YB_LOG_EVERY_N_SECS(INFO, 20) << "tablet server " << to_ts
                                  << " has a pending delete for tablet " << tablet_id
                                  << ". Not allowing it to take another replica.";
    return false;
  }
  // If all checks pass, return true.
  return true;
}

void PerTableLoadState::SetPlacement(
    const PlacementInfoPB& placement, bool num_replicas_from_flag) {
  // The same placement gives the same values. Each tablespace refresh sets it again.
  auto serialized = placement.SerializeAsString();
  if (last_placement_ == serialized && num_replicas_from_flag_ == num_replicas_from_flag) {
    return;
  }
  last_placement_ = std::move(serialized);
  ResetLoadEstimate();
  placement_.CopyFrom(placement);
  num_replicas_from_flag_ = num_replicas_from_flag;
  if (placement_.placement_blocks().empty()) {
    // Wildcard placement matches all tservers.
    placement_.add_placement_blocks()->CopyFrom(PlacementBlockPB());
  }
  placement_block_max_replicas_.clear();
  ts_valid_placement_.clear();
  storage_tier_enforced_by_block_.clear();
  for (const auto& pb : placement_.placement_blocks()) {
    if (num_replicas_from_flag_ && !pb.has_max_num_replicas()) {
      continue;
    }
    placement_block_max_replicas_[pb.cloud_info()] =
        GetEffectiveMaxNumReplicas(pb, placement_.num_replicas());
  }
  UpdateAllTabletReplicaCounts();
  ts_outside_placement_.clear();
  for (const auto& [ts_uuid, _] : global_state_->ts_descs_) {
    UpdateTsOutsidePlacement(ts_uuid);
  }
}

int32_t PerTableLoadState::num_replicas() const {
  return num_replicas_from_flag_ ? FLAGS_replication_factor : placement_.num_replicas();
}

size_t PerTableLoadState::PlacementBlockMaxReplicas(const CloudInfoPB& cloud_info) const {
  // No matching block (e.g. no placement policy, where GetValidPlacement returns the tserver's
  // own cloud info): only the replication factor bounds the placement.
  return FindWithDefault(
      placement_block_max_replicas_, cloud_info, implicit_cast<size_t>(num_replicas()));
}

bool PerTableLoadState::IsStorageTierEnforced(const std::optional<CloudInfoPB>& to_block) {
  const auto& tier = placement_.storage_tier();
  if (!FLAGS_enable_tiered_storage || tier.empty()) {
    return false;
  }
  // Replaces unreachable branches: the placement has at least one block, and the caller,
  // CanAddTabletToTabletServer, refuses a tserver outside every block first.
  CHECK(to_block.has_value());
  auto it = storage_tier_enforced_by_block_.find(*to_block);
  if (it != storage_tier_enforced_by_block_.end()) {
    return it->second;
  }
  bool enforced = false;
  for (const auto& [_, ts_desc] : global_state_->ts_descs_) {
    if (global_state_->blacklisted_servers_.count(ts_desc->permanent_uuid()) ||
        !IsTsInRunPlacement(ts_desc) ||
        !ts_desc->MatchesCloudInfo(*to_block) ||
        !ts_desc->HasStorageTier(tier)) {
      continue;
    }
    enforced = true;
    break;
  }
  storage_tier_enforced_by_block_[*to_block] = enforced;
  return enforced;
}

const std::optional<CloudInfoPB>& PerTableLoadState::GetValidPlacement(
    const TabletServerId& ts_uuid) {
  auto [it, inserted] = ts_valid_placement_.try_emplace(ts_uuid);
  auto& valid_placement = it->second;
  if (!inserted) {
    return valid_placement;
  }
  const auto& ts_desc = TsDesc(ts_uuid);
  // Replaces an unreachable branch: PopulateReplicationInfo gives a placement without blocks a
  // wildcard block.
  CHECK(!placement_.placement_blocks().empty());
  for (const auto& pb : placement_.placement_blocks()) {
    if (ts_desc->MatchesCloudInfo(pb.cloud_info())) {
      VLOG(4) << "Found matching placement for ts " << ts_uuid
              << ", placement: " << pb.cloud_info().ShortDebugString();
      valid_placement = pb.cloud_info();
      return valid_placement;
    }
  }
  VLOG(4) << "Found no matching placement for ts " << ts_uuid;
  return valid_placement;
}

Result<bool> PerTableLoadState::CanSelectWrongPlacementReplicaToMove(
    const TabletId& tablet_id, TabletServerId* out_from_ts, TabletServerId* out_to_ts) {
  // We consider both invalid placements (potentially due to config or schema changes) and
  // blacklisted servers as wrong placement.
  const auto& tablet_meta = per_tablet_meta_[tablet_id];
  // Prioritize taking away load from blacklisted servers, then from wrong placements.
  bool found_match = false;
  // Use these to do a fallback move, if placement id is the only thing that does not match.
  TabletServerId fallback_to_uuid;
  TabletServerId fallback_from_uuid;
  for (const auto& from_uuid : tablet_meta.blacklisted_tablet_servers) {
    bool invalid_placement = tablet_meta.wrong_placement_tablet_servers.count(from_uuid);
    VLOG(3) << "Attempting to move replica of tablet " << tablet_id << " because TS "
            << from_uuid << " is blacklisted";
    for (const auto& to_entry : sorted_load_) {
      const auto& to_uuid = to_entry.ts_uuid;
      // TODO(bogdan): this could be made smarter if we kept track of per-placement numbers and
      // allowed to remove one from one placement, as long as it is still above the minimum.
      //
      // If this is a blacklisted server, we should aim to still respect placement and for now,
      // just try to move the load to the same placement. However, if the from_uuid was
      // previously invalidly placed, then we should ignore its placement.
      if (invalid_placement &&
          VERIFY_RESULT(CanAddTabletToTabletServer(tablet_id, to_uuid, from_uuid))) {
        VLOG(3) << "Found destination " << to_uuid << " where replica can be added"
                << ". Blacklisted tserver is also in an invalid placement";
        found_match = true;
      } else {
        if (VERIFY_RESULT(CanAddTabletToTabletServer(tablet_id, to_uuid, from_uuid))) {
          // If we have placement information, we want to only pick the tablet if it's moving
          // to the same placement, so we guarantee we're keeping the same type of distribution.
          // Since we allow prefixes as well, we can still respect the placement of this tablet
          // even if their placement ids aren't the same. An e.g.
          // placement info of tablet: C.R1.*
          // placement info of from_ts: C.R1.Z1
          // placement info of to_ts: C.R2.Z2
          // Note that we've assumed that for every TS there is a unique placement block
          // to which it can be mapped (see the validation rules in yb_admin-client).
          // If there is no unique placement block then it is simply the C.R.Z of the TS itself.
          TEST_SYNC_POINT(
              "PerTableLoadState::CanSelectWrongPlacementReplicaToMove:TargetAccepted");
          const auto& ci_from_ts = GetValidPlacement(from_uuid);
          const auto& ci_to_ts = GetValidPlacement(to_uuid);
          // Replaces an unreachable branch: a tserver without a placement block is in
          // wrong_placement_tablet_servers, and such a source takes the other path above.
          CHECK(ci_from_ts.has_value()) << "TS " << from_uuid;
          if (ci_to_ts.has_value() &&
              TSDescriptor::generate_placement_id(*ci_from_ts) ==
                  TSDescriptor::generate_placement_id(*ci_to_ts)) {
            found_match = true;
            VLOG(3) << "Found destination " << to_uuid << " where replica can be added"
                << ". Blacklisted tserver and this server are in the same placement";
          } else {
            // ENG-500 : Placement does not match, but we can still use this combo as a fallback.
            // It uses the last such pair, which should be fine.
            fallback_to_uuid = to_uuid;
            fallback_from_uuid = from_uuid;
            VLOG(3) << "Destination tserver " << fallback_to_uuid << " is a fallback";
          }
        }
      }
      if (found_match) {
        *out_from_ts = from_uuid;
        *out_to_ts = to_uuid;
        return true;
      }
    }
    if (fallback_to_uuid.empty()) {
      const auto& from_placement = GetValidPlacement(from_uuid);
      const bool blocked_by_max = tablet_meta.is_under_replicated && from_placement &&
          FindWithDefault(tablet_meta.placement_replica_counts, *from_placement, 0uz) >=
              PlacementBlockMaxReplicas(*from_placement);
      YB_LOG_EVERY_N_SECS(INFO, 10) << Format(
          "Cannot move tablet $0 from blacklisted tablet server $1: no eligible destination tablet "
          "servers$2", tablet_id, from_uuid,
          blocked_by_max
              ? Format(". Placement $0 is at its max_num_replicas and the tablet is "
                       "under-replicated; add tservers where its missing replicas can go",
                       from_placement->ShortDebugString())
              : std::string());
    }
  }

  if (!fallback_to_uuid.empty()) {
    *out_from_ts = fallback_from_uuid;
    *out_to_ts = fallback_to_uuid;
    return true;
  }

  // TODO(bogdan): sort and pick the highest load as source.
  //
  // If we didn't have or find any blacklisted server to move load from, move to the wrong
  // placement tablet servers. We can pick any of them as the source for now.
  if (!tablet_meta.wrong_placement_tablet_servers.empty()) {
    if (VLOG_IS_ON(3)) {
      std::ostringstream out;
      out << "Tablet " << tablet_id << " has replicas in tservers whose placements do not match"
          << "tablet placement. Attempting to find tservers in the correct placements.";
      out << " Incorrect placement tservers: [";
      for (auto& wrong_placement_ts : tablet_meta.wrong_placement_tablet_servers) {
        out << wrong_placement_ts << ", ";
      }
      out << "]";
      VLOG(3) << out.str();
    }
    for (const auto& to_entry : sorted_load_) {
      const auto& to_uuid = to_entry.ts_uuid;
      const auto& from_uuid = *tablet_meta.wrong_placement_tablet_servers.begin();
      if (VERIFY_RESULT(CanAddTabletToTabletServer(tablet_id, to_uuid, from_uuid))) {
        *out_from_ts = from_uuid;
        *out_to_ts = to_uuid;
        VLOG(3) << "Found " << to_uuid << " for tablet " << tablet_id << " source "
                << *out_from_ts;
        return true;
      }
    }
  }

  return false;
}

Status PerTableLoadState::AddReplica(const TabletId& tablet_id, const TabletServerId& to_ts) {
  SCHECK_FORMAT(initialized_, IllegalState,
      "PerTableLoadState not initialized before calling $0 for tablet $1", __func__, tablet_id);

  RETURN_NOT_OK(AddStartingTablet(tablet_id, to_ts));
  tablets_added_.insert(tablet_id);
  RunDataChanged();
  return Status::OK();
}

Status PerTableLoadState::RemoveReplica(const TabletId& tablet_id, const TabletServerId& from_ts) {
  SCHECK_FORMAT(initialized_, IllegalState,
      "PerTableLoadState not initialized before calling $0 for tablet $1", __func__, tablet_id);

  RETURN_NOT_OK(RemoveRunningTablet(tablet_id, from_ts));
  if (TsMeta(from_ts).starting_tablets.count(tablet_id)) {
    LOG(DFATAL) << "Invalid request: remove starting tablet " << tablet_id
                << " from ts " << from_ts;
  }
  per_tablet_meta_[tablet_id].removal_pending_tablet_servers.insert(from_ts);
  if (per_tablet_meta_[tablet_id].leader_uuid == from_ts) {
    RETURN_NOT_OK(MoveLeader(tablet_id, from_ts));
  }
  // Create a copy of tablet_id because tablet_id could be a const reference from
  // tablets_wrong_placement_ (if the requests comes from HandleRemoveIfWrongPlacement) or a const
  // reference from tablets_over_replicated_ (if the request comes from HandleRemoveReplicas).
  TabletId tablet_id_key(tablet_id);
  // It's possible that the tablet is over-replicated multiple times, but we won't remove multiple
  // replicas in one run anyways because we only iterate over the over-replicated tablets once.
  tablets_over_replicated_.erase(tablet_id_key);
  per_tablet_meta_[tablet_id].is_over_replicated = false;
  tablets_wrong_placement_.erase(tablet_id_key);
  MetricsChanged();
  return Status::OK();
}

void PerTableLoadState::UpdateSortedPathLoad(const TabletServerId& ts_uuid) {
  // Sort the drives of the tablet server by the tablets count.
  auto ts_meta_it = per_ts_meta_.find(ts_uuid);
  if (ts_meta_it == per_ts_meta_.end()) {
    return;
  }
  auto& ts_meta = ts_meta_it->second;
  vector<std::pair<string, uint64>> drive_loads;
  bool empty_path_found = false;
  for (const auto& [path, running_tablets] : ts_meta.path_to_tablets) {
    if (path.empty()) {
      // TS reported tablet without path (rolling restart case).
      empty_path_found = true;
      continue;
    }
    int num_starting_tablets = FindWithDefault(ts_meta.path_to_starting_tablets_count, path, 0);
    drive_loads.emplace_back(path, running_tablets.size() + num_starting_tablets);
  }

  // Sort by decreasing load.
  sort(drive_loads.begin(), drive_loads.end(),
      [](const std::pair<string, uint64>& l, const std::pair<string, uint64>& r) {
         return l.second > r.second;
      });

  ts_meta.sorted_path_load_by_tablets_count.clear();
  for (auto& drive_load : drive_loads) {
    ts_meta.sorted_path_load_by_tablets_count.push_back(drive_load.first);
  }

  if (empty_path_found) {
    // Empty path was found at path_to_tablets, so add the empty path to the
    // end so that it has the lowest priority.
    ts_meta.sorted_path_load_by_tablets_count.push_back(std::string());
  }

  // Sort the drives of the tablet server by the tablet leaders count.
  vector<std::pair<string, uint64>> drive_leader_loads;
  empty_path_found = false;

  // Add drives with leaders.
  for (const auto& [path, leaders] : ts_meta.path_to_leaders) {
    if (path.empty()) {
      empty_path_found = true;
      continue;
    }
    drive_leader_loads.emplace_back(path, leaders.size());
  }

  // Add drives without leaders, but with tablets.
  for (const auto& [path, tablets] : ts_meta.path_to_tablets) {
    if (path.empty()) {
      continue;
    }
    if (!ts_meta.path_to_leaders.contains(path)) {
      drive_leader_loads.emplace_back(path, 0);
    }
  }

  // Sort drives by ascending leader load.
  sort(drive_leader_loads.begin(), drive_leader_loads.end(),
      [](const std::pair<string, uint64>& l, const std::pair<string, uint64>& r) {
        return l.second < r.second;
      });

  ts_meta.sorted_path_load_by_leader_count.clear();

  bool add_empty_path = empty_path_found || ts_meta.path_to_leaders.empty();
  if (add_empty_path) {
    // Empty path was found at path_to_leaders or no leaders on TS, so add the empty path.
    ts_meta.sorted_path_load_by_leader_count.push_back(std::string());
  }

  for (auto& drive_leader_load : drive_leader_loads) {
    ts_meta.sorted_path_load_by_leader_count.push_back(drive_leader_load.first);
  }
}

Status PerTableLoadState::MoveLeader(const TabletId& tablet_id,
                                     const TabletServerId& from_ts,
                                     const TabletServerId& to_ts,
                                     const TabletServerId& to_ts_path) {
  SCHECK_FORMAT(initialized_, IllegalState,
      "PerTableLoadState not initialized before calling $0 for tablet $1", __func__, tablet_id);

  SCHECK_NE(&per_tablet_meta_[tablet_id].leader_uuid, &from_ts, InvalidArgument,
      "from_ts should not be a reference to the leader_uuid in per_tablet_meta_");
  // Replaces an unreachable branch: each caller takes from_ts from the leader of the tablet.
  CHECK_EQ(per_tablet_meta_[tablet_id].leader_uuid, from_ts) << "Tablet " << tablet_id;
  per_tablet_meta_[tablet_id].leader_uuid = to_ts;
  RETURN_NOT_OK(RemoveLeaderTablet(tablet_id, from_ts));
  if (!to_ts.empty()) {
    RETURN_NOT_OK(AddLeaderTablet(tablet_id, to_ts, to_ts_path));
  }
  return Status::OK();
}

int PerTableLoadState::AdjustLeaderBalanceThreshold(int zone_set_size) {
  int adjusted_leader_balance_threshold = FLAGS_leader_balance_threshold;
  if (adjusted_leader_balance_threshold != 0) {
    // Replaces an unreachable branch: the caller returns earlier when the set is empty.
    CHECK_GT(zone_set_size, 0);
    int min_threshold = static_cast<int>(
        std::ceil(static_cast<double>(per_tablet_meta_.size()) / zone_set_size));
    if (adjusted_leader_balance_threshold < min_threshold) {
      LOG(WARNING) << Format(
          "leader_balance_threshold flag is set to $0 but is too low for the current "
          "configuration. Adjusting it to $1.",
          adjusted_leader_balance_threshold, min_threshold);
      adjusted_leader_balance_threshold = min_threshold;
    }
  }
  return adjusted_leader_balance_threshold;
}

Status PerTableLoadState::RemoveRunningTablet(
    const TabletId& tablet_id, const TabletServerId& ts_uuid) {
  auto meta_ts_it = per_ts_meta_.find(ts_uuid);
  SCHECK(meta_ts_it != per_ts_meta_.end() || global_state_->FindTsDesc(ts_uuid), IllegalState,
         Format(uninitialized_ts_meta_format_msg_, ts_uuid, table_id_));

  SCHECK_FORMAT(initialized_, IllegalState,
      "PerTableLoadState not initialized before calling $0 for tablet $1", __func__, tablet_id);

  auto num_erased =
      meta_ts_it == per_ts_meta_.end() ? 0 : meta_ts_it->second.running_tablets.erase(tablet_id);
  if (num_erased == 0) {
    return STATUS_FORMAT(
      IllegalState,
      "Could not find running tablet to remove: ts_uuid: $0, tablet_id: $1",
      ts_uuid, tablet_id);
  }
  auto& meta_ts = meta_ts_it->second;
  VLOG(3) << "Removing running tablet " << tablet_id << " from " << ts_uuid;
  if (global_state_->keeps_table_sets_) {
    global_state_->RemoveFromTabletSet(CBTabletSet::kRunning, table_id_, ts_uuid, tablet_id);
  } else {
    global_state_->per_ts_global_meta_[ts_uuid].running_tablets_count -= num_erased;
  }
  total_running_ -= num_erased;
  per_tablet_meta_[tablet_id].running -= num_erased;
  if (meta_ts.split_parent_tablets.erase(tablet_id) > 0) {
    if (global_state_->keeps_table_sets_) {
      global_state_->RemoveFromTabletSet(CBTabletSet::kSplitParents, table_id_, ts_uuid, tablet_id);
    } else {
      --global_state_->per_ts_global_meta_[ts_uuid].split_parents_count;
    }
  }
  bool found = false;
  for (auto &path : meta_ts.path_to_tablets) {
    if (path.second.erase(tablet_id) == 0) {
      found = true;
      break;
    }
  }
  VLOG_IF(3, !found) << "Updated replica wasn't found, tablet id: " << tablet_id;
  UpdateSortedPathLoad(ts_uuid);
  EraseTsMetaIfEmpty(ts_uuid);
  UpdateSortedLoad(ts_uuid);
  return Status::OK();
}

Status PerTableLoadState::AddStartingTablet(
    const TabletId& tablet_id, const TabletServerId& ts_uuid) {
  auto* meta_ts_ptr = GetOrAddTsMeta(ts_uuid);
  SCHECK(meta_ts_ptr, IllegalState,
         Format(uninitialized_ts_meta_format_msg_, ts_uuid, table_id_));
  auto ret = meta_ts_ptr->starting_tablets.insert(tablet_id);
  if (ret.second) {
    // With keeps_table_sets_ the queue's processing thread already counted the replicas and the
    // pending tasks that the pass reads before SetInitialized. Only a decision of the pass is new.
    if (!global_state_->keeps_table_sets_) {
      ++global_state_->per_ts_global_meta_[ts_uuid].starting_tablets_count;
      global_state_->per_ts_global_meta_[ts_uuid].starting_tablets_size +=
          per_tablet_meta_[tablet_id].GetSizeOrDefault();
      ++global_state_->total_starting_tablets_;
    } else if (initialized_) {
      global_state_->AddToTabletSet(
          CBTabletSet::kStarting, table_id_, ts_uuid, tablet_id,
          per_tablet_meta_[tablet_id].GetSizeOrDefault());
    }
    ++total_starting_;
    ++per_tablet_meta_[tablet_id].starting;
    // Before SetInitialized, the queue's processing thread has the starting replicas of a split
    // parent in split_parent_tablets.
    if (initialized_ && per_tablet_meta_[tablet_id].is_split_parent) {
      // Replaces an unreachable branch: a tserver with a new starting replica of a split parent
      // had no replica of it when the parent was marked.
      CHECK(meta_ts_ptr->split_parent_tablets.insert(tablet_id).second)
          << "Tablet " << tablet_id << ", TS " << ts_uuid;
      if (!global_state_->keeps_table_sets_) {
        ++global_state_->per_ts_global_meta_[ts_uuid].split_parents_count;
      } else if (initialized_) {
        global_state_->AddToTabletSet(CBTabletSet::kSplitParents, table_id_, ts_uuid, tablet_id);
      }
    }
    // If we are initializing, tablets_missing_replicas_ is not initialized yet, but
    // state_->UpdateTablet will add the tablet to the over-replicated map if required.
    // If we have already initialized and the tablet wasn't over replicated before the
    // add, it's over replicated now.
    if (initialized_ && tablets_missing_replicas_.count(tablet_id) == 0) {
      per_tablet_meta_[tablet_id].is_over_replicated = true;
      tablets_over_replicated_.insert(tablet_id);
    }
    VLOG(3) << "Increased total_starting to "
            << total_starting_ << " for tablet " << tablet_id << " and table " << table_id_;
    UpdateSortedLoad(ts_uuid);
  }
  return Status::OK();
}

Status PerTableLoadState::AddLeaderTablet(
    const TabletId& tablet_id, const TabletServerId& ts_uuid, const std::string& ts_path) {
  auto* meta_ts_ptr = GetOrAddTsMeta(ts_uuid);
  SCHECK(meta_ts_ptr, IllegalState,
         Format(uninitialized_ts_meta_format_msg_, ts_uuid, table_id_));

  auto& meta_ts = *meta_ts_ptr;
  auto ret = meta_ts.leaders.insert(tablet_id);
  if (ret.second) {
    VLOG(3) << "Added leader tablet " << tablet_id << " to " << ts_uuid;
    if (!global_state_->keeps_table_sets_) {
      ++global_state_->per_ts_global_meta_[ts_uuid].leaders_count;
    } else if (initialized_) {
      global_state_->AddToTabletSet(CBTabletSet::kLeaders, table_id_, ts_uuid, tablet_id);
    }
  }
  meta_ts.path_to_leaders[ts_path].insert(tablet_id);
  UpdateSortedPathLoad(ts_uuid);
  UpdateSortedLeaderLoad(ts_uuid);
  return Status::OK();
}

Status PerTableLoadState::RemoveLeaderTablet(
    const TabletId& tablet_id, const TabletServerId& ts_uuid) {
  auto meta_ts_it = per_ts_meta_.find(ts_uuid);
  SCHECK(meta_ts_it != per_ts_meta_.end() || global_state_->FindTsDesc(ts_uuid), IllegalState,
         Format(uninitialized_ts_meta_format_msg_, ts_uuid, table_id_));

  SCHECK_FORMAT(initialized_, IllegalState,
      "PerTableLoadState not initialized before calling $0 for tablet $1", __func__, tablet_id);

  VLOG(3) << "Removing leader tablet " << tablet_id << " from " << ts_uuid;
  auto num_erased =
      meta_ts_it == per_ts_meta_.end() ? 0 : meta_ts_it->second.leaders.erase(tablet_id);
  if (global_state_->keeps_table_sets_) {
    global_state_->RemoveFromTabletSet(CBTabletSet::kLeaders, table_id_, ts_uuid, tablet_id);
  } else {
    global_state_->per_ts_global_meta_[ts_uuid].leaders_count -= num_erased;
  }
  EraseTsMetaIfEmpty(ts_uuid);
  UpdateSortedLeaderLoad(ts_uuid);
  return Status::OK();
}

using TServerAndLoad = std::pair<TabletServerId, size_t>;
using TServerAndLoadVector = std::vector<TServerAndLoad>;

// Distributes n replicas across the tservers (in place), with extra replicas on the more loaded
// tservers.
void DistributeReplicas(
    const TsTableLoadMap& current_loads, TServerAndLoadVector& optimal_load_distribution,
    size_t start_idx, size_t end_idx, size_t num_replicas) {
  // Sort tservers by decreasing current load.
  std::sort(optimal_load_distribution.begin() + start_idx,
      optimal_load_distribution.begin() + end_idx, [&current_loads](const auto& a, const auto& b) {
      return FindWithDefault(current_loads, a.first, 0) >
             FindWithDefault(current_loads, b.first, 0);
  });

  // Distribute the replicas across the tservers, with extra replicas on the already more loaded
  // tservers (at the beginning).
  size_t num_tservers = end_idx - start_idx;
  if (num_tservers == 0) {
    return;
  }
  auto replicas_per_tserver = num_replicas / num_tservers;
  auto extra = num_replicas % num_tservers;
  for (size_t i = 0; i < num_tservers; ++i) {
    optimal_load_distribution[start_idx + i].second = replicas_per_tserver + (i < extra ? 1 : 0);
  }
}

Result<TsTableLoadMap> CalculateOptimalLoadDistribution(
    const TSDescriptorVector& valid_tservers, const PlacementInfoPB& placement_info,
    const std::unordered_map<TabletServerId, size_t>& current_loads, size_t num_tablets) {
  if (static_cast<int32_t>(valid_tservers.size()) < placement_info.num_replicas()) {
    return STATUS_FORMAT(InvalidArgument,
        "Not enough tservers to host the required number of replicas (have $0, need $1)",
        valid_tservers.size(), placement_info.num_replicas());
  }

  // Find the (unique) placement block that each tserver belongs to.
  TServerAndLoadVector optimal_load_distribution;
  size_t slack = placement_info.num_replicas() * num_tablets;
  for (auto& block : placement_info.placement_blocks()) {
    auto block_replicas = block.min_num_replicas() * num_tablets;
    slack -= block_replicas;
    auto start_idx = optimal_load_distribution.size();
    for (const auto& ts : valid_tservers) {
      if (ts->MatchesCloudInfo(block.cloud_info())) {
        optimal_load_distribution.emplace_back(ts->permanent_uuid(), 0);
      }
    }
    auto end_idx = optimal_load_distribution.size();
    if (end_idx - start_idx < static_cast<size_t>(block.min_num_replicas())) {
      // If we don't have enough tservers to host the minimum number of replicas in the placement
      // block, the algorithm below would return a distribution with more replicas on a tserver than
      // there are distinct tablets (which implies a duplicate replica on that tserver).
      return STATUS_FORMAT(InvalidArgument,
          "Not enough tservers to host the minimum number of replicas in placement block '$0' "
          "(have $1, need $2)",
          block.ShortDebugString(), end_idx - start_idx, block.min_num_replicas());
    }
    DistributeReplicas(
        current_loads, optimal_load_distribution, start_idx, end_idx, block_replicas);
  }

  // If there is slack, spread it across the least loaded tservers.
  if (slack > 0) {
    // Sort tservers by increasing load.
    std::sort(optimal_load_distribution.begin(), optimal_load_distribution.end(),
        [](const auto& a, const auto& b) { return a.second < b.second; });

    // For some geometric intuition, picture the sorted tablet load of the tservers as a bar graph:
    //          *
    //    *  *  *
    // *  *  *  *
    // T0 T1 T2 T3
    //
    // The slack we want to add is like water: it should be added to the least loaded tservers.
    // The slack will always be distributed on a prefix of the sorted list because the tablet loads
    // are sorted. Computationally, we want to iterate from left to right and increase the load of
    // all tservers seen so far until we have either:
    //  1. Added all the slack OR
    //  2. Increased the load of all tservers seen so far to the load of the current tserver.
    //
    // The above computation is equivalent to the following calculation:
    //  i * load = the area of the rectangle from the tserver 0 to tserver i-1. It is the total load
    //             those tservers could be assigned without exceeding the load on tserver i.
    //  prefix_load = the ACTUAL sum of the load of tservers 0 to i-1.
    //
    // If i * load > prefix_load + slack, then we can put both the existing load of tservers 0 to
    // i-1 PLUS all the slack into this rectangle.
    // In the above chart, if 2 <= slack <= 4 then the algorithm halts at i == 3 because we can add
    // the slack to T0, T1, and T2 without their load exceeding T3's load of 3.
    // However if slack is 5 or greater than we cannot fit these 5 additional tablet replicas into
    // this rectangle, which means we cannot evenly distribute slack across T0, T1, and T2 without
    // their load exceeding that of T3's. So the loop iterates past i == 3.
    size_t prefix_load = 0, i = 0;
    for (; i < optimal_load_distribution.size(); ++i) {
      auto& [_, load] = optimal_load_distribution[i];
      if (i * load >= prefix_load + slack) {
        // If the tservers in the prefix [0,i-1] can take all the slack without exceeding the load
        // on the tserver i, we can stop.
        break;
      }
      prefix_load += load;
    }
    // The load of each tserver in the prefix after distributing slack is at least the load on
    // tserver i-1. Otherwise, we would have stopped earlier. So the minimum loads are still
    // respected.
    DistributeReplicas(current_loads, optimal_load_distribution, 0, i, prefix_load + slack);
  }

  TsTableLoadMap result;
  for (auto& [ts_uuid, load] : optimal_load_distribution) {
    result[ts_uuid] = load;
  }
  return result;
}

size_t CalculateTableLoadDifference(
    const TsTableLoadMap& current_loads, const TsTableLoadMap& goal_loads) {
  size_t adds = 0;
  for (auto& [ts_uuid, goal_load] : goal_loads) {
    auto current_load = FindWithDefault(current_loads, ts_uuid, 0);
    if (goal_load > current_load) {
      adds += goal_load - current_load;
    }
  }
  return adds;
}

} // namespace master
} // namespace yb
