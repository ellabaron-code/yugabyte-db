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

#include "yb/master/cluster_balance.h"

#include <algorithm>
#include <memory>
#include <utility>

#include <boost/algorithm/string/join.hpp>

#include "yb/common/common.pb.h"

#include "yb/consensus/quorum_util.h"

#include "yb/gutil/casts.h"

#include "yb/master/catalog_manager_util.h"
#include "yb/master/master_fwd.h"
#include "yb/master/master.h"
#include "yb/master/master_error.h"
#include "yb/master/ts_manager.h"
#include "yb/master/ysql_tablespace_manager.h"

#include "yb/util/flags.h"
#include "yb/util/metrics.h"
#include "yb/util/monotime.h"
#include "yb/util/status.h"
#include "yb/util/status_format.h"
#include "yb/util/status_log.h"
#include "yb/util/sync_point.h"

DEFINE_RUNTIME_bool(enable_load_balancing, true,
    "Choose whether to enable cluster load balancing.");

DEFINE_RUNTIME_bool(transaction_tables_use_preferred_zones, false,
    "Choose whether transaction tablet leaders respect preferred zones.");

DEFINE_RUNTIME_bool(enable_global_load_balancing, true,
    "Choose whether to allow the cluster balancer to make moves that strictly only balance "
    "global load. Note that global balancing only occurs after all tables are balanced.");

DEFINE_RUNTIME_int32(leader_balance_threshold, 0,
    "Number of leaders per each tablet server per table to balance below. If this is configured to "
    "0 (the default), the leaders will be balanced optimally at extra cost.");
TAG_FLAG(leader_balance_threshold, advanced);

DEFINE_RUNTIME_int32(leader_balance_unresponsive_timeout_ms, 3 * 1000,
    "The period of time that a master can go without receiving a heartbeat from a "
    "tablet server before considering it unresponsive. Unresponsive servers are "
    "excluded from leader balancing.");

DEFINE_RUNTIME_int32(load_balancer_max_concurrent_tablet_remote_bootstraps, -1,
    "Maximum number of tablets being remote bootstrapped across the cluster. If set to -1, there "
    "is no global limit on the number of concurrent remote bootstraps (per-table or per-tserver "
    "limits still apply).");

DEFINE_RUNTIME_int32(load_balancer_max_concurrent_tablet_remote_bootstraps_per_table, -1,
    "Maximum number of tablets being remote bootstrapped for any table. The maximum "
    "number of remote bootstraps across the cluster is still limited by the flag "
    "load_balancer_max_concurrent_tablet_remote_bootstraps. This flag is meant to prevent "
    "a single table from using all the available remote bootstrap sessions and starving other "
    "tables.");

DEFINE_RUNTIME_int32(load_balancer_max_inbound_remote_bootstraps_per_tserver, 50,
    "Maximum number of tablets simultaneously remote bootstrapping on a tserver. Past this value, "
    "the cluster balancer will not add tablets to this tserver.");

DEFINE_RUNTIME_int32(load_balancer_min_inbound_remote_bootstraps_per_tserver, 4,
    "Minimum number of tablets simultaneously remote bootstrapping on a tserver (if there are this "
    "many to remote bootstrap). This forces some parallelism during remote bootstrap, which avoids "
    "single-threaded bottlenecks.");

DEFINE_RUNTIME_uint32(load_balancer_min_free_disk_space_pct, 5,
    "Reject a tablet server as the destination for a tablet replica if hosting that replica would "
    "leave less than this percentage of its total disk capacity free. Disk usage is estimated from "
    "the usage the tablet server reported in its last heartbeat plus the full size of every "
    "replica it is already starting. Tablet servers that have not reported their disk capacity are "
    "never rejected. Defaults to the same threshold as --reject_writes_min_disk_space_pct, past "
    "which a tablet server rejects writes anyway. Set to 0 to disable the check.");

DEFINE_RUNTIME_int32(load_balancer_max_over_replicated_tablets, 50,
    "Maximum number of running tablet replicas per table that are allowed to be over the "
    "configured replication factor. This controls the amount of space amplification in the cluster "
    "when tablet removal is slow. Adds to tablets below the replication factor are not limited. "
    "A value less than 0 means no limit.");

DEFINE_RUNTIME_int32(load_balancer_max_concurrent_adds, 25,
    "Maximum number of tablet peer replicas to add in any one run of the cluster balancer.");

DEFINE_RUNTIME_int32(load_balancer_max_concurrent_removals, 50,
    "Maximum number of over-replicated tablet peer removals to do in any one run of the "
    "cluster balancer. A value less than 0 means no limit.");

DEFINE_RUNTIME_int32(load_balancer_max_concurrent_moves, 100,
    "Maximum number of tablet leaders on tablet servers (across the cluster) to move in "
    "any one run of the cluster balancer.");

DEFINE_RUNTIME_int32(load_balancer_max_concurrent_tier_migrations, 10,
    "Tiered storage: tier migrations in flight at once within one placement (AlterTabletTier "
    "tasks pending, plus replicas a tablet server is still moving). The live replicas and each "
    "read replica placement are balanced in their own run, each with its own count. -1 for no "
    "limit.");

DEFINE_RUNTIME_int32(load_balancer_max_concurrent_tier_migrations_per_tserver, 4,
    "Tiered storage: tier migrations in flight at once on one tablet server. -1 for no limit.");

DECLARE_bool(enable_tiered_storage);
DECLARE_int32(unresponsive_ts_rpc_timeout_ms);

DEFINE_RUNTIME_int32(load_balancer_max_concurrent_moves_per_table, -1,
    "Maximum number of tablet leaders per table to move in any one run of the cluster "
    "balancer. The maximum number of tablet leader moves across the cluster is still "
    "limited by the flag load_balancer_max_concurrent_moves. This flag is meant to "
    "prevent a single table from using all of the leader moves quota and starving "
    "other tables."
    "If set to -1, the number of leader moves per table is set to the global number of leader "
    "moves (load_balancer_max_concurrent_moves).");

DEFINE_RUNTIME_int32(load_balancer_num_idle_runs, 5,
    "Number of idle runs of cluster balancer to deem it idle.");

DEFINE_test_flag(bool, load_balancer_handle_under_replicated_tablets_only, false,
                 "Limit the functionality of the cluster balancer during tests so tests can make "
                 "progress");

// No longer used because leader stepdown is not as slow as it used to be.
DEPRECATE_FLAG(bool, load_balancer_skip_leader_as_remove_victim, "10_2022");

DEFINE_RUNTIME_bool(allow_leader_balancing_dead_node, true,
    "When a tserver is marked as dead, do we continue leader balancing for tables that "
    "have a replica on this tserver");

DEFINE_test_flag(int32, load_balancer_wait_ms, 0,
                 "For testing purposes, number of milliseconds to wait at the start of a cluster "
                 "balancer iteration.");

DEFINE_test_flag(int32, load_balancer_wait_after_count_pending_tasks_ms, 0,
                 "For testing purposes, number of milliseconds to wait after counting and "
                 "finding pending tasks.");

DECLARE_int32(min_leader_stepdown_retry_interval_ms);
DECLARE_bool(enable_ysql_tablespaces_for_placement);

DEPRECATE_FLAG(bool, load_balancer_count_move_as_add, "03_2025");

DEFINE_test_flag(string, load_balancer_skip_table_id, "",
    "Skip this table every cluster balancer run, as if its placement could not be looked up, "
    "counting the same warning. Lets tests exercise global balancing with a table missing from "
    "the global load counts.");

DEFINE_RUNTIME_bool(load_balancer_drive_aware, true,
    "When LB decides to move a tablet from server A to B, on the target LB "
    "should select the tablet to move from most loaded drive.");

DEFINE_RUNTIME_bool(load_balancer_ignore_cloud_info_similarity, false,
    "If true, ignore the similarity between cloud infos when deciding which tablet to move");

DEFINE_RUNTIME_bool(cluster_balancer_stepdown_to_preferred_leader_on_remove, true,
    "If true, when removing a replica which happens to be the leader from a tablet, the cluster "
    "balancer will step down the leader to a tserver in the most preferred zone.");

DECLARE_int32(replication_factor);

METRIC_DEFINE_gauge_int64(cluster,
                          is_load_balancing_enabled,
                          "Is Cluster Balancing Enabled",
                          yb::MetricUnit::kUnits,
                          "Is cluster balancing enabled in the cluster where "
                          "1 indicates it is enabled.");

METRIC_DEFINE_gauge_uint32(cluster,
                           tablets_in_wrong_placement,
                           "Tablets in Wrong/Blacklisted Placement",
                           yb::MetricUnit::kUnits,
                           "Number of tablet peers in invalid or blacklisted locations.");

METRIC_DEFINE_gauge_uint32(cluster,
                           blacklisted_leaders,
                           "Blacklisted Leaders",
                           yb::MetricUnit::kUnits,
                           "Number of tablet leaders in locations from which leaders are "
                           "blacklisted.");

METRIC_DEFINE_gauge_uint32(cluster,
                           total_table_load_difference,
                           "Sum of Table Load Difference",
                           yb::MetricUnit::kUnits,
                           "The minimum number of replicas that need to be added / moved for the "
                           "cluster to be balanced.");

METRIC_DEFINE_gauge_uint64(cluster,
                           estimated_data_to_balance_bytes,
                           "Estimated Data to Balance",
                           yb::MetricUnit::kBytes,
                           "The approximate amount of data that needs to be moved to balance the "
                           "cluster. It is approximate because it is calculated as the sum across "
                           "all tables of the number of replicas that need to be added / moved for "
                           "the table to be balanced, multiplied by the average size of a tablet "
                           "in that table.");

namespace yb {
namespace master {

namespace {

auto GetTServerTabletsByDrive(bool drive_aware, const CBTabletServerMetadata& from_ts_meta) {
  std::vector<std::pair<std::string, std::set<TabletId>>> all_tablets;
  if (drive_aware) {
    for (const auto& path : from_ts_meta.sorted_path_load_by_tablets_count) {
      auto path_list = from_ts_meta.path_to_tablets.find(path);
      // Replaces an unreachable branch: each path in the sorted list is in path_to_tablets.
      CHECK(path_list != from_ts_meta.path_to_tablets.end()) << "Uninitialized path: " << path;
      all_tablets.emplace_back(path, path_list->second);
    }
  } else {
    all_tablets.emplace_back("", from_ts_meta.running_tablets);
  }
  return all_tablets;
}

// Both tablet servers are in the same placement block of the table. The same answer as the
// comparison of TSDescriptor::generate_placement_id of the two blocks.
bool SamePlacementBlock(
    const std::optional<CloudInfoPB>& a, const std::optional<CloudInfoPB>& b) {
  return a.has_value() && b.has_value() &&
         a->placement_cloud() == b->placement_cloud() &&
         a->placement_region() == b->placement_region() &&
         a->placement_zone() == b->placement_zone();
}

// Returns sorted list of pair tablet id and path on to_ts.
std::vector<std::pair<TabletId, std::string>> GetLeadersOnTSToMove(
    bool drive_aware, const std::set<TabletId>& leaders, const CBTabletServerMetadata& to_ts_meta) {
  std::vector<std::pair<TabletId, std::string>> peers;
  if (drive_aware) {
    for (const auto& path : to_ts_meta.sorted_path_load_by_leader_count) {
      auto path_list = to_ts_meta.path_to_tablets.find(path);
      if (path_list == to_ts_meta.path_to_tablets.end()) {
        // No tablets on this path, so skip it.
        continue;
      }
      transform(path_list->second.begin(), path_list->second.end(), std::back_inserter(peers),
                [&path_list](const TabletId& tablet_id) -> std::pair<TabletId, std::string> {
                  return make_pair(tablet_id, path_list->first);
                 });
    }
  } else {
    transform(to_ts_meta.running_tablets.begin(), to_ts_meta.running_tablets.end(),
              std::back_inserter(peers),
              [](const TabletId& tablet_id) -> std::pair<TabletId, std::string> {
                return make_pair(tablet_id, "");
               });
  }
  std::vector<std::pair<TabletId, std::string>> intersection;
  copy_if(peers.begin(), peers.end(), std::back_inserter(intersection),
          [&leaders](const std::pair<TabletId, std::string>& tablet) {
            return leaders.count(tablet.first) > 0;
          });
  return intersection;
}

} // namespace

#define LOG_AND_COUNT_WARNING(vlog_level, type, warn_msg) \
  do { \
    YB_LOG_EVERY_N_SECS_OR_VLOG(INFO, 30, vlog_level) << warn_msg; \
    global_state_->activity_info_.CountWarning(type, warn_msg); \
  } while (false)

#define LOG_AND_COUNT_SKIPPED_TABLE(vlog_level, table, warn_msg) \
  do { \
    LOG_AND_COUNT_WARNING( \
        vlog_level, ClusterBalancerWarningType::kSkipTableLoadBalancing, warn_msg); \
    global_state_->SetTableSkipped((table)->id(), (table)->TabletCount(IncludeInactive::kTrue)); \
  } while (false)

ReplicationInfoPB ClusterLoadBalancer::GetTableReplicationInfo(const TableInfoPtr& table) const {
  // todo(GH30679): We should fix this before we remove load balancer wait on new master leaders.
  return catalog_manager_->GetTableReplicationInfoWithDefault(table);
}

Status ClusterLoadBalancer::PopulateReplicationInfo(
    const scoped_refptr<TableInfo>& table, const ReplicationInfoPB& replication_info) {
  SetPlacement(
      state_, state_->options_->type, state_->options_->placement_uuid, replication_info);
  PopulatePreferredZones(state_, *table, replication_info);
  return Status::OK();
}

void ClusterLoadBalancer::SetPlacement(
    PerTableLoadState* table_state, ReplicaType type, const std::string& placement_uuid,
    const ReplicationInfoPB& replication_info) {
  bool has_read_replicas = true;
  PlacementInfoPB no_placement;
  const PlacementInfoPB* placement = &no_placement;
  if (type == ReplicaType::kLive) {
    placement = &replication_info.live_replicas();
  } else {
    // Replaces an unreachable branch: ReplicaType has two values.
    CHECK(type == ReplicaType::kReadOnly);
    if (replication_info.read_replicas_size() == 0) {
      // The table has no read replicas configured. Set num_replicas to 0 so that any existing
      // read replicas are detected as over-replicated and removed. This handles the case where
      // a table is moved to a tablespace without read replica placement.
      has_read_replicas = false;
      no_placement.set_num_replicas(0);
    } else {
      placement = CatalogManagerUtil::FindReadReplicaPlacement(replication_info, placement_uuid);
      CHECK(placement != nullptr) << "No read replica placement in "
                                  << replication_info.ShortDebugString();
    }
  }
  // Apply default replication factor if not set, but only if the table has read replicas
  // configured (i.e., we don't want to override an explicit 0 setting).
  table_state->SetPlacement(*placement, placement->num_replicas() == 0 && has_read_replicas);
}

void ClusterLoadBalancer::SetTablePlacement(
    const std::string& placement_uuid, ClusterState* cluster,
    const scoped_refptr<TableInfo>& table) {
  auto it = cluster->per_table_states_.find(table->id());
  if (it == cluster->per_table_states_.end()) {
    return;
  }
  // Same as CatalogManager::GetTableReplicationInfoWithDefault.
  const auto replication_info = ResultToValue(
      CatalogManagerUtil::GetTableReplicationInfo(
          table, queue_tablespace_manager_, queue_cluster_replication_info_),
      queue_cluster_replication_info_);
  it->second->SetHasReadReplicaPlacement(replication_info.read_replicas_size() > 0);
  SetPlacement(it->second.get(), cluster->type, placement_uuid, replication_info);
  PopulatePreferredZones(it->second.get(), *table, replication_info);
}

void ClusterLoadBalancer::PopulatePreferredZones(
    PerTableLoadState* table_state, const TableInfo& table,
    const ReplicationInfoPB& replication_info) const {
  auto& affinitized_zones = table_state->affinitized_zones_;
  affinitized_zones.clear();
  if (table.GetTableType() != TRANSACTION_STATUS_TABLE_TYPE ||
      global_state_->transaction_tables_use_preferred_zones_) {
    GetAllAffinitizedZones(replication_info, &affinitized_zones);
  }
  if (VLOG_IS_ON(2)) {
    std::stringstream out;
    out << "affinitized_zones for table " << table_state->table_id_ << ": [";
    for (size_t i = 0; i < affinitized_zones.size(); ++i) {
      out << "priority " << i << ": [";
      for (const auto& zone : affinitized_zones[i]) {
        out << zone.ShortDebugString() << ", ";
      }
      out << "], ";
    }
    out << "]";
    VLOG(2) << out.str();
  }
  table_state->AffinitizedZonesChanged();
}

size_t ClusterLoadBalancer::get_total_wrong_placement() const {
  return state_->tablets_wrong_placement_.size();
}

size_t ClusterLoadBalancer::get_badly_placed_leaders() const {
  return state_->tablets_with_badly_placed_leaders_.size();
}

size_t ClusterLoadBalancer::get_total_blacklisted_servers() const {
  return global_state_->blacklisted_servers_.size();
}

size_t ClusterLoadBalancer::get_total_leader_blacklisted_servers() const {
  return global_state_->leader_blacklisted_servers_.size();
}

Result<size_t> ClusterLoadBalancer::EstimateTableLoadDifference() const {
  // Calculate the current state and goal state and their difference (in terms of adds / removes).
  // We currently only use this to provide an estimate of the time it will take to balance the
  // cluster; it is not used in the algorithm.
  //
  // The estimate does not account for per-block max_num_replicas: the goal distribution may
  // place slack replicas in a block beyond its maximum, so the estimated number of moves can be
  // low when maximums are binding.
  //
  // The goal state also ignores disk space, so once a tserver is over
  // FLAGS_load_balancer_min_free_disk_space_pct the difference can stay non-zero indefinitely:
  // the cluster balancer will not make the adds that would close it and still reports itself
  // idle.
  //
  // Split parents about to be deleted are left out, as they are in GetLoad, so the estimate
  // follows what the balancer acts on. An add that under-replication handling makes for such a
  // parent is not estimated.
  TsTableLoadMap current_loads;
  TSDescriptorVector valid_ts_descs;
  for (const auto& entry : state_->sorted_load_) {
    const auto& ts_uuid = entry.ts_uuid;
    current_loads[ts_uuid] = state_->GetLoad(ts_uuid);
    if (!global_state_->blacklisted_servers_.contains(ts_uuid)) {
      valid_ts_descs.push_back(state_->TsDesc(ts_uuid));
    }
  }
  // placement_ has no number of replicas when the table uses FLAGS_replication_factor.
  auto placement = state_->placement_;
  placement.set_num_replicas(state_->num_replicas());
  const auto goal_loads = VERIFY_RESULT(CalculateOptimalLoadDistribution(
      valid_ts_descs, placement, current_loads,
      state_->num_running_tablets_ - state_->num_split_parents_));
  VLOG(2) << "Table " << state_->table_id_ << " current_loads: " << AsString(current_loads);
  VLOG(2) << "Table " << state_->table_id_ << " goal_loads:    " << AsString(goal_loads);
  return CalculateTableLoadDifference(current_loads, goal_loads);
}

size_t ClusterLoadBalancer::get_total_over_replication() const {
  return state_->tablets_over_replicated_.size();
}

size_t ClusterLoadBalancer::get_total_under_replication() const {
  return state_->tablets_missing_replicas_.size();
}

size_t ClusterLoadBalancer::get_total_starting_tablets() const {
  return global_state_->TotalStartingTablets();
}

int ClusterLoadBalancer::get_total_running_tablets() const {
  return state_->total_running_;
}

bool ClusterLoadBalancer::IsLoadBalancerEnabled() const {
  return FLAGS_enable_load_balancing && is_enabled_;
}

// Cluster balancer class.
ClusterLoadBalancer::ClusterLoadBalancer(CatalogManager* cm)
    : random_(GetRandomSeed32()),
      is_enabled_(FLAGS_enable_load_balancing),
      activity_buffer_(FLAGS_load_balancer_num_idle_runs) {
  global_state_ = std::make_unique<GlobalLoadState>();
  per_run_state_ = std::make_unique<PerRunState>();
  global_state_->keeps_table_sets_ = true;
  // The same as the first tablespace manager of the catalog manager, which comes with no item.
  queue_tablespace_manager_ = std::make_shared<YsqlTablespaceManager>(nullptr, nullptr);
  global_state_->drive_aware_ = FLAGS_load_balancer_drive_aware;
  global_state_->transaction_tables_use_preferred_zones_ =
      FLAGS_transaction_tables_use_preferred_zones;
  catalog_manager_ = cm;
}

bool ClusterLoadBalancer::UpdateSharedBlacklists(const TSDescriptorPtr& ts_desc) {
  const auto& ts_uuid = ts_desc->permanent_uuid();
  auto is_on_blacklist = [&ts_desc](const BlacklistPB& blacklist) {
    return std::ranges::any_of(
        blacklist.hosts(), [&ts_desc](const auto& hp) { return ts_desc->IsRunningOn(hp); });
  };
  auto set_member = [&ts_uuid](std::set<TabletServerId>& servers, bool member) {
    return member ? servers.insert(ts_uuid).second : servers.erase(ts_uuid) > 0;
  };
  const bool blacklist_changed = set_member(
      global_state_->blacklisted_servers_,
      is_on_blacklist(shared_server_blacklist_) || ts_desc->has_faulty_drive());
  const bool leader_blacklist_changed = set_member(
      global_state_->leader_blacklisted_servers_, is_on_blacklist(shared_leader_blacklist_));
  return blacklist_changed || leader_blacklist_changed;
}

// The function for each action, in the order of ClusterBalancerItemType.
const std::array<ClusterLoadBalancer::ApplyFunction, kElementsInClusterBalancerItemType>
    ClusterLoadBalancer::kApplyFunctions = {
  &ClusterLoadBalancer::ApplyTServersReset,
  &ClusterLoadBalancer::ApplyTServerRegistered,
  &ClusterLoadBalancer::ApplyTServerRemoved,
  &ClusterLoadBalancer::ApplyTServerFaultyDriveChanged,
  &ClusterLoadBalancer::ApplyTServerDiskChanged,
  &ClusterLoadBalancer::ApplyPendingDeleteAdded,
  &ClusterLoadBalancer::ApplyPendingDeleteCleared,
  &ClusterLoadBalancer::ApplyBlacklistsChanged,
  &ClusterLoadBalancer::ApplyDriveAwareChanged,
  &ClusterLoadBalancer::ApplyBecameLeader,
  &ClusterLoadBalancer::ApplyTabletStateChanged,
  &ClusterLoadBalancer::ApplyTabletRemoved,
  &ClusterLoadBalancer::ApplyTabletReplicasChanged,
  &ClusterLoadBalancer::ApplyTaskAdded,
  &ClusterLoadBalancer::ApplyTaskRemoved,
  &ClusterLoadBalancer::ApplyTServerDead,
  &ClusterLoadBalancer::ApplyTServerBack,
  &ClusterLoadBalancer::ApplyTabletMapAdded,
  &ClusterLoadBalancer::ApplyTabletMapErased,
  &ClusterLoadBalancer::ApplyTableAdded,
  &ClusterLoadBalancer::ApplyTableErased,
  &ClusterLoadBalancer::ApplyTableStateChanged,
  &ClusterLoadBalancer::ApplyClusterChanged,
  &ClusterLoadBalancer::ApplyClusterRemoved,
  &ClusterLoadBalancer::ApplyTablespacesChanged,
  &ClusterLoadBalancer::ApplyTransactionTablesUsePreferredZonesChanged,
  &ClusterLoadBalancer::ApplyLeaderStepDownFailed,
  &ClusterLoadBalancer::ApplyLeaderStepDownFailureExpired,
  &ClusterLoadBalancer::ApplyReplicationFactorChanged,
  &ClusterLoadBalancer::ApplyTServerQuiet,
  &ClusterLoadBalancer::ApplyTServerNotQuiet,
};

void ClusterLoadBalancer::ApplyQueueItem(const ClusterBalancerItem& item) {
  const auto index = static_cast<size_t>(std::to_underlying(item.type));
  if (index >= kApplyFunctions.size()) {
    LOG(DFATAL) << "Unknown cluster balancer queue item type " << index;
    return;
  }
  std::lock_guard lock(shared_state_mutex_);
  // A change of a global load moves the tablet server in the sorted sets of every table. The
  // items only record the tablet server; it moves one time when no item waits, or when a run
  // starts.
  global_state_->SetDeferGlobalLoadChanges(true);
  (this->*kApplyFunctions[index])(item);
  if (catalog_manager_->cluster_balancer_queue().NoItemWaits()) {
    global_state_->SetDeferGlobalLoadChanges(false);
  }
}

bool ClusterLoadBalancer::HasSharedTServer(const TabletServerId& ts_uuid) {
  return global_state_->ts_descs_.contains(ts_uuid);
}

void ClusterLoadBalancer::ApplyTServersReset(const ClusterBalancerItem& item) {
  auto& state = *global_state_;
  state.ts_descs_.clear();
  state.blacklisted_servers_.clear();
  state.leader_blacklisted_servers_.clear();
  state.pending_deletes_.clear();
  state.ClearTabletServers();
  state.dead_tservers_.clear();
  state.quiet_tservers_.clear();
  for (auto& [placement_uuid, cluster] : clusters_) {
    for (auto& [table_id, table_state] : cluster.per_table_states_) {
      table_state->ClearTabletServers();
    }
  }
}

void ClusterLoadBalancer::ApplyTServerRegistered(const ClusterBalancerItem& item) {
  auto& state = *global_state_;
  const auto& ts_uuid = item.ts->permanent_uuid();
  state.ts_descs_[ts_uuid] = item.ts;
  // pending_deletes_ has entries only for tablet servers with a pending delete.
  auto pending_deletes = item.ts->TabletsPendingDeletion();
  if (pending_deletes.empty()) {
    state.pending_deletes_.erase(ts_uuid);
  } else {
    state.pending_deletes_[ts_uuid] = std::move(pending_deletes);
  }
  state.SetTabletServerPlacement(ts_uuid, item.ts->placement_uuid());
  uint64_t disk_used_bytes = 0;
  uint64_t disk_capacity_bytes = 0;
  for (const auto& [_, path_metrics] : item.ts->path_metrics()) {
    disk_used_bytes += path_metrics.used_space;
    disk_capacity_bytes += path_metrics.total_space;
  }
  state.SetDiskSpace(ts_uuid, disk_used_bytes, disk_capacity_bytes);
  UpdateSharedBlacklists(item.ts);
  // The quiet timer of the tablet server starts at its next heartbeat.
  if (item.ts->TimeSinceHeartbeat().ToMilliseconds() >=
          FLAGS_leader_balance_unresponsive_timeout_ms) {
    state.quiet_tservers_.insert(ts_uuid);
  } else {
    state.quiet_tservers_.erase(ts_uuid);
  }
  for (auto& [placement_uuid, cluster] : clusters_) {
    for (auto& [table_id, table_state] : cluster.per_table_states_) {
      table_state->SetTsDescriptor(item.ts);
      table_state->TabletServerChanged(ts_uuid);
    }
  }
  // The placement uuid of the tablet server can be a new one.
  global_state_->UpdateDeadTServer(ts_uuid);
  UpdateTabletsOfTServer(ts_uuid);
}

void ClusterLoadBalancer::ApplyTServerRemoved(const ClusterBalancerItem& item) {
  auto& state = *global_state_;
  const auto& ts_uuid = item.ts->permanent_uuid();
  auto it = state.ts_descs_.find(ts_uuid);
  // A tablet server that registered again after this removal has a newer descriptor here.
  if (it == state.ts_descs_.end() || it->second != item.ts) {
    return;
  }
  state.ts_descs_.erase(it);
  state.blacklisted_servers_.erase(ts_uuid);
  state.leader_blacklisted_servers_.erase(ts_uuid);
  state.pending_deletes_.erase(ts_uuid);
  state.quiet_tservers_.erase(ts_uuid);
  state.RemoveTabletServer(ts_uuid);
  // Takes the tablets out of the entries of the tablet server, which keeps the totals right.
  global_state_->UpdateDeadTServer(ts_uuid);
  UpdateTabletsOfTServer(ts_uuid);
  for (auto& [placement_uuid, cluster] : clusters_) {
    for (auto& [table_id, table_state] : cluster.per_table_states_) {
      table_state->per_ts_meta_.erase(ts_uuid);
      table_state->TabletServerChanged(ts_uuid);
    }
  }
}

void ClusterLoadBalancer::ApplyTServerFaultyDriveChanged(const ClusterBalancerItem& item) {
  if (HasSharedTServer(item.ts->permanent_uuid()) && UpdateSharedBlacklists(item.ts)) {
    BlacklistedTServersChanged({item.ts->permanent_uuid()});
  }
}

void ClusterLoadBalancer::BlacklistedTServersChanged(
    const std::vector<TabletServerId>& ts_uuids) {
  for (auto& [placement_uuid, cluster] : clusters_) {
    for (auto& [table_id, table_state] : cluster.per_table_states_) {
      table_state->BlacklistChanged();
      for (const auto& ts_uuid : ts_uuids) {
        table_state->UpdateSortedLeaderLoadMember(ts_uuid);
      }
    }
  }
  for (const auto& ts_uuid : ts_uuids) {
    global_state_->UpdateDeadTServer(ts_uuid);
    UpdateTabletsOfTServer(ts_uuid);
  }
}

std::string ClusterLoadBalancer::LivePlacementUuid() {
  for (const auto& [placement_uuid, cluster] : clusters_) {
    if (cluster.type == ReplicaType::kLive) {
      return placement_uuid;
    }
  }
  return "";
}

void ClusterLoadBalancer::UpdateTabletsOfTServer(const TabletServerId& ts_uuid) {
  if (const auto* tablets = global_state_->TabletsOf(ts_uuid)) {
    for (const auto& tablet_id : *tablets) {
      UpdateTabletReplicaState(tablet_id);
    }
  }
}

void ClusterLoadBalancer::GetClusterPlacement(
    ReplicaType* type, std::string* placement_uuid, std::string* live_placement_uuid) {
  *live_placement_uuid = LivePlacementUuid();
}

void ClusterLoadBalancer::UpdateTabletReplicaState(const TabletId& tablet_id) {
  const auto& table_id = global_state_->TableOfTablet(tablet_id);
  for (auto& [cluster_uuid, cluster] : clusters_) {
    auto it = cluster.per_table_states_.find(table_id);
    if (it == cluster.per_table_states_.end()) {
      continue;
    }
    auto type = cluster.type;
    auto placement_uuid = cluster_uuid;
    std::string live_placement_uuid;
    GetClusterPlacement(&type, &placement_uuid, &live_placement_uuid);
    it->second->SetTabletReplicaState(
        tablet_id,
        global_state_->TabletReplicaState(tablet_id, type, placement_uuid, live_placement_uuid));
  }
}

void ClusterLoadBalancer::ApplyTServerDiskChanged(const ClusterBalancerItem& item) {
  if (HasSharedTServer(item.ts->permanent_uuid())) {
    global_state_->SetDiskSpace(
        item.ts->permanent_uuid(), item.disk_used_bytes, item.disk_capacity_bytes);
  }
}

void ClusterLoadBalancer::ApplyPendingDeleteAdded(const ClusterBalancerItem& item) {
  if (HasSharedTServer(item.ts_uuid)) {
    global_state_->pending_deletes_[item.ts_uuid].insert(item.tablet_id);
  }
}

void ClusterLoadBalancer::ApplyPendingDeleteCleared(const ClusterBalancerItem& item) {
  auto it = global_state_->pending_deletes_.find(item.ts_uuid);
  if (it != global_state_->pending_deletes_.end() && it->second.erase(item.tablet_id) > 0 &&
      it->second.empty()) {
    global_state_->pending_deletes_.erase(it);
  }
}

void ClusterLoadBalancer::ApplyBlacklistsChanged(const ClusterBalancerItem& item) {
  shared_server_blacklist_ = item.server_blacklist;
  shared_leader_blacklist_ = item.leader_blacklist;
  std::vector<TabletServerId> changed;
  for (const auto& [ts_uuid, ts_desc] : global_state_->ts_descs_) {
    if (UpdateSharedBlacklists(ts_desc)) {
      changed.push_back(ts_uuid);
    }
  }
  BlacklistedTServersChanged(changed);
}

void ClusterLoadBalancer::ApplyDriveAwareChanged(const ClusterBalancerItem& item) {
  global_state_->drive_aware_ = item.flag;
}

void ClusterLoadBalancer::ApplyTransactionTablesUsePreferredZonesChanged(
    const ClusterBalancerItem& item) {
  global_state_->transaction_tables_use_preferred_zones_ = item.flag;
  for (auto& [placement_uuid, cluster] : clusters_) {
    for (const auto& table : per_run_state_->tables_.GetPrimaryTables()) {
      if (table->GetTableType() == TRANSACTION_STATUS_TABLE_TYPE) {
        SetTablePlacement(placement_uuid, &cluster, table);
      }
    }
  }
}

void ClusterLoadBalancer::ApplyBecameLeader(const ClusterBalancerItem& item) {
  global_state_->ClearTablets();
  per_run_state_->tablet_map_.clear();
  per_run_state_->tables_.Clear();
  state_ = nullptr;
  cluster_ = nullptr;
  clusters_.clear();
  event_skipped_tables_.clear();
  global_state_->pending_tasks_.clear();
  std::lock_guard l(mutex_);
  skipped_tables_.clear();
}

void ClusterLoadBalancer::ApplyClusterChanged(const ClusterBalancerItem& item) {
  auto [it, added] = clusters_.try_emplace(item.placement_uuid);
  it->second.type = item.flag ? ReplicaType::kLive : ReplicaType::kReadOnly;
  queue_cluster_replication_info_ = item.replication_info;
  for (const auto& table : per_run_state_->tables_.GetPrimaryTables()) {
    if (added) {
      AddTableState(it->first, &it->second, table->id());
    }
    SetTablePlacement(it->first, &it->second, table);
  }
  // The live cluster can be another one now.
  UpdateTableStateClusters();
  UpdateTabletsOfAllTServers();
}

void ClusterLoadBalancer::UpdateTabletsOfDeadTServers() {
  for (const auto& ts_uuid : global_state_->dead_tservers_) {
    UpdateTabletsOfTServer(ts_uuid);
  }
}

void ClusterLoadBalancer::UpdateTabletsOfAllTServers() {
  for (const auto& [ts_uuid, _] : global_state_->ts_descs_) {
    UpdateTabletsOfTServer(ts_uuid);
  }
}

void ClusterLoadBalancer::ApplyTablespacesChanged(const ClusterBalancerItem& item) {
  queue_tablespace_manager_ = item.tablespace_manager;
  const auto tables = per_run_state_->tables_.GetPrimaryTables();
  for (auto& [placement_uuid, cluster] : clusters_) {
    for (const auto& table : tables) {
      SetTablePlacement(placement_uuid, &cluster, table);
    }
  }
  for (const auto& table : tables) {
    UpdateTableSkip(table);
  }
}

void ClusterLoadBalancer::UpdateTableSkip(const TableInfoPtr& table) {
  const auto& table_id = table->id();
  if (SkipLoadBalancing(*table)) {
    event_skipped_tables_[table_id] = TableSkipReason::kSkipLoadBalancing;
    global_state_->SetTableCounted(table_id, false);
    global_state_->SetTableSkipped(table_id, 0);
  } else if (queue_tablespace_manager_->NeedsRefreshToFindTablePlacement(table)) {
    event_skipped_tables_[table_id] = TableSkipReason::kNoPlacement;
    global_state_->SetTableCounted(table_id, false);
  } else {
    event_skipped_tables_.erase(table_id);
    global_state_->SetTableCounted(table_id, true);
    global_state_->SetTableSkipped(table_id, 0);
  }
  const bool skipped = event_skipped_tables_.contains(table_id);
  for (auto& [placement_uuid, cluster] : clusters_) {
    auto it = cluster.per_table_states_.find(table_id);
    if (it != cluster.per_table_states_.end()) {
      it->second->SetSkippedByEvents(skipped);
    }
  }
}

void ClusterLoadBalancer::ResetRunData() {
  // All clusters: the table counts and the skipped tablets are per table, not per cluster.
  for (auto& [placement_uuid, cluster] : clusters_) {
    for (auto* table_state : cluster.table_sets.run_data) {
      table_state->tablets_added_.clear();
      table_state->SetHasReplicasThisRun(false);
      if (!table_state->skipped_by_run()) {
        continue;
      }
      table_state->SetSkippedByRun(false);
      if (!event_skipped_tables_.contains(table_state->table_id_)) {
        global_state_->SetTableCounted(table_state->table_id_, true);
        global_state_->SetTableSkipped(table_state->table_id_, 0);
      }
    }
    cluster.table_sets.run_data.clear();
  }
}

void ClusterLoadBalancer::SkipTableForRun(const TableInfoPtr& table, const std::string& message) {
  LOG_AND_COUNT_SKIPPED_TABLE(1 /* vlog_level */, table, message);
  auto it = per_table_states().find(table->id());
  if (it != per_table_states().end()) {
    it->second->SetSkippedByRun(true);
  }
}

void ClusterLoadBalancer::AddClusterMetrics() {
  auto& sets = cluster_->table_sets;
  for (auto* table_state : sets.metrics_changed) {
    TableRunMetrics metrics;
    if (!table_state->skipped()) {
      state_ = table_state;
      // The estimate of a table is calculated again only after one of its inputs changed.
      if (!state_->load_estimate_) {
        state_->load_estimate_ = EstimateTableLoadDifference();
      }
      const auto& num_adds = *state_->load_estimate_;
      if (num_adds.ok()) {
        metrics.load_difference = *num_adds;
        metrics.data_to_balance_bytes = *num_adds * state_->average_tablet_size_;
      } else {
        YB_LOG_EVERY_N_SECS_OR_VLOG(WARNING, 10, 1)
            << "No valid load distribution found for table " << state_->table_id_ << ": "
            << StatusToString(num_adds.status());
      }
      metrics.tablets_in_wrong_placement = get_total_wrong_placement();
      metrics.blacklisted_leaders = get_badly_placed_leaders();
    }
    auto& counted = table_state->counted_metrics_;
    sets.metrics.load_difference += metrics.load_difference - counted.load_difference;
    sets.metrics.data_to_balance_bytes +=
        metrics.data_to_balance_bytes - counted.data_to_balance_bytes;
    sets.metrics.tablets_in_wrong_placement +=
        metrics.tablets_in_wrong_placement - counted.tablets_in_wrong_placement;
    sets.metrics.blacklisted_leaders += metrics.blacklisted_leaders - counted.blacklisted_leaders;
    counted = metrics;
  }
  sets.metrics_changed.clear();
  state_ = nullptr;
  per_run_state_->total_table_load_difference_ +=
      narrow_cast<uint32_t>(sets.metrics.load_difference);
  per_run_state_->estimated_data_to_balance_bytes_ += sets.metrics.data_to_balance_bytes;
  per_run_state_->tablets_in_wrong_placement_ +=
      narrow_cast<uint32_t>(sets.metrics.tablets_in_wrong_placement);
  per_run_state_->blacklisted_leaders_ += narrow_cast<uint32_t>(sets.metrics.blacklisted_leaders);
}

void ClusterLoadBalancer::SetTableStateCluster(
    const std::string& placement_uuid, const ClusterState& cluster,
    PerTableLoadState* table_state) {
  auto type = cluster.type;
  auto cluster_placement_uuid = placement_uuid;
  std::string live_placement_uuid;
  GetClusterPlacement(&type, &cluster_placement_uuid, &live_placement_uuid);
  table_state->SetCluster(type, cluster_placement_uuid, live_placement_uuid);
}

void ClusterLoadBalancer::UpdateTableStateClusters() {
  for (auto& [placement_uuid, cluster] : clusters_) {
    for (auto& [table_id, table_state] : cluster.per_table_states_) {
      SetTableStateCluster(placement_uuid, cluster, table_state.get());
    }
  }
}

void ClusterLoadBalancer::AddTableState(
    const std::string& placement_uuid, ClusterState* cluster, const TableId& table_id) {
  auto& table_state = cluster->per_table_states_[table_id];
  const bool added = !table_state;
  if (added) {
    table_state = std::make_unique<PerTableLoadState>(global_state_.get());
    table_state->table_id_ = table_id;
    table_state->options_ = &cluster->options;
    table_state->SetClusterSets(&cluster->table_sets);
    table_state->SetSkippedByEvents(event_skipped_tables_.contains(table_id));
    auto tasks_it = global_state_->pending_tasks_.find(table_id);
    if (tasks_it != global_state_->pending_tasks_.end()) {
      for (const auto& pending_task : tasks_it->second) {
        table_state->SetPendingTask(
            pending_task.task_type, pending_task.tablet_id, pending_task.ts_uuid,
            true /* added */);
      }
    }
  }
  SetTableStateCluster(placement_uuid, *cluster, table_state.get());
  if (added) {
    AddTabletsToTableState(placement_uuid, *cluster, table_state.get());
  }
}

// The events of these tablets came before the table state: do for it what they do.
void ClusterLoadBalancer::AddTabletsToTableState(
    const std::string& placement_uuid, const ClusterState& cluster,
    PerTableLoadState* table_state) {
  const auto* tablets = global_state_->TabletsOfTable(table_state->table_id_);
  if (!tablets) {
    return;
  }
  auto type = cluster.type;
  auto cluster_placement_uuid = placement_uuid;
  std::string live_placement_uuid;
  GetClusterPlacement(&type, &cluster_placement_uuid, &live_placement_uuid);
  for (const auto& tablet_id : *tablets) {
    if (!global_state_->IsTabletRunning(tablet_id)) {
      continue;
    }
    table_state->AddRunningTablet(tablet_id);
    table_state->SetTabletReplicaState(
        tablet_id,
        global_state_->TabletReplicaState(
            tablet_id, type, cluster_placement_uuid, live_placement_uuid));
    const auto replicas = global_state_->TabletReplicas(tablet_id);
    if (!replicas) {
      continue;
    }
    for (const auto& [ts_uuid, replica] : *replicas) {
      const auto* ts_placement_uuid = global_state_->PlacementUuidOf(ts_uuid);
      if (ts_placement_uuid && *ts_placement_uuid == placement_uuid) {
        table_state->AddTabletServerEntry(ts_uuid);
      }
    }
  }
}

void ClusterLoadBalancer::EraseTableState(const TableId& table_id) {
  for (auto& [placement_uuid, cluster] : clusters_) {
    auto it = cluster.per_table_states_.find(table_id);
    if (it == cluster.per_table_states_.end()) {
      continue;
    }
    if (state_ == it->second.get()) {
      state_ = nullptr;
    }
    cluster.per_table_states_.erase(it);
  }
}

void ClusterLoadBalancer::ApplyClusterRemoved(const ClusterBalancerItem& item) {
  auto it = clusters_.find(item.placement_uuid);
  if (it == clusters_.end()) {
    return;
  }
  if (cluster_ == &it->second) {
    state_ = nullptr;
    cluster_ = nullptr;
  }
  clusters_.erase(it);
  UpdateTableStateClusters();
  UpdateTabletsOfAllTServers();
}

void ClusterLoadBalancer::ApplyTabletStateChanged(const ClusterBalancerItem& item) {
  const TableId old_table_id = global_state_->TableOfTablet(item.tablet_id);
  global_state_->SetTabletState(
      item.tablet_id, item.table_id, item.tablet_running, item.tablet_hidden, item.split_children);
  // A table's state has an entry for each running tablet of the table.
  for (auto& [placement_uuid, cluster] : clusters_) {
    if (old_table_id != item.table_id) {
      auto old_it = cluster.per_table_states_.find(old_table_id);
      if (old_it != cluster.per_table_states_.end()) {
        old_it->second->EraseTablet(item.tablet_id);
      }
    }
    auto it = cluster.per_table_states_.find(item.table_id);
    if (it == cluster.per_table_states_.end()) {
      continue;
    }
    if (item.tablet_running) {
      it->second->AddRunningTablet(item.tablet_id);
    } else {
      it->second->EraseTablet(item.tablet_id);
    }
  }
  UpdateSplitParentFlag(item.tablet_id);
  UpdateTabletReplicaState(item.tablet_id);
  // The parent of a split child depends on the child.
  if (const auto* parent_id = global_state_->SplitParentOf(item.tablet_id)) {
    UpdateSplitParentFlag(*parent_id);
  }
}

void ClusterLoadBalancer::UpdateSplitParentFlag(const TabletId& tablet_id) {
  const auto& table_id = global_state_->TableOfTablet(tablet_id);
  const bool is_split_parent = global_state_->IsSplitParent(tablet_id);
  for (auto& [placement_uuid, cluster] : clusters_) {
    auto it = cluster.per_table_states_.find(table_id);
    if (it != cluster.per_table_states_.end()) {
      it->second->SetSplitParent(tablet_id, is_split_parent);
    }
  }
  // CBTabletServerMetadata::split_parent_tablets follows the flag.
  UpdateTabletReplicaState(tablet_id);
}

void ClusterLoadBalancer::ApplyTabletRemoved(const ClusterBalancerItem& item) {
  const TableId table_id = global_state_->TableOfTablet(item.tablet_id);
  global_state_->RemoveTablet(item.tablet_id);
  for (auto& [placement_uuid, cluster] : clusters_) {
    auto it = cluster.per_table_states_.find(table_id);
    if (it != cluster.per_table_states_.end()) {
      it->second->EraseTablet(item.tablet_id);
    }
  }
  if (const auto* parent_id = global_state_->SplitParentOf(item.tablet_id)) {
    UpdateSplitParentFlag(*parent_id);
  }
}

void ClusterLoadBalancer::ApplyReplicationFactorChanged(const ClusterBalancerItem& item) {
  for (auto& [placement_uuid, cluster] : clusters_) {
    for (auto& [table_id, table_state] : cluster.per_table_states_) {
      table_state->UpdateAllTabletReplicaCounts();
    }
  }
}

void ClusterLoadBalancer::ApplyLeaderStepDownFailed(const ClusterBalancerItem& item) {
  global_state_->SetLeaderStepDownFailure(item.tablet_id, item.ts_uuid, item.failure_time);
  const auto& table_id = global_state_->TableOfTablet(item.tablet_id);
  for (auto& [placement_uuid, cluster] : clusters_) {
    auto it = cluster.per_table_states_.find(table_id);
    if (it != cluster.per_table_states_.end()) {
      it->second->SetLeaderStepDownFailure(item.tablet_id, item.ts_uuid, item.failure_time);
    }
  }
}

void ClusterLoadBalancer::ApplyLeaderStepDownFailureExpired(const ClusterBalancerItem& item) {
  global_state_->EraseLeaderStepDownFailure(item.tablet_id, item.ts_uuid, item.failure_time);
  const auto& table_id = global_state_->TableOfTablet(item.tablet_id);
  for (auto& [placement_uuid, cluster] : clusters_) {
    auto it = cluster.per_table_states_.find(table_id);
    if (it != cluster.per_table_states_.end()) {
      it->second->EraseLeaderStepDownFailure(item.tablet_id, item.ts_uuid, item.failure_time);
    }
  }
}

void ClusterLoadBalancer::ApplyTabletReplicasChanged(const ClusterBalancerItem& item) {
  global_state_->SetTabletReplicas(item.tablet_id, item.replicas);
  const auto& table_id = global_state_->TableOfTablet(item.tablet_id);
  const uint64_t size = global_state_->TabletSize(item.tablet_id);
  for (auto& [placement_uuid, cluster] : clusters_) {
    auto it = cluster.per_table_states_.find(table_id);
    if (it != cluster.per_table_states_.end()) {
      it->second->SetTabletSize(item.tablet_id, size);
    }
  }
  UpdateTabletReplicaState(item.tablet_id);
  if (!item.replicas) {
    return;
  }
  // A tablet server that got a replica of a running tablet gets an entry in the table's state of
  // its cluster.
  for (const auto& [ts_uuid, replica] : *item.replicas) {
    const auto* placement_uuid = global_state_->PlacementUuidOf(ts_uuid);
    if (!placement_uuid) {
      continue;
    }
    auto cluster_it = clusters_.find(*placement_uuid);
    if (cluster_it == clusters_.end()) {
      continue;
    }
    auto it = cluster_it->second.per_table_states_.find(table_id);
    if (it != cluster_it->second.per_table_states_.end() &&
        it->second->per_tablet_meta_.contains(item.tablet_id)) {
      it->second->AddTabletServerEntry(ts_uuid);
    }
  }
}

void ClusterLoadBalancer::ApplyTaskAdded(const ClusterBalancerItem& item) {
  global_state_->SetTabletTask(item.tablet_id, item.task_type, item.ts_uuid, true /* added */);
  // Does nothing for a task of a run, which the run already added.
  AddPendingTask(item.task_type, item.table_id, item.tablet_id, item.ts_uuid, item.task);
  UpdateTabletReplicaState(item.tablet_id);
}

void ClusterLoadBalancer::ApplyTaskRemoved(const ClusterBalancerItem& item) {
  global_state_->SetTabletTask(item.tablet_id, item.task_type, item.ts_uuid, false /* added */);
  RemovePendingTask(item.table_id, item.task.get());
  UpdateTabletReplicaState(item.tablet_id);
}

void ClusterLoadBalancer::AddPendingTask(
    ClusterBalancerTaskType task_type, const TableId& table_id, const TabletId& tablet_id,
    const TabletServerId& ts_uuid,
    const std::shared_ptr<RetryingRpcTask>& task) {
  if (!global_state_->AddPendingTask(
          table_id, {.task_type = task_type, .tablet_id = tablet_id, .ts_uuid = ts_uuid,
                     .task = task})) {
    return;
  }
  for (auto& [placement_uuid, cluster] : clusters_) {
    auto it = cluster.per_table_states_.find(table_id);
    if (it != cluster.per_table_states_.end()) {
      it->second->SetPendingTask(task_type, tablet_id, ts_uuid, true /* added */);
    }
  }
}

void ClusterLoadBalancer::RemovePendingTask(
    const TableId& table_id, const RetryingRpcTask* task) {
  const auto removed = global_state_->RemovePendingTask(table_id, task);
  if (!removed) {
    return;
  }
  // Another task of the same type for the tablet takes the entry: a finished stepdown can start a
  // second RemoveServer for a tablet.
  const bool is_tier = removed->task_type == ClusterBalancerTaskType::kAlterTabletTier;
  const auto* other = global_state_->FindPendingTask(
      table_id, removed->task_type, removed->tablet_id, is_tier ? &removed->ts_uuid : nullptr);
  for (auto& [placement_uuid, cluster] : clusters_) {
    auto it = cluster.per_table_states_.find(table_id);
    if (it == cluster.per_table_states_.end()) {
      continue;
    }
    if (other) {
      it->second->SetPendingTask(
          other->task_type, other->tablet_id, other->ts_uuid, true /* added */);
    } else {
      it->second->SetPendingTask(
          removed->task_type, removed->tablet_id, removed->ts_uuid, false /* added */);
    }
  }
}

void ClusterLoadBalancer::ApplyTServerDead(const ClusterBalancerItem& item) {
  TServerLivenessChanged(item.ts->permanent_uuid());
}

void ClusterLoadBalancer::ApplyTServerBack(const ClusterBalancerItem& item) {
  TServerLivenessChanged(item.ts->permanent_uuid());
}

void ClusterLoadBalancer::TServerLivenessChanged(const TabletServerId& ts_uuid) {
  global_state_->UpdateTabletSetsOf(ts_uuid);
  global_state_->UpdateDeadTServer(ts_uuid);
  // The replica state of a tablet also reads the liveness of a blacklisted tablet server, which
  // is never in dead_tservers_.
  UpdateTabletsOfTServer(ts_uuid);
  UpdateSortedLoadMember(ts_uuid);
}

void ClusterLoadBalancer::ApplyTServerQuiet(const ClusterBalancerItem& item) {
  SetTServerQuiet(item.ts, true /* quiet */);
}

void ClusterLoadBalancer::ApplyTServerNotQuiet(const ClusterBalancerItem& item) {
  SetTServerQuiet(item.ts, false /* quiet */);
}

void ClusterLoadBalancer::SetTServerQuiet(const TSDescriptorPtr& ts_desc, bool quiet) {
  const auto& ts_uuid = ts_desc->permanent_uuid();
  auto it = global_state_->ts_descs_.find(ts_uuid);
  // A tablet server that registered again has a newer descriptor here, with its own timer.
  if (it == global_state_->ts_descs_.end() || it->second != ts_desc) {
    return;
  }
  auto& quiet_tservers = global_state_->quiet_tservers_;
  const bool changed =
      quiet ? quiet_tservers.insert(ts_uuid).second : quiet_tservers.erase(ts_uuid) > 0;
  if (!changed) {
    return;
  }
  for (auto& [placement_uuid, cluster] : clusters_) {
    for (auto& [table_id, table_state] : cluster.per_table_states_) {
      table_state->UpdateSortedLeaderLoadMember(ts_uuid);
    }
  }
}

void ClusterLoadBalancer::UpdateSortedLoadMember(const TabletServerId& ts_uuid) {
  for (auto& [placement_uuid, cluster] : clusters_) {
    for (auto& [table_id, table_state] : cluster.per_table_states_) {
      table_state->UpdateSortedLoadMember(ts_uuid);
    }
  }
}

void ClusterLoadBalancer::ApplyTabletMapAdded(const ClusterBalancerItem& item) {
  per_run_state_->tablet_map_[item.tablet->tablet_id()] = item.tablet;
}

void ClusterLoadBalancer::ApplyTabletMapErased(const ClusterBalancerItem& item) {
  per_run_state_->tablet_map_.erase(item.tablet_id);
}

void ClusterLoadBalancer::ApplyTableAdded(const ClusterBalancerItem& item) {
  per_run_state_->tables_.AddOrReplace(item.table);
  // A run gets only primary tables.
  if (item.table->IsSecondaryTable()) {
    EraseTableState(item.table->id());
    event_skipped_tables_.erase(item.table->id());
    return;
  }
  for (auto& [placement_uuid, cluster] : clusters_) {
    AddTableState(placement_uuid, &cluster, item.table->id());
    SetTablePlacement(placement_uuid, &cluster, item.table);
  }
  UpdateTableSkip(item.table);
  // A new table state does not have the tablets of the table that are on a dead tablet server.
  UpdateTabletsOfDeadTServers();
}

void ClusterLoadBalancer::ApplyTableErased(const ClusterBalancerItem& item) {
  per_run_state_->tables_.Erase(item.table_id);
  EraseTableState(item.table_id);
  event_skipped_tables_.erase(item.table_id);
  std::lock_guard l(mutex_);
  skipped_tables_.erase(item.table_id);
}

void ClusterLoadBalancer::ApplyTableStateChanged(const ClusterBalancerItem& item) {
  // A run does not get colocated user tables, so they are not in the list of skipped tables.
  if (item.table->IsSecondaryTable()) {
    return;
  }
  for (auto& [placement_uuid, cluster] : clusters_) {
    SetTablePlacement(placement_uuid, &cluster, item.table);
  }
  UpdateTableSkip(item.table);
  const bool skip = SkipLoadBalancing(*item.table);
  std::lock_guard l(mutex_);
  if (skip) {
    skipped_tables_[item.table->id()] = item.table;
  } else {
    skipped_tables_.erase(item.table->id());
  }
}

// Reduce remaining_tasks by pending_tasks value, after sanitizing inputs.
template <class T>
void set_remaining(T pending_tasks, T* remaining_tasks) {
  if (pending_tasks > *remaining_tasks) {
    LOG(WARNING) << "Pending tasks > max allowed tasks: " << pending_tasks << " > "
                 << *remaining_tasks;
    *remaining_tasks = 0;
  } else {
    *remaining_tasks -= pending_tasks;
  }
}

// Needed as we have a unique_ptr to the forward declared PerTableLoadState class.
ClusterLoadBalancer::~ClusterLoadBalancer() {
  // A table state takes itself out of the global state when it is destroyed.
  clusters_.clear();
}

void ClusterLoadBalancer::InitMetrics() {
  is_load_balancing_enabled_metric_ = METRIC_is_load_balancing_enabled.Instantiate(
      catalog_manager_->master_->metric_entity_cluster(), 0);
  tablets_in_wrong_placement_metric_ = METRIC_tablets_in_wrong_placement.Instantiate(
      catalog_manager_->master_->metric_entity_cluster(), 0);
  blacklisted_leaders_metric_ = METRIC_blacklisted_leaders.Instantiate(
      catalog_manager_->master_->metric_entity_cluster(), 0);
  total_table_load_difference_metric_ = METRIC_total_table_load_difference.Instantiate(
      catalog_manager_->master_->metric_entity_cluster(), 0);
  estimated_data_to_balance_bytes_metric_ = METRIC_estimated_data_to_balance_bytes.Instantiate(
      catalog_manager_->master_->metric_entity_cluster(), 0);
}

void ClusterLoadBalancer::TrackTask(const std::shared_ptr<RetryingRpcTask>& task) {
  global_state_->activity_info_.AddTask(task);
}

// This function uses the following stratification of vlog levels:
//  - Things that are printed at most once per run can be at any level >= 1
//  - Things that are printed at most once per table per run can be at any level >= 2
//  - Things that are printed multiple times per table per run can be at any level >= 3
void ClusterLoadBalancer::RunClusterBalancerWithOptions(const std::string& placement_uuid) {
  VLOG(1) << "Running cluster balancer";

  auto cluster_it = clusters_.find(placement_uuid);
  if (cluster_it == clusters_.end()) {
    // The cluster was removed after the run took the list of clusters.
    return;
  }
  cluster_ = &cluster_it->second;
  // The flags give the limits of the run. The table states keep a pointer to the object.
  auto& options = cluster_->options;
  std::destroy_at(&options);
  std::construct_at(&options);
  options.type = cluster_->type;
  options.placement_uuid = placement_uuid;
  options.live_placement_uuid.clear();
  for (const auto& [uuid, cluster] : clusters_) {
    if (cluster.type == ReplicaType::kLive) {
      options.live_placement_uuid = uuid;
    }
  }
  VLOG(2) << "Cluster balancer options: " << options.ToString();
  const auto tables = per_run_state_->tables_.GetPrimaryTables();
  VLOG(1) << "Global state before analyzing tablets: "  << global_state_->ToString();
  global_state_->pass_placement_uuid_ = options.type == ReplicaType::kLive
      ? options.live_placement_uuid : options.placement_uuid;

  VLOG_IF(1, !FLAGS_transaction_tables_use_preferred_zones)
      << "FLAGS_transaction_tables_use_preferred_zones is not set. "
      << "Transaction tables will not respect leadership affinity.";

  int remaining_adds = options.kMaxConcurrentAdds;
  int remaining_removals = options.kMaxConcurrentRemovals;
  int remaining_leader_moves = options.kMaxConcurrentLeaderMoves;

  int pending_add_replica_tasks = 0;
  int pending_remove_replica_tasks = 0;
  int pending_stepdown_leader_tasks = 0;

  // The events keep which tables a run takes (PerTableLoadState::skipped). What is left for the
  // run is below; none of it goes over all tables.
  ResetRunData();

  const std::string test_skip_table_id = FLAGS_TEST_load_balancer_skip_table_id;
  if (PREDICT_FALSE(!test_skip_table_id.empty())) {
    const auto table = per_run_state_->tables_.FindTableOrNull(test_skip_table_id);
    if (table && !event_skipped_tables_.contains(test_skip_table_id)) {
      SkipTableForRun(
          table,
          Format("Skipping cluster balancing for table $0 as requested by "
                 "FLAGS_TEST_load_balancer_skip_table_id", test_skip_table_id));
      global_state_->SetTableCounted(test_skip_table_id, false);
    }
  }

  for (const auto& [table_id, reason] : event_skipped_tables_) {
    if (reason != TableSkipReason::kNoPlacement) {
      continue;
    }
    const auto table = per_run_state_->tables_.FindTableOrNull(table_id);
    if (!table) {
      continue;
    }
    // Placement information was not present in catalog manager cache. This is probably a
    // recently created table, skip cluster balancing for now, hopefully by the next run,
    // the background task in the catalog manager will pick up the placement information
    // for this table from the PG catalog tables.
    // TODO(deepthi) Keep track of the number of times this happens, take appropriate action
    // if placement stays missing over period of time.
    LOG_AND_COUNT_SKIPPED_TABLE(
        1 /* vlog_level */, table,
        Format("Skipping cluster balancing for table $0 as its placement information is not "
               "available yet", table_id));
  }

  // A table with no read replica placement and no replica in this read replica cluster has
  // nothing to balance here: its state is skipped until a run finds a replica.
  // The mocked balancer does not keep the replicas of the tablets in the global state.
  if (options.type == ReplicaType::kReadOnly && global_state_->keeps_table_sets_) {
    for (const auto& table_id : global_state_->TablesWithReplicasIn(
             options.placement_uuid, options.live_placement_uuid)) {
      const auto state_it = per_table_states().find(table_id);
      if (state_it != per_table_states().end() &&
          !state_it->second->has_read_replica_placement_) {
        state_it->second->SetHasReplicasThisRun(true);
      }
    }
  }

  // Whether the placement of a table of the run names a storage tier, for the tier step's loop
  // guard.
  bool any_tiered_placement = false;
  if (FLAGS_enable_tiered_storage) {
    for (const auto& [table_id, table_state] : per_table_states()) {
      if (!table_state->skipped() && !table_state->placement_.storage_tier().empty()) {
        any_tiered_placement = true;
        break;
      }
    }
  }

  // Only a table with a pending task of the cluster balancer has something to count. The task
  // events keep the list.
  for (const auto& [table_id, pending_tasks] : global_state_->pending_tasks_) {
    const auto state_it = per_table_states().find(table_id);
    if (state_it == per_table_states().end() || state_it->second->skipped()) {
      continue;
    }
    const auto table = per_run_state_->tables_.FindTableOrNull(table_id);
    if (!table) {
      continue;
    }
    state_ = state_it->second.get();
    Status s = CountPendingTasks(table,
                                 &pending_add_replica_tasks,
                                 &pending_remove_replica_tasks,
                                 &pending_stepdown_leader_tasks);
    if (!s.ok()) {
      // Found uninitialized ts_meta, so don't load balance this table yet.
      SkipTableForRun(
          table,
          Format("Skipping cluster balancing for table $0: $1", table_id, StatusToString(s)));
      global_state_->SetTableCounted(table_id, false);
      continue;
    }
    VLOG(2) << "Table " << table_id << " has " << pending_add_replica_tasks << " pending adds, "
            << pending_remove_replica_tasks << " pending removes, "
            << pending_stepdown_leader_tasks << " pending leader stepdowns";
  }

  if (pending_add_replica_tasks + pending_remove_replica_tasks + pending_stepdown_leader_tasks> 0) {
    LOG(INFO) << "Total pending adds=" << pending_add_replica_tasks << ", total pending removals="
              << pending_remove_replica_tasks << ", total pending leader stepdowns="
              << pending_stepdown_leader_tasks;
    if (PREDICT_FALSE(FLAGS_TEST_load_balancer_wait_after_count_pending_tasks_ms > 0)) {
      LOG(INFO) << "Sleeping after finding pending tasks for "
                << FLAGS_TEST_load_balancer_wait_after_count_pending_tasks_ms << " ms";
      SleepFor(
          MonoDelta::FromMilliseconds(FLAGS_TEST_load_balancer_wait_after_count_pending_tasks_ms));
    }
  }

  set_remaining(pending_add_replica_tasks, &remaining_adds);
  set_remaining(pending_remove_replica_tasks, &remaining_removals);
  set_remaining(pending_stepdown_leader_tasks, &remaining_leader_moves);

  // At the start of the run, report cluster balancer state that might prevent it from running
  // smoothly.
  ReportUnusualClusterBalancerState();

  const auto skip_after_error = [this](PerTableLoadState* table_state, const Status& status)
      REQUIRES(shared_state_mutex_) {
    const auto table = per_run_state_->tables_.FindTableOrNull(table_state->table_id_);
    if (!table) {
      table_state->SetSkippedByRun(true);
      return;
    }
    SkipTableForRun(
        table,
        Format("Skipping cluster balancing for table $0: $1", table->id(),
               StatusToString(status)));
  };

  // Only a table with a tablet in one of the sets of CheckTablets has something to check.
  const std::vector<PerTableLoadState*> tables_to_check(
      cluster_->table_sets.to_check.begin(), cluster_->table_sets.to_check.end());
  for (auto* table_state : tables_to_check) {
    if (table_state->skipped()) {
      continue;
    }
    const auto status = table_state->CheckTablets();
    if (!status.ok()) {
      skip_after_error(table_state, status);
    }
  }

  // Only a table with a pending task has tasks to apply.
  for (const auto& [table_id, pending_tasks] : global_state_->pending_tasks_) {
    const auto state_it = per_table_states().find(table_id);
    if (state_it == per_table_states().end() || state_it->second->skipped()) {
      continue;
    }
    const auto status = state_it->second->ApplyPendingTasks();
    if (!status.ok()) {
      skip_after_error(state_it->second.get(), status);
    }
  }

  AddClusterMetrics();

  VLOG(1) << "Global state after analyzing all tablets: " << global_state_->ToString();
  TEST_SYNC_POINT("ClusterLoadBalancer::RunClusterBalancer:AnalysisDone");

  bool task_added = false;
  // Output parameters are unused in the cluster balancer, but useful in testing.
  TabletId out_tablet_id;
  TabletServerId out_from_ts;
  TabletServerId out_to_ts;

  // Process under-replicated tablets before general tablet moves since these are highest priority.
  ProcessUnderReplicatedTablets(remaining_adds, task_added, out_tablet_id, out_to_ts);

  // Tier migrations have their own caps, so a run out of add/remove/leader budget still visits
  // every table for them: while some analyzed placement names a tier and the cap has room, and
  // while there are awaiting-report entries, which only a visit keeps alive
  // (PruneTierMigrationsAwaitingReport). An untiered cluster keeps the early break.
  const auto tier_step_pending = [this, &options, any_tiered_placement] {
    if (!FLAGS_enable_tiered_storage) {
      return false;
    }
    return (any_tiered_placement &&
            global_state_->TotalTierMigrationsInFlight() <
                options.kMaxConcurrentTierMigrations) ||
           !tier_migrations_awaiting_report_.empty();
  };

  // Iterate over all the tables to take actions based on the data collected on the previous loop.
  for (const auto& table : tables) {
    state_ = nullptr;
    if (remaining_adds == 0 && remaining_removals == 0 && remaining_leader_moves == 0 &&
        !tier_step_pending()) {
      break;
    }

    auto it = per_table_states().find(table->id());
    if (it == per_table_states().end() || it->second->skipped()) {
      // If the table state doesn't exist, it didn't get analyzed by the previous iteration.
      VLOG(2) << "Unable to find table state for table " << table->id()
              << ". Skipping cluster balancing execution";
      continue;
    }
    state_ = it->second.get();

    VLOG(2) << "Per table state for table: " << table->id() << ", " << state_->ToString();
    VLOG(2) << "Global state: " << global_state_->ToString();
    VLOG(2) << "Sorted load: " << table->id() << ", " << GetSortedLoad();
    VLOG(2) << "Sorted leader load: " << table->id() << ", " << GetSortedLeaderLoad();

    if (!PREDICT_FALSE(FLAGS_TEST_load_balancer_handle_under_replicated_tablets_only)) {
      // Handle cleanup after over-replication.
      for (; remaining_removals > 0; --remaining_removals) {
        if (state_->allow_only_leader_balancing_) {
          YB_LOG_EVERY_N_SECS_OR_VLOG(INFO, 30, 2)
              << "Skipping removing replicas. Only leader balancing table " << table->id();
          break;
        }
        auto handle_remove = HandleRemoveReplicas(&out_tablet_id, &out_from_ts);
        if (!handle_remove.ok()) {
      LOG_AND_COUNT_WARNING(
          2 /* vlog_level */,
              ClusterBalancerWarningType::kTableRemoveReplicas,
              Format("Skipping removing replicas for table $0: $1", table->id(),
                    StatusToString(handle_remove)));
          break;
        }
        if (!*handle_remove) {
          break;
        }

        VLOG(3) << "Sorted load after HandleRemoveReplicas: " << GetSortedLoad();
        task_added = true;
      }
    }

    // Handle adding and moving replicas.
    for ( ; remaining_adds > 0; --remaining_adds) {
      if (state_->allow_only_leader_balancing_) {
        YB_LOG_EVERY_N_SECS_OR_VLOG(INFO, 30, 2)
            << "Skipping adding replicas. Only leader balancing table " << table->id();
        break;
      }
      auto handle_add = HandleAddReplicas(&out_tablet_id, &out_from_ts, &out_to_ts);
      if (!handle_add.ok()) {
      LOG_AND_COUNT_WARNING(
          2 /* vlog_level */,
              ClusterBalancerWarningType::kTableAddReplicas,
              Format("Skipping adding replicas for table $0: $1", table->id(),
                    StatusToString(handle_add)));
          break;
      }
      if (!*handle_add) {
        break;
      }

      VLOG(3) << "Sorted load after HandleAddReplicas: " << GetSortedLoad();
      task_added = true;
    }

    // Tiered storage: replicas whose placement asks for another tier than they target. After
    // placement fixes, so a replica this run decided to remove is already pending removal and
    // the step skips it instead of migrating it first. Transaction status tablets have no
    // regular RocksDB, so there is nothing to migrate.
    if (FLAGS_enable_tiered_storage && !state_->allow_only_leader_balancing_ &&
        table->GetTableType() != TRANSACTION_STATUS_TABLE_TYPE) {
      while (true) {
        auto handle_tier = HandleTierMigrations(&out_tablet_id, &out_to_ts);
        if (!handle_tier.ok()) {
          LOG_AND_COUNT_WARNING(
              2 /* vlog_level */, ClusterBalancerWarningType::kTableTierMigrations,
              Format("Skipping tier migrations for table $0: $1", table->id(),
                     StatusToString(handle_tier)));
          break;
        }
        if (!*handle_tier) {
          break;
        }
        task_added = true;
      }
    }

    if (PREDICT_FALSE(FLAGS_TEST_load_balancer_handle_under_replicated_tablets_only)) {
      LOG(INFO) << "Skipping remove replicas and leader moves for " << table->id()
                << " because FLAGS_TEST_load_balancer_handle_under_replicated_tablets_only is set.";
      continue;
    }

    // Handle tablet servers with too many leaders.
    // Check the current pending tasks per table to ensure we don't trigger the same task.
    size_t table_remaining_leader_moves = state_->options_->kMaxConcurrentLeaderMovesPerTable;
    set_remaining(state_->pending_stepdown_leader_tasks_[table->id()].size(),
                  &table_remaining_leader_moves);
    VLOG(2) << "Remaining leader moves for table " << table->id() << " is "
            << table_remaining_leader_moves;
    // Keep track of both the global and per table limit on number of moves.
    for ( ;
         remaining_leader_moves > 0 && table_remaining_leader_moves > 0;
         --remaining_leader_moves, --table_remaining_leader_moves) {
      auto handle_leader = HandleLeaderMoves(&out_tablet_id, &out_from_ts, &out_to_ts);
      if (!handle_leader.ok()) {
      LOG_AND_COUNT_WARNING(
          2 /* vlog_level */,
            ClusterBalancerWarningType::kTableLeaderMoves,
            Format("Skipping moving leaders for table $0: $1", table->id(),
                StatusToString(handle_leader)));
        break;
      }
      if (!*handle_leader) {
        break;
      }

      VLOG(3) << "Sorted leader load after HandleLeaderMoves: " << GetSortedLeaderLoad();
      task_added = true;
    }
  }

  auto tservers_low_on_disk = global_state_->DescribeTabletServersLowOnDiskSpace();
  if (!tservers_low_on_disk.empty()) {
    YB_LOG_EVERY_N_SECS_OR_VLOG(WARNING, 300, 1) << Format(
        "$0 tablet server(s) are low on disk, with less than $1% of their capacity free: $2",
        tservers_low_on_disk.size(), FLAGS_load_balancer_min_free_disk_space_pct,
        AsString(tservers_low_on_disk));
  }
}

std::vector<ClusterLoadBalancer::UnderReplicatedTabletInfo>
ClusterLoadBalancer::CollectUnderReplicatedTablets() {
  std::vector<UnderReplicatedTabletInfo> under_replicated_tablets;
  // Order doesn't matter since we sort later. Only these tables have a tablet to add here.
  for (auto* state : cluster_->table_sets.missing_replicas) {
    if (state->skipped()) {
      continue;
    }
    for (const auto& tablet_id : state->tablets_missing_replicas_) {
      const auto& tablet_meta = state->per_tablet_meta_[tablet_id];
      if (tablet_meta.leader_uuid.empty()) {
        // If the tablet doesn't have a leader, then we are unable to balance it.
        continue;
      }
      under_replicated_tablets.emplace_back(tablet_id, tablet_meta.NumReplicas(), state);
    }
  }
  // Sort by number of replicas, so we focus on tablets with fewer replicas first.
  std::sort(under_replicated_tablets.begin(), under_replicated_tablets.end());
  return under_replicated_tablets;
}

void ClusterLoadBalancer::ProcessUnderReplicatedTablets(
    int& remaining_adds, bool& task_added, TabletId& out_tablet_id, TabletServerId& out_to_ts) {
  auto under_replicated_tablets = CollectUnderReplicatedTablets();
  for (const auto& under_replicated_tablet : under_replicated_tablets) {
    if (remaining_adds == 0) {
      break;
    }

    state_ = under_replicated_tablet.table_state;
    if (state_->allow_only_leader_balancing_) {
      YB_LOG_EVERY_N_SECS_OR_VLOG(INFO, 30, 2)
          << "Skipping adding replicas. Only leader balancing table " << state_->table_id_;
      continue;
    }
    auto handle_add = HandleAddIfMissingPlacement(under_replicated_tablet.tablet_id, &out_to_ts);
    if (handle_add.ok() && *handle_add) {
      --remaining_adds;
      task_added = true;
      out_tablet_id = under_replicated_tablet.tablet_id;
    } else {
      LOG_AND_COUNT_WARNING(
          3 /* vlog_level */,
          ClusterBalancerWarningType::kTabletUnderReplicated,
          Format("Skipping adding replicas for under-replicated tablet $0: $1",
              under_replicated_tablet.tablet_id,
              handle_add.ok() ? "no valid tservers to place tablet" : StatusToString(handle_add)));
    }
  }
}

void ClusterLoadBalancer::RunClusterBalancer(const LeaderEpoch& epoch) {
  catalog_manager_->cluster_balancer_queue().WaitForItemsAdded();
  RunClusterBalancerPass(epoch);
}

void ClusterLoadBalancer::RunClusterBalancerPass(const LeaderEpoch& epoch) {
  AtomicFlagSleepMs(&FLAGS_TEST_load_balancer_wait_ms);
  per_run_state_->ResetCounters();
  if (!IsLoadBalancerEnabled()) {
    YB_LOG_EVERY_N_SECS_OR_VLOG(INFO, 10, 1) << "Cluster balancing is not enabled.";
    // The per-run metrics go to zero while balancing is off.
    UpdatePerRunMetrics();
    return;
  }
  epoch_ = epoch;
  ++tier_migration_run_;

  // One activity record for the run: every cluster writes into it. Only this thread reads and
  // writes it, so it needs no lock.
  PrepareGlobalStateForPass(true /* initialize_ts_descs */);
  global_state_->current_time_ = MonoTime::Now();
  // First, we load balance the live cluster. Then, we balance all read-only clusters.
  {
    // One lock for the whole run: the run works on the shared state directly, and the queue's
    // processing thread waits until every cluster is done.
    std::lock_guard shared_state_lock(shared_state_mutex_);
    // The moves that the queue's processing thread did not do yet. The run then moves a tablet
    // server at each change, because it reads the sorted sets.
    global_state_->SetDeferGlobalLoadChanges(false);
    std::vector<std::string> placement_uuids;
    for (auto type : {ReplicaType::kLive, ReplicaType::kReadOnly}) {
      for (const auto& [placement_uuid, cluster] : clusters_) {
        if (cluster.type == type) {
          placement_uuids.push_back(placement_uuid);
        }
      }
    }
    for (const auto& placement_uuid : placement_uuids) {
      RunClusterBalancerWithOptions(placement_uuid);
    }
    if (IsLoadBalancerEnabled()) {
      PruneTierMigrationsAwaitingReport();
    }
  }

  global_state_->activity_info_.run_end_time_ = MonoTime::Now();

  // Two interesting cases when updating can_perform_global_operations_ state:
  // If we previously couldn't balance global load, but now nothing is in flight for the tables
  // this run did not skip, enable global balancing.
  // If we previously could balance global load, but now the LB is busy, then it is busy balancing
  // global load or doing other operations (remove, etc.). In this case, we keep global balancing
  // enabled up until we perform a non-global balancing move (see GetLoadToMove() and
  // GetLeaderToMove()).
  // Warnings do not keep global balancing disabled, unless
  // FLAGS_load_balancer_allow_global_balancing_with_warnings is false. Tables the run skipped
  // are missing from the global load counts, MinGlobalLoadVarianceToBalance() accounts for them
  // for tablet moves.
  // TODO(julien) some small improvements can be made here, such as ignoring leader stepdown
  // tasks.
  can_perform_global_operations_ |= global_state_->activity_info_.CanPerformGlobalMoves();
  VLOG(1) << "Run ended: nothing in flight "
          << global_state_->activity_info_.CanPerformGlobalMoves() << ", remote bootstraps "
          << global_state_->activity_info_.has_ongoing_remote_bootstraps_
          << ", global moves allowed " << can_perform_global_operations_;

  // TODO(asrivastava): Once we have instrumentation for which bottleneck we are hitting, we could
  // add a check here to verify that either:
  // 1. Every pair of non-blacklisted tservers with the same placement have the same load.
  // 2. We are hitting some bottleneck.
  activity_buffer_.RecordActivity(std::move(global_state_->activity_info_));
  UpdatePerRunMetrics();
}

MonoTime ClusterLoadBalancer::LastRunTime() const {
  return GetLatestActivityInfo().run_end_time_;
}

Status ClusterLoadBalancer::IsIdle() const {
  if (IsLoadBalancerEnabled() && !activity_buffer_.IsIdle()) {
    return STATUS(
        IllegalState,
        "Task or error encountered recently.",
        MasterError(MasterErrorPB::LOAD_BALANCER_RECENTLY_ACTIVE));
  }
  return Status::OK();
}

void ClusterLoadBalancer::UpdatePerRunMetrics() {
  tablets_in_wrong_placement_metric_->set_value(per_run_state_->tablets_in_wrong_placement_);
  blacklisted_leaders_metric_->set_value(per_run_state_->blacklisted_leaders_);
  total_table_load_difference_metric_->set_value(per_run_state_->total_table_load_difference_);
  estimated_data_to_balance_bytes_metric_->set_value(
      per_run_state_->estimated_data_to_balance_bytes_);
}

ClusterBalancerActivityInfo ClusterLoadBalancer::GetLatestActivityInfo() const {
  // TODO(asrivastava): Aggregate all the warnings from the circular buffer to determine whether
  // the cluster balancer is stuck.
  return activity_buffer_.GetLatestActivityInfo();
}

bool ClusterLoadBalancer::CanBalanceGlobalLoad() const {
  return FLAGS_enable_global_load_balancing && can_perform_global_operations_;
}

double ClusterLoadBalancer::MinGlobalLoadVarianceToBalance() const {
  // Tablets of tables this run skipped are missing from the global counts, so the measured
  // variance between two tservers can be off by up to their number in either direction. Requiring
  // that much on top of the minimum guarantees the true variance is still at least the minimum,
  // so the move is one the complete counts would also make and it will not be reversed once the
  // skipped tables are counted again.
  // Only tablet moves use this, since reversing one costs a remote bootstrap. Global leader moves
  // are cheap to reverse and keep the plain minimum.
  return state_->options_->kMinLoadVarianceToBalance +
         global_state_->num_tablets_in_skipped_tables_;
}

void ClusterLoadBalancer::ReportMetrics() {
  is_load_balancing_enabled_metric_->set_value(IsLoadBalancerEnabled());
}

void ClusterLoadBalancer::ReportUnusualClusterBalancerState() const {
  // Report if any ts has a pending delete.
  for (const auto& [ts_uuid, tablet_ids] : global_state_->pending_deletes_) {
    LOG(INFO) << Format("tablet server $0 has a pending delete for tablets $1",
                        ts_uuid, yb::ToString(tablet_ids));
  }
}

void ClusterLoadBalancer::ResetTableStatePtr(const TableId& table_id, Options* options) {
  auto& table_state = per_table_states()[table_id];
  if (table_state) {
    // The data of one run. The events keep the rest.
    table_state->tablets_added_.clear();
    table_state->SetSkippedByRun(false);
  } else {
    LOG(DFATAL) << "No state for table " << table_id;
    table_state = std::make_unique<PerTableLoadState>(global_state_.get());
    table_state->table_id_ = table_id;
  }
  table_state->options_ = options;
  state_ = table_state.get();
}

Status ClusterLoadBalancer::AnalyzeTablets(const TableInfoPtr& table) {
  // The events of the tablets and of the tasks keep the load of the table. Only the checks are
  // left.
  RETURN_NOT_OK(state_->CheckTablets());
  return state_->ApplyPendingTasks();
}

Result<bool> ClusterLoadBalancer::HandleAddIfMissingPlacement(
    const TabletId& tablet_id, TabletServerId* out_to_ts) {
  const auto& tablet_meta = state_->per_tablet_meta_[tablet_id];
  // Below RF, skip the over-replication limit: the add restores RF. At RF with a placement below
  // its minimum, the add over-replicates until a replica is removed elsewhere, so the limit
  // applies.
  RETURN_NOT_OK(tablet_meta.is_under_replicated ? CheckRemoteBootstrapLimits() : CanAddReplicas());

  const auto& missing_placements = tablet_meta.under_replicated_placements;
  if (VLOG_IS_ON(3)) {
    std::ostringstream out;
    out << Format(
        "Tablet $0 has $1 placement(s) in which it is missing a replica. Finding "
        "valid TSs to add a replica to. Missing placements: ",
        tablet_id, missing_placements.size());
    for (auto& placements : missing_placements) {
      out << placements.ShortDebugString() << ", ";
    }
    VLOG(3) << out.str();
  }
  // Loop through TSs by load to find a TS that matches the placement needed and does not already
  // host this tablet.
  for (const auto& entry : state_->sorted_load_) {
    const auto& ts_uuid = entry.ts_uuid;
    // We added a tablet to the set with missing replicas both if it is under-replicated, and we
    // added a placement to the tablet_meta under_replicated_placements if the num replicas in
    // that placement is fewer than min_num_replicas. If the under-replicated tablet has a
    // placement that is under-replicated and the ts is not in that placement, then that ts
    // isn't valid.
    const auto& ts_desc = state_->TsDesc(ts_uuid);
    // Either we have specific placement blocks that are under-replicated, so confirm
    // that this TS matches or all the placement blocks have min_num_replicas
    // but overall num_replicas is fewer than expected.
    // In the latter case, we still need to conform to the placement rules.
    VLOG(3) << "Tablet " << tablet_id << " has " << missing_placements.size()
            << " missing placements, checking if we can add to tserver " << ts_uuid;
    if (missing_placements.empty() || tablet_meta.CanAddTSToMissingPlacements(ts_desc)) {
      // If we don't have any missing placements but are under-replicated then we need to
      // validate placement information in order to avoid adding to a wrong placement block.
      //
      // Do the placement check for both the cases.
      // If we have missing placements then this check is a tautology otherwise it matters.
      // There is no source tserver for this add, so pass an empty from_ts: placement maximums
      // are enforced strictly, with no same-block move exemption.
      bool can_choose_ts = VERIFY_RESULT(
          state_->CanAddTabletToTabletServer(tablet_id, ts_uuid, "" /* from_ts */));
      // If we've passed the checks, then we can choose this TS to add the replica to.
      if (can_choose_ts) {
        *out_to_ts = ts_uuid;
        VLOG(3) << "Found tserver " << ts_uuid << " to add a replica of tablet " << tablet_id;
        RETURN_NOT_OK(AddOrMoveReplica(
            tablet_id, "" /* from_ts */, ts_uuid,
            Format(missing_placements.empty()
                       ? "Tablet has fewer replicas than its replication factor, adding a replica "
                         "in placement ($0)"
                       : "Placement ($0) does not have enough replicas of this tablet",
                   ts_desc->GetCloudInfo().ShortDebugString())));
        state_->tablets_missing_replicas_.erase(tablet_id);
        state_->MissingReplicasChanged();
        return true;
      }
    }
  }
  return false;
}

Result<bool> ClusterLoadBalancer::HandleAddIfOverMaxPlacement(
    TabletId* out_tablet_id, TabletServerId* out_from_ts, TabletServerId* out_to_ts) {
  for (const auto& tablet_id : state_->tablets_over_max_placements_) {
    // Skip tablets this run has already added a replica to (CanAddTabletToTabletServer would
    // reject every destination anyway), so the destination scan below is not repeated for them.
    if (state_->tablets_added_.contains(tablet_id)) {
      continue;
    }
    const auto& tablet_meta = state_->per_tablet_meta_[tablet_id];
    VLOG(3) << "Tablet " << tablet_id << " has a placement above its maximum"
            << ", attempting to find a tserver in another placement to move a replica to.";
    // Loop through TSs by load to find a destination outside the offending placement(s). The
    // remove from the offending placement happens on the removal path once this add makes the
    // tablet over-replicated.
    for (const auto& to_entry : state_->sorted_load_) {
      const auto& to_ts = to_entry.ts_uuid;
      const auto& to_placement = state_->GetValidPlacement(to_ts);
      if (!to_placement || tablet_meta.over_max_placements.contains(*to_placement)) {
        continue;
      }
      // No source tserver is passed: the destination is in a different placement, so the
      // same-placement move exemption does not apply and the maximum is enforced strictly.
      if (!VERIFY_RESULT(state_->CanAddTabletToTabletServer(tablet_id, to_ts, "" /* from_ts */))) {
        continue;
      }
      // Pick one of the tablet's replicas in an offending placement as the logged source of the
      // move.
      TabletServerId from_ts;
      CloudInfoPB from_placement;
      if (const auto tablet_opt = GetTabletInfo(tablet_id)) {
        for (const auto& [ts_uuid, _] : *tablet_opt->get()->GetReplicaLocations()) {
          // Only consider replicas the analysis counted as running for this tablet; this excludes
          // replicas of the other replica type (live vs. read-only), whose tservers do have ts
          // meta but were skipped by UpdateTablet.
          const auto ts_meta_it = state_->per_ts_meta_.find(ts_uuid);
          if (ts_meta_it == state_->per_ts_meta_.end() ||
              !ts_meta_it->second.running_tablets.contains(tablet_id)) {
            continue;
          }
          const auto& placement = state_->GetValidPlacement(ts_uuid);
          if (placement && tablet_meta.over_max_placements.contains(*placement)) {
            from_ts = ts_uuid;
            from_placement = *placement;
            break;
          }
        }
      }
      *out_tablet_id = tablet_id;
      *out_from_ts = from_ts;
      *out_to_ts = to_ts;
      VLOG(3) << "Found destination server " << to_ts << " to move tablet replica " << tablet_id
              << " from " << from_ts;
      RETURN_NOT_OK(AddOrMoveReplica(
          tablet_id, from_ts, to_ts,
          Format("Placement $0 exceeds its max_num_replicas", from_placement.ShortDebugString())));
      return true;
    }
  }
  return false;
}

Result<bool> ClusterLoadBalancer::HandleAddIfWrongPlacement(
    TabletId* out_tablet_id, TabletServerId* out_from_ts, TabletServerId* out_to_ts) {
  for (const auto& tablet_id : state_->tablets_wrong_placement_) {
    VLOG(3) << "Tablet " << tablet_id << " has copies in wrong placement"
            << " attempting to find a tserver to move this replica.";
    // Skip this tablet, if it is already over-replicated, as it does not need another replica, it
    // should just have one removed in the removal step.
    if (state_->tablets_over_replicated_.count(tablet_id)) {
      continue;
    }
    if (VERIFY_RESULT(state_->CanSelectWrongPlacementReplicaToMove(
            tablet_id, out_from_ts, out_to_ts))) {
      *out_tablet_id = tablet_id;
      VLOG(3) << "Found destination server " << *out_to_ts << " to move tablet replica "
              << tablet_id << " from " << *out_from_ts;
      RETURN_NOT_OK(AddOrMoveReplica(tablet_id, *out_from_ts, *out_to_ts,
          Format("Add replica to replace replica on blacklisted or wrong-placement tserver $0",
                 *out_from_ts)));
      return true;
    } else {
      LOG_AND_COUNT_WARNING(
          3 /* vlog_level */,
          ClusterBalancerWarningType::kTabletWrongPlacement,
          Format("Could not find a valid tserver to host tablet $0, which has replicas on "
              "blacklisted / wrong-placement tservers. A valid tserver is one that matches the "
              "placement information, is not blacklisted, and does not already host a copy of the "
              "tablet.", tablet_id));
    }
  }
  return false;
}

Status ClusterLoadBalancer::CheckRemoteBootstrapLimits() {
  DCHECK(!state_->allow_only_leader_balancing_);

  if (state_->options_->kAllowLimitStartingTablets) {
    if (global_state_->TotalStartingTablets() >= state_->options_->kMaxTabletRemoteBootstraps) {
      return STATUS_FORMAT(TryAgain, "Cannot add replicas. Currently remote bootstrapping $0 "
          "tablets, when our max allowed is $1",
          global_state_->TotalStartingTablets(), state_->options_->kMaxTabletRemoteBootstraps);
    } else if (state_->total_starting_ >= state_->options_->kMaxTabletRemoteBootstrapsPerTable) {
      return STATUS_FORMAT(TryAgain, "Cannot add replicas. Currently remote bootstrapping $0 "
          "tablets for table $1, when our max allowed is $2 per table",
          state_->total_starting_, state_->table_id_,
          state_->options_->kMaxTabletRemoteBootstrapsPerTable);
    }
  }

  return Status::OK();
}

Status ClusterLoadBalancer::CanAddReplicas() {
  RETURN_NOT_OK(CheckRemoteBootstrapLimits());

  // This bounds space amplification from add-then-remove moves.
  if (state_->options_->kAllowLimitOverReplicatedTablets &&
      get_total_over_replication() >=
          implicit_cast<size_t>(state_->options_->kMaxOverReplicatedTabletsPerTable)) {
    return STATUS_FORMAT(TryAgain,
        "Cannot add replicas. Currently have a total overreplication of $0, when max allowed is $1"
        ", overreplicated tablets: $2",
        get_total_over_replication(), state_->options_->kMaxOverReplicatedTabletsPerTable,
        boost::algorithm::join(state_->tablets_over_replicated_, ", "));
  }

  return Status::OK();
}

Result<bool> ClusterLoadBalancer::HandleAddReplicas(
    TabletId* out_tablet_id, TabletServerId* out_from_ts, TabletServerId* out_to_ts) {
  RETURN_NOT_OK(CanAddReplicas());

  VLOG(3) << "Number of global concurrent remote bootstrap sessions: "
          <<  global_state_->TotalStartingTablets()
          << ", max allowed: " << state_->options_->kMaxTabletRemoteBootstraps
          << ". Number of concurrent remote bootstrap sessions for table " << state_->table_id_
          << ": " << state_->total_starting_
          << ", max allowed: " << state_->options_->kMaxTabletRemoteBootstrapsPerTable;

  // Missing placements / under-replicated tablets are handled in ProcessUnderReplicatedTablets.

  // Handle wrong placements as next priority, as these could be servers we're moving off of, so
  // we can decommission ASAP.
  if (VERIFY_RESULT(HandleAddIfWrongPlacement(out_tablet_id, out_from_ts, out_to_ts))) {
    return true;
  }

  // Then handle placement blocks with more replicas than their configured maximum. This is lower
  // priority than draining blacklisted or wrongly-placed servers, which block node
  // decommissioning, but takes precedence over normal load balancing.
  if (VERIFY_RESULT(
          HandleAddIfOverMaxPlacement(out_tablet_id, out_from_ts, out_to_ts))) {
    return true;
  }

  // Finally, handle normal cluster balancing.
  auto move_made = VERIFY_RESULT(GetLoadToMove(out_tablet_id, out_from_ts, out_to_ts));
  if (!move_made && VLOG_IS_ON(2)) {
      VLOG(2) << "Cannot find any more tablets to move for this table, under current constraints. "
              << "Sorted load: " << GetSortedLoad();
  }
  return move_made;
}

std::string ClusterLoadBalancer::GetSortedLoad() const {
  std::ostringstream out;
  for (const auto& entry : state_->sorted_load_) {
    const TabletServerId& uuid = entry.ts_uuid;
    bool blacklisted = global_state_->blacklisted_servers_.contains(uuid);
    out << Format("$0$1: $2 (global=$3), ",
        uuid,
        blacklisted ? "[blacklisted]" : "",
        state_->GetLoad(uuid),
        global_state_->GetGlobalLoad(uuid));
  }
  return out.str();
}

std::string ClusterLoadBalancer::GetSortedLeaderLoad() const {
  std::ostringstream out;
  for (const auto& leader_set : state_->sorted_leader_load_) {
    for (const auto& entry : leader_set) {
      const auto& ts_uuid = entry.ts_uuid;
      bool blacklisted = global_state_->leader_blacklisted_servers_.contains(ts_uuid);
      out << Format("$0$1: $2 (global=$3), ",
          ts_uuid,
          blacklisted ? "[leader blacklisted]" : "",
          state_->GetLeaderLoad(ts_uuid),
          global_state_->GetGlobalLeaderLoad(ts_uuid));
    }
  }
  return out.str();
}

Result<bool> ClusterLoadBalancer::GetLoadToMove(
    TabletId* moving_tablet_id, TabletServerId* from_ts, TabletServerId* to_ts) {
  if (state_->sorted_load_.empty()) {
    return false;
  }

  // Start with two indices pointing at left and right most ends of the sorted_load_ structure.
  //
  // We will try to find two TSs that have at least one tablet that can be moved amongst them, from
  // the higher load to the lower load TS. To do this, we will go through comparing the TSs
  // corresponding to our left and right indices, exclude tablets from the right, high loaded TS
  // according to our balancing rules, such as load variance, starting tablets and not moving
  // already over-replicated tablets. We then compare the remaining set of tablets with the ones
  // hosted by the lower loaded TS and use ReservoirSample to pick a tablet from the set
  // difference. If there were no tablets to pick, we advance our state.
  //
  // The state is defined as the positions of the start and end indices. We always try to move the
  // right index back, until we cannot any more, due to either reaching the left index (cannot
  // rebalance from one TS to itself), or the difference of load between the two TSs is too low to
  // try to rebalance (if load variance is 1, it does not make sense to move tablets between the
  // TSs). When we cannot lower the right index any further, we reset it back to last_pos and
  // increment the left index.
  //
  // We stop the whole algorithm if the left index reaches last_pos, or if we reset the right index
  // and are already breaking the invariance rule, as that means that any further differences in
  // the interval between left and right cannot have load > kMinLoadVarianceToBalance.
  // The entries stay where they are in memory when the move at the end changes the order.
  std::vector<const TabletServerId*> sorted_ts_uuids;
  sorted_ts_uuids.reserve(state_->sorted_load_.size());
  for (const auto& entry : state_->sorted_load_) {
    sorted_ts_uuids.push_back(&entry.ts_uuid);
  }
  ssize_t last_pos = sorted_ts_uuids.size() - 1;
  // What decides, without a look at each tablet, that GetTabletToMove finds nothing for a pair.
  // Kept per position, and only filled for a tablet server that gets to that point.
  struct MoveInfo {
    const std::optional<CloudInfoPB>* placement = nullptr;
    // As the low load tablet server: it takes no tablet at all.
    std::optional<bool> refuses_all_tablets;
    // As the high load tablet server: it has a tablet that can go to another tablet server.
    std::optional<bool> has_tablet_to_move;
  };
  std::vector<MoveInfo> move_info;
  // Loads are sorted ascending, so there is no tserver to move load from once left reaches
  // last_pos: the scan is exhausted.
  for (ssize_t left = 0; left < last_pos; ++left) {
    // Blacklisted tservers cannot receive load.
    if (global_state_->blacklisted_servers_.contains(*sorted_ts_uuids[left])) {
      continue;
    }
    for (auto right = last_pos; right > left; --right) {
      const TabletServerId& low_load_uuid = *sorted_ts_uuids[left];
      const TabletServerId& high_load_uuid = *sorted_ts_uuids[right];
      size_t load_variance = state_->GetLoad(high_load_uuid) - state_->GetLoad(low_load_uuid);
      bool is_global_balancing_move = false;

      if (load_variance < state_->options_->kMinLoadVarianceToBalance) {
        // If there is load variance, then there is a chance we can benefit from globally balancing.
        if (load_variance > 0 && CanBalanceGlobalLoad()) {
          int global_load_variance = global_state_->GetGlobalLoad(high_load_uuid) -
                                     global_state_->GetGlobalLoad(low_load_uuid);
          if (global_load_variance < MinGlobalLoadVarianceToBalance()) {
            if (right == last_pos) {
              return false;
            } else {
              break;
            }
          }
          VLOG(3) << "Global data load balancing is in effect now";
          // Mark this move as a global balancing move and try to find a tablet to move.
          is_global_balancing_move = true;
        } else {
          // Loads are sorted ascending, so no tserver at or before right has enough extra load to
          // move to left. If right is the most loaded tserver, the same holds for every later left
          // tserver, so we are done. Otherwise, try the next left tserver.
          if (right == last_pos) {
            return false;
          } else {
            break;
          }
        }
      }

      // There may be lots of over-replicated tablets on the high load tserver that are about to be
      // removed. If removing those tablets would drop the load variance below the minimum, skip
      // this pair of tservers to avoid adding extra replicas.
      // For example, consider the case where tserver A has 100 tablets and tserver B is added to
      // the same zone. We want to move 50 tablets, but without this check (and with unlimited adds
      // or laggy removes), we would move 99 tablets to TS B and then remove evenly from both.
      if (!is_global_balancing_move &&
          load_variance < state_->GetPossiblyTransientLoad(high_load_uuid) +
              state_->options_->kMinLoadVarianceToBalance) {
        VLOG(3) << Format(
            "Skipping tserver pair $0 and $1 because the load variance would be too low after "
            "excluding the over-replicated tablets on high load tserver $0.",
            high_load_uuid, low_load_uuid);
        continue;
      }

      // GetTabletToMove gives no tablet for a pair when the low load tablet server takes no
      // tablet, when the two are not in the same placement block, or when no tablet of the high
      // load tablet server can move. Most pairs of a large cluster end here.
      if (move_info.empty()) {
        move_info.resize(sorted_ts_uuids.size());
      }
      auto& low_info = move_info[left];
      if (!low_info.refuses_all_tablets) {
        low_info.refuses_all_tablets = state_->RefusesAllTablets(low_load_uuid);
      }
      if (*low_info.refuses_all_tablets) {
        // The same for each high load tablet server.
        break;
      }
      auto& high_info = move_info[right];
      if (!low_info.placement) {
        low_info.placement = &state_->GetValidPlacement(low_load_uuid);
      }
      if (!high_info.placement) {
        high_info.placement = &state_->GetValidPlacement(high_load_uuid);
      }
      if (!SamePlacementBlock(*low_info.placement, *high_info.placement)) {
        continue;
      }
      if (!high_info.has_tablet_to_move) {
        high_info.has_tablet_to_move = HasTabletToMoveFrom(high_load_uuid);
      }
      if (!*high_info.has_tablet_to_move) {
        continue;
      }

      // If we don't find a tablet_id to move between these two TSs, advance the state.
      auto tablet_to_move = VERIFY_RESULT(GetTabletToMove(high_load_uuid, low_load_uuid));
      if (tablet_to_move) {
        // If we got this far, we have the candidate we want, so fill in the output params and
        // return. The tablet_id is filled in from GetTabletToMove.
        *from_ts = high_load_uuid;
        *to_ts = low_load_uuid;
        *moving_tablet_id = *tablet_to_move;
        VLOG(3) << "Found tablet " << *moving_tablet_id << " to move from "
                << *from_ts << " to ts " << *to_ts;
        auto reason = is_global_balancing_move ?
            Format("Source tserver has more tablets (globally) than destination ($0 > $1)",
                   global_state_->GetGlobalLoad(high_load_uuid),
                   global_state_->GetGlobalLoad(low_load_uuid)) :
            Format("Source tserver has more tablets for this table than destination ($0 > $1)",
                   state_->GetLoad(high_load_uuid), state_->GetLoad(low_load_uuid));
        RETURN_NOT_OK(AddOrMoveReplica(*moving_tablet_id, high_load_uuid, low_load_uuid, reason));
        // Update global state if necessary.
        if (!is_global_balancing_move) {
          can_perform_global_operations_ = false;
        }
        return true;
      }
    }
  }

  return false;
}

bool ClusterLoadBalancer::HasTabletToMoveFrom(const TabletServerId& from_ts) {
  const auto& from_ts_meta = state_->TsMeta(from_ts);
  const auto can_move = [this, &from_ts_meta](const TabletId& tablet_id) {
    return !state_->tablets_over_replicated_.count(tablet_id) &&
           !ContainsKey(from_ts_meta.disabled_by_ts_tablets, tablet_id) &&
           !state_->per_tablet_meta_[tablet_id].is_split_parent &&
           !state_->tablets_added_.count(tablet_id);
  };
  // Each tablet that GetTServerTabletsByDrive can give, with or without drive awareness.
  if (std::ranges::any_of(from_ts_meta.running_tablets, can_move)) {
    return true;
  }
  for (const auto& [path, tablets] : from_ts_meta.path_to_tablets) {
    if (std::ranges::any_of(tablets, can_move)) {
      return true;
    }
  }
  return false;
}

Result<std::optional<TabletId>> ClusterLoadBalancer::GetTabletToMove(
    const TabletServerId& from_ts, const TabletServerId& to_ts) {
  const auto& from_ts_meta = state_->TsMeta(from_ts);
  // If drive aware, all_tablets is sorted by decreasing drive load.
  auto all_tablets_by_drive = GetTServerTabletsByDrive(global_state_->drive_aware_, from_ts_meta);
  decltype(all_tablets_by_drive) all_filtered_tablets_by_drive;
  for (const auto& [drive, tablets] : all_tablets_by_drive) {
    all_filtered_tablets_by_drive.emplace_back(drive, decltype(tablets)());
    auto& filtered_drive_tablets = all_filtered_tablets_by_drive.back().second;
    for (const TabletId& tablet_id : tablets) {
      // We don't want to add a new replica to an already over-replicated tablet.
      //
      // TODO(bogdan): should make sure we pick tablets that this TS is not a leader of, so we
      // can ensure HandleRemoveReplicas removes them from this TS.
      if (state_->tablets_over_replicated_.count(tablet_id)) {
        continue;
      }
      // Don't move a replica right after split
      if (ContainsKey(from_ts_meta.disabled_by_ts_tablets, tablet_id)) {
        continue;
      }
      // Don't move a split parent that is about to be deleted. It is not counted as load, so the
      // move would not change the variance either.
      if (state_->per_tablet_meta_[tablet_id].is_split_parent) {
        continue;
      }

      if (VERIFY_RESULT(state_->CanAddTabletToTabletServer(tablet_id, to_ts, from_ts))) {
        filtered_drive_tablets.insert(tablet_id);
      }
    }
  }

  TEST_SYNC_POINT("ClusterLoadBalancer::GetTabletToMove:TabletsFiltered");

  // Below, we choose a tablet to move. We first filter out any tablets which cannot be moved
  // because of placement limitations. Then, we prioritize moving a tablet whose leader is in the
  // same zone/region it is moving to (for faster remote bootstrapping).
  for (const auto& [drive, tablets] : all_filtered_tablets_by_drive) {
    VLOG(3) << Format("All tablets being considered for movement from ts $0 to ts $1 for drive $2 "
                      " are: $3", from_ts, to_ts, drive, tablets);

    std::optional<TableId> result;
    auto chosen_tablet_ci_similarity = CatalogManagerUtil::NO_MATCH;
    for (const TabletId& tablet_id : tablets) {
      // TODO(#15853): this should be augmented as well to allow dropping by one replica, if still
      // leaving us with more than the minimum.
      //
      // If we have placement information, we want to only pick the tablet if it's moving to the
      // same placement, so we guarantee we're keeping the same type of distribution.
      // Since we allow prefixes as well, we can still respect the placement of this tablet
      // even if their placement ids aren't the same. An e.g.
      // placement info of tablet: C.R1.*
      // placement info of from_ts: C.R1.Z1
      // placement info of to_ts: C.R2.Z2
      // Note that we've assumed that for every TS there is a unique placement block to which it
      // can be mapped (see the validation rules in yb_admin-client). If there is no unique
      // placement block then it is simply the C.R.Z of the TS itself.
      const auto& from_ts_block = state_->GetValidPlacement(from_ts);
      const auto& to_ts_block = state_->GetValidPlacement(to_ts);
      // Replaces an unreachable branch: CanAddTabletToTabletServer accepted to_ts above, so
      // to_ts has a placement block.
      CHECK(to_ts_block.has_value());
      if (!SamePlacementBlock(from_ts_block, to_ts_block)) {
        continue;
      }

      TabletServerId leader_ts = state_->per_tablet_meta_[tablet_id].leader_uuid;
      auto ci_similarity = CatalogManagerUtil::CloudInfoSimilarity::NO_MATCH;
      if (!leader_ts.empty() && !FLAGS_load_balancer_ignore_cloud_info_similarity) {
        const auto leader_ci = state_->TsDesc(leader_ts)->GetCloudInfo();
        const auto to_ts_ci = state_->TsDesc(to_ts)->GetCloudInfo();
        ci_similarity = CatalogManagerUtil::ComputeCloudInfoSimilarity(leader_ci, to_ts_ci);
      }

      if (result && ci_similarity <= chosen_tablet_ci_similarity) {
        continue;
      }
      // This is the best tablet to move, so far.
      result = tablet_id;
      chosen_tablet_ci_similarity = ci_similarity;
    }

    // If there is any tablet we can move from this drive, choose it and return.
    if (result) {
      VLOG(3) << "Found tablet " << *result << " for moving from ts " << from_ts
            << " to ts "  << to_ts;
      return result;
    }
  }

  VLOG(3) << Format("Did not find any tablets to move from $0 to $1", from_ts, to_ts);
  return std::nullopt;
}

Result<std::optional<ClusterLoadBalancer::LeaderMoveDetails>>
    ClusterLoadBalancer::GetLeaderToMoveWithinAffinitizedPriorities() {
  for (const auto& leader_set : state_->sorted_leader_load_) {
    auto leader_move = VERIFY_RESULT(GetLeaderToMove(leader_set));
    if (leader_move) {
      return leader_move;
    }
  }
  return std::nullopt;
}

Result<std::optional<ClusterLoadBalancer::LeaderMoveDetails>>
    ClusterLoadBalancer::GetLeaderToMove(const SortedLeaderLoad& leader_set) {
  if (leader_set.empty()) {
    return std::nullopt;
  }
  std::vector<const TabletServerId*> sorted_leader_load;
  sorted_leader_load.reserve(leader_set.size());
  for (const auto& entry : leader_set) {
    sorted_leader_load.push_back(&entry.ts_uuid);
  }

  // Adjust the configured threshold if it is too low for the given configuration.
  size_t adjusted_leader_threshold = implicit_cast<size_t>(
      state_->AdjustLeaderBalanceThreshold(static_cast<int>(sorted_leader_load.size())));

  // Find out if there are leaders to be moved.
  for (auto right = sorted_leader_load.size(); right > 0;) {
    --right;
    const TabletServerId& high_load_uuid = *sorted_leader_load[right];
    auto high_leader_blacklisted =
        (global_state_->leader_blacklisted_servers_.find(high_load_uuid) !=
         global_state_->leader_blacklisted_servers_.end());
    auto high_load = state_->GetLeaderLoad(high_load_uuid);
    if (high_leader_blacklisted) {
      if (high_load > 0) {
        // Leader blacklisted tserver with a leader replica.
        break;
      } else {
        // Leader blacklisted tserver without leader replica.
        VLOG(3) << "Tablet server " << high_load_uuid << " is blacklisted but has 0"
                << " leader load for this table, continue to the next ts";
        continue;
      }
    } else {
      if (adjusted_leader_threshold > 0 && high_load <= adjusted_leader_threshold) {
        // Non-leader blacklisted tserver with not too many leader replicas.
        // TODO(Sanket): Even though per table load is below the configured threshold,
        // we might want to do global leader balancing above a certain threshold that is lower
        // than the per table threshold. Can add another gflag/knob here later.
        VLOG(3) << "Tablet server " << high_load_uuid << " is not blacklisted "
                << " and has load below threshold, not found any leader to move";
        return std::nullopt;
      } else {
        // Non-leader blacklisted tserver with too many leader replicas.
        break;
      }
    }
  }

  // The algorithm to balance the leaders is very similar to the one for tablets:
  //
  // Start with two indices pointing at left and right most ends of the sorted_leader_load_
  // structure. Note that leader blacklisted tserver is considered as having infinite leader load.
  //
  // We will try to find two TSs that have at least one leader that can be moved amongst them, from
  // the higher load to the lower load TS. To do this, we will go through comparing the TSs
  // corresponding to our left and right indices. We go through leaders on the higher loaded TS
  // and find a running replica on the lower loaded TS to move the leader. If no leader can be
  // be picked, we advance our state.
  //
  // The state is defined as the positions of the start and end indices. We always try to move the
  // right index back, until we cannot any more, due to either reaching the left index (cannot
  // rebalance from one TS to itself), or the difference of load between the two TSs is too low to
  // try to rebalance (if load variance is 1, it does not make sense to move leaders between the
  // TSs). When we cannot lower the right index any further, we reset it back to last_pos and
  // increment the left index.
  //
  // We stop the whole algorithm if the left index reaches last_pos, or if we reset the right index
  // and are already breaking the invariance rule, as that means that any further differences in
  // the interval between left and right cannot have load > kMinLeaderLoadVarianceToBalance.
  VLOG(3) << "Determining a leader to move off from affinitized zone to another affinitized zone";
  ssize_t last_pos = sorted_leader_load.size() - 1;
  for (ssize_t left = 0; left <= last_pos; ++left) {
    const TabletServerId& low_load_uuid = *sorted_leader_load[left];
    auto low_leader_blacklisted = (global_state_->leader_blacklisted_servers_.find(low_load_uuid)
        != global_state_->leader_blacklisted_servers_.end());
    if (low_leader_blacklisted) {
      // Left marker has gone beyond non-leader blacklisted tservers.
      return std::nullopt;
    }

    for (auto right = last_pos; right >= 0; --right) {
      const TabletServerId& high_load_uuid = *sorted_leader_load[right];
      auto high_leader_blacklisted =
          global_state_->leader_blacklisted_servers_.contains(high_load_uuid);
      ssize_t high_load = state_->GetLeaderLoad(high_load_uuid);
      ssize_t low_load = state_->GetLeaderLoad(low_load_uuid);
      ssize_t load_variance = high_load - low_load;

      bool is_global_balancing_move = false;

      // Check for state change or end conditions.
      if (high_leader_blacklisted && high_load == 0) {
        continue;  // No leaders to move from this blacklisted TS.
      }
      std::string reason;
      if (load_variance >= state_->options_->kMinLoadVarianceToBalance /* 2 */) {
        reason = Format("Source tserver has more leaders for this table than destination ($0 > $1)",
                        high_load, low_load);
      } else if (high_leader_blacklisted) {
        reason = Format("Leader is on leader blacklisted tserver", high_load_uuid);
      }
      if (left == right || reason.empty()) {
        // Global leader balancing only if per table variance is > 0.
        if (load_variance == 0 && right == last_pos) {
          // We can return as we don't have any other moves to make.
          return std::nullopt;
        }
        // Check if we can benefit from global leader balancing.
        // If we have > 0 load_variance and there are no per table moves left.
        if (load_variance > 0 && CanBalanceGlobalLoad()) {
          auto global_high_load = state_->global_state_->GetGlobalLeaderLoad(high_load_uuid);
          auto global_low_load = state_->global_state_->GetGlobalLeaderLoad(low_load_uuid);
          int global_load_variance = global_high_load - global_low_load;
          // Already globally balanced. Since we are sorted by (leaders, global leader load), we can
          // break here as there are no other leaders for us to move to this left tserver.
          // However, as opposed to global load balancing, we cannot return early here, and instead
          // must just break. This is because for global load balancing we can always find a tablet
          // to move from the high load TS to the low load TS (assuming proper placements). But for
          // leader balancing, we have the additional constraint that both tservers must have a peer
          // for this tablet. Thus we must continue to the next left tserver.
          // Unlike GetLoadToMove(), the minimum is not widened by the tablets of skipped tables: a
          // leader move is cheap to reverse if the complete counts later disagree.
          if (global_load_variance < state_->options_->kMinLoadVarianceToBalance /* 2 */) {
            break;
          }
          reason = Format("Source tserver has more global leaders than destination ($0 > $1)",
                          global_high_load, global_low_load);
          VLOG(3) << "This is a global leader balancing pass";
          is_global_balancing_move = true;
        } else {
          break;
        }
      }

      // Find the leaders on the higher loaded TS that have running peers on the lower loaded TS.
      // If there are, we have a candidate we want, so fill in the output params and return.
      const std::set<TabletId>& leaders = state_->TsMeta(high_load_uuid).leaders;
      for (const auto& [tablet_id, path] : GetLeadersOnTSToMove(
               global_state_->drive_aware_, leaders, state_->TsMeta(low_load_uuid))) {

        auto move_details = LeaderMoveDetails {
          .tablet_id = tablet_id,
          .from_ts = high_load_uuid,
          .to_ts = low_load_uuid,
          .to_ts_path = path,
          .reason = std::move(reason),
        };

        VLOG(3) << "For leader balancing found tablet " << tablet_id << " to move from "
                << move_details.from_ts << " to " << move_details.to_ts;
        const auto& per_tablet_meta = state_->per_tablet_meta_;
        const auto tablet_meta_iter = per_tablet_meta.find(tablet_id);
        // Replaces an unreachable branch: each tablet in a leaders set is in per_tablet_meta_.
        CHECK(tablet_meta_iter != per_tablet_meta.end()) << "Tablet " << tablet_id;
        const auto& tablet_meta = tablet_meta_iter->second;
        const auto& stepdown_failures = tablet_meta.leader_stepdown_failures;
        const auto stepdown_failure_iter = stepdown_failures.find(low_load_uuid);
        if (stepdown_failure_iter != stepdown_failures.end()) {
          const auto time_since_failure =
              global_state_->current_time_ - stepdown_failure_iter->second;
          if (time_since_failure.ToMilliseconds() < FLAGS_min_leader_stepdown_retry_interval_ms) {
            LOG(INFO) << "Cannot move tablet " << tablet_id << " leader from TS "
                      << move_details.from_ts << " to TS " << move_details.to_ts << " yet: "
                      << "previous attempt with the same intended leader failed only "
                      << ToString(time_since_failure)
                      << " ago (less " << "than " << FLAGS_min_leader_stepdown_retry_interval_ms
                      << "ms).";
          }
          continue;
        }

        if (!is_global_balancing_move) {
          can_perform_global_operations_ = false;
        }
        return move_details;
      }
    }
  }

  // Should never get here.
  FATAL_ERROR("Cluster balancing algorithm reached invalid state!");
}

Result<bool> ClusterLoadBalancer::HandleRemoveReplicas(
    TabletId* out_tablet_id, TabletServerId* out_from_ts) {
  DCHECK(!state_->allow_only_leader_balancing_);

  // Give high priority to removing tablets that are not respecting the placement policy.
  if (VERIFY_RESULT(HandleRemoveIfWrongPlacement(out_tablet_id, out_from_ts))) {
    return true;
  }

  for (const auto& tablet_id : state_->tablets_over_replicated_) {
    VLOG(3) << "Tablet " << tablet_id << " is over-replicated, proceeding"
            << " to remove replicas";
    // Skip if there is a pending ADD_SERVER or if we can't find the tablet.
    if (ResultToValue(IsConfigMemberInTransitionMode(tablet_id), true) ||
        state_->per_tablet_meta_[tablet_id].starting > 0) {
      VLOG(3) << "Tablet " << tablet_id << " has a pending ADD_SERVER so skipping remove for now";
      continue;
    }

    const auto& tablet_meta = state_->per_tablet_meta_[tablet_id];
    const auto& tablet_servers = tablet_meta.over_replicated_tablet_servers;
    auto comparator = PerTableLoadState::LoadComparator(state_, tablet_id);
    std::vector<TabletServerId> sorted_ts;
    // Don't include any tservers where this tablet is still starting.
    std::copy_if(
        tablet_servers.begin(), tablet_servers.end(), std::back_inserter(sorted_ts),
        [&](const TabletServerId& ts_uuid) {
          return !state_->TsMeta(ts_uuid).starting_tablets.count(tablet_id);
        });
    if (sorted_ts.empty()) {
      return STATUS_FORMAT(IllegalState, "No tservers to remove from over-replicated "
                           "tablet $0", tablet_id);
    }
    // Sort in reverse to first try to remove a replica from the highest loaded TS.
    sort(sorted_ts.rbegin(), sorted_ts.rend(), comparator);
    std::string remove_candidate = sorted_ts[0];
    *out_tablet_id = tablet_id;
    *out_from_ts = remove_candidate;
    // Do force leader stepdown, as we are either not the leader or we are allowed to step down.
    RETURN_NOT_OK(RemoveReplica(
        *out_tablet_id, remove_candidate,
        "Tablet is over-replicated (this is expected if the tablet is being moved)"));
    return true;
  }
  return false;
}

Result<bool> ClusterLoadBalancer::HandleRemoveIfWrongPlacement(
    TabletId* out_tablet_id, TabletServerId* out_from_ts) {
  for (const auto& tablet_id : state_->tablets_wrong_placement_) {
    VLOG(3) << "Tablet " << tablet_id << " has a wrong placement"
            << ", finding a suitable replica to remove";
    // Skip this tablet if it is not over-replicated.
    if (!state_->tablets_over_replicated_.count(tablet_id)) {
      continue;
    }
    // Skip if there is a pending ADD_SERVER or if we can't find the tablet.
    if (ResultToValue(IsConfigMemberInTransitionMode(tablet_id), true)) {
      VLOG(3) << "Tablet " << tablet_id << " has a pending ADD_SERVER"
              << " so skipping remove for now";
      continue;
    }
    const auto& tablet_meta = state_->per_tablet_meta_[tablet_id];
    TabletServerId target_uuid;
    // Prioritize blacklisted servers, if any.
    if (!tablet_meta.blacklisted_tablet_servers.empty()) {
      target_uuid = *tablet_meta.blacklisted_tablet_servers.begin();
      VLOG(3) << "TS " << target_uuid << " is blacklisted, removing it now";
    }
    // If no blacklisted server could be chosen, try the wrong placement ones.
    if (target_uuid.empty()) {
      // Replaces an unreachable branch: a tablet in tablets_wrong_placement_ has a replica on a
      // blacklisted tserver or on a tserver in a wrong placement.
      CHECK(!tablet_meta.wrong_placement_tablet_servers.empty()) << "Tablet " << tablet_id;
      target_uuid = *tablet_meta.wrong_placement_tablet_servers.begin();
      VLOG(3) << "TS " << target_uuid << " is in wrong placement, removing it now";
    }
    *out_tablet_id = tablet_id;
    *out_from_ts = std::move(target_uuid);
    VLOG(3) << "Wrongly placed replica " << *out_from_ts << " needs to be removed";
    // Force leader stepdown if we have wrong placements or blacklisted servers.
    RETURN_NOT_OK(RemoveReplica(tablet_id, *out_from_ts,
        "Tserver is blacklisted or incompatible placement info for tablet"));
    return true;
  }
  return false;
}

Result<std::optional<ClusterLoadBalancer::LeaderMoveDetails>>
    ClusterLoadBalancer::GetLeaderToMoveAcrossAffinitizedPriorities() {
  // Similar to normal leader balancing, we double iterate from lowest priority most loaded and
  // higher priority least loaded nodes. For each pair, we check whether there is any tablet
  // intersection and if so, there is a match and we return true.
  //
  // If the current leader load is 0, we know that there is no match in this priority and move to
  // higher priorities.
  for (auto lower_priority = state_->sorted_leader_load_.size(); lower_priority > 1;) {
    lower_priority--;
    auto& leader_set = state_->sorted_leader_load_[lower_priority];
    for (auto from_it = leader_set.rbegin(); from_it != leader_set.rend(); ++from_it) {
      const TabletServerId& from_uuid = from_it->ts_uuid;
      if (state_->GetLeaderLoad(from_uuid) == 0) {
        bool is_blacklisted = global_state_->leader_blacklisted_servers_.find(from_uuid) !=
                              global_state_->leader_blacklisted_servers_.end();
        if (is_blacklisted) {
          // Blacklisted nodes are sorted to the end even if their load is 0.
          // There could still be non-blacklisted nodes with higher loads. So keep looking.
          continue;
        } else {
          // All subsequent non-blacklisted nodes in this priority have no leaders, no match found.
          break;
        }
      }

      const std::set<TabletId>& leaders = state_->TsMeta(from_uuid).leaders;
      for (size_t higher_priority = 0; higher_priority < lower_priority; higher_priority++) {
        // higher_priority is always guaranteed not to contain blacklisted servers.
        for (const auto& to_entry : state_->sorted_leader_load_[higher_priority]) {
          const auto& to_uuid = to_entry.ts_uuid;
          auto peers = GetLeadersOnTSToMove(
              global_state_->drive_aware_, leaders, state_->TsMeta(to_uuid));

          if (!peers.empty()) {
            auto peer = peers.begin();
            LeaderMoveDetails move_details;
            move_details.tablet_id = peer->first;
            move_details.to_ts_path = peer->second;
            move_details.from_ts = from_uuid;
            move_details.to_ts = to_uuid;

            VLOG(3) << Format("Can move leader of tablet from TS $1 (priority $2) to TS $3 "
                "(priority $4)", move_details.tablet_id, from_uuid, lower_priority, to_uuid,
                higher_priority);
            move_details.reason = Format("Source tserver has lower leader priority ($0) than "
                "destination ($1)", lower_priority, higher_priority);
            return move_details;
          }
        }
      }
    }
  }

  return std::nullopt;
}

Result<bool> ClusterLoadBalancer::HandleLeaderMoves(
    TabletId* out_tablet_id, TabletServerId* out_from_ts, TabletServerId* out_to_ts) {
  // A transaction status table without FLAGS_transaction_tables_use_preferred_zones has no
  // affinitized zones, so it has one priority and gets only the normal leader balancing.
  auto move_details = VERIFY_RESULT(GetLeaderToMoveAcrossAffinitizedPriorities());
  if (!move_details) {
    move_details = VERIFY_RESULT(GetLeaderToMoveWithinAffinitizedPriorities());
  }
  if (!move_details) {
    return false;
  }
  *out_tablet_id = move_details->tablet_id;
  *out_from_ts = move_details->from_ts;
  *out_to_ts = move_details->to_ts;
  RETURN_NOT_OK(MoveLeader(*move_details));
  return true;
}

Status ClusterLoadBalancer::AddOrMoveReplica(
    const TabletId& tablet_id, const std::string& from_ts, const TabletServerId& to_ts,
    const std::string& reason) {
  // from_ts is only used for logging, because the remove replica happens in a later cluster
  // balancer iteration (once the tablet is already over-replicated).
  if (from_ts.empty()) {
    LOG(INFO) << Format("Adding replica of tablet $0 to $1. Reason: $2", tablet_id, to_ts, reason);
  } else {
    LOG(INFO) << Format("Moving tablet $0 from $1 to $2. Reason: $3", tablet_id, from_ts, to_ts,
                     reason);
  }
  auto tablet_opt = GetTabletInfo(tablet_id);
  if (!tablet_opt.has_value()) {
    return STATUS_FORMAT(
        NotFound, "Couldn't find tablet $0 to add or move from ts $1 to ts $2",
        tablet_id, from_ts, to_ts);
  }
  RETURN_NOT_OK(SendAddReplica(tablet_opt->get(), to_ts, reason));
  return state_->AddReplica(tablet_id, to_ts);
}

Status ClusterLoadBalancer::RemoveReplica(
    const TabletId& tablet_id, const TabletServerId& ts_uuid, const std::string& reason) {
  LOG(INFO) << Format(
      "Removing replica of tablet $0 from $1. Reason: $2", tablet_id, ts_uuid, reason);
  auto tablet_opt = GetTabletInfo(tablet_id);
  // Replaces an unreachable branch: the callers skip a tablet that is not in the tablet map.
  CHECK(tablet_opt.has_value()) << "Tablet " << tablet_id;
  // If the replica is also the leader, first step it down and then remove.
  if (state_->per_tablet_meta_[tablet_id].leader_uuid == ts_uuid) {
    // Select a preferred leader based on leader affinity before stepping down.
    TabletServerId preferred_leader = "";
    if (FLAGS_cluster_balancer_stepdown_to_preferred_leader_on_remove) {
      preferred_leader = SelectBestLeaderAfterStepdown(tablet_id, ts_uuid);
    }
    RETURN_NOT_OK(MoveLeader({
        .tablet_id = tablet_id,
        .from_ts = ts_uuid,
        .to_ts = preferred_leader,
        .to_ts_path = "",
        .reason = reason,
        .also_remove_replica = true,
    }));
  } else {
    RETURN_NOT_OK(SendRemoveReplica(tablet_opt->get(), ts_uuid, reason));
  }
  return state_->RemoveReplica(tablet_id, ts_uuid);
}

TabletServerId ClusterLoadBalancer::SelectBestLeaderAfterStepdown(
    const TabletId& tablet_id, const TabletServerId& ts_to_exclude) {
  // Helper function to compute the score of a tserver (lower is better).
  auto get_ts_leader_affinity = [&](const TabletServerId& ts_uuid) -> size_t {
    // Leader blacklisted / unknown servers are prioritized last.
    const auto& ts_meta = state_->per_ts_meta_.find(ts_uuid);
    if (ts_meta == state_->per_ts_meta_.end() ||
        global_state_->leader_blacklisted_servers_.contains(ts_uuid)) {
      return state_->affinitized_zones_.size() + 1;
    }

    // Check which affinitized zone this tserver belongs to (if any).
    // Use MatchesCloudInfo to support wildcard matching (e.g., cloud.region.*).
    const auto& ts_desc = ts_meta->second.descriptor;
    for (size_t priority = 0; priority < state_->affinitized_zones_.size(); ++priority) {
      for (const auto& zone_cloud_info : state_->affinitized_zones_[priority]) {
        if (ts_desc->MatchesCloudInfo(zone_cloud_info)) {
          return priority;
        }
      }
    }
    return state_->affinitized_zones_.size();
  };

  // Find all running replicas of this tablet (excluding the one we're removing).
  // Never nominate a blacklisted tserver: it has no leaders, so it always wins the leader load tie
  // break, yet its replica may lag, and a nominated peer that is not caught up fails the stepdown
  // outright instead of falling back to another peer.
  std::vector<std::pair<TabletServerId, size_t>> ts_and_priority;
  for (const auto& [ts_uuid, ts_meta] : state_->per_ts_meta_) {
    if (ts_uuid == ts_to_exclude || global_state_->blacklisted_servers_.contains(ts_uuid)) {
      continue;
    }
    if (ts_meta.running_tablets.count(tablet_id) > 0) {
      auto score = get_ts_leader_affinity(ts_uuid);
      ts_and_priority.emplace_back(ts_uuid, score);
    }
  }

  if (ts_and_priority.empty()) {
    return "";
  }

  // Sort by priority (lower is better), with ties broken by leader load.
  std::sort(ts_and_priority.begin(), ts_and_priority.end(),
            [this](const auto& lhs, const auto& rhs) {
              if (lhs.second != rhs.second) {
                return lhs.second < rhs.second;
              }
              return state_->GetLeaderLoad(lhs.first) < state_->GetLeaderLoad(rhs.first);
            });

  // Return the tserver with the best (lowest) score.
  const auto& best_replica = ts_and_priority[0];
  VLOG(1) << Format("Selected preferred leader $0 (score $1) for tablet $2 during removal of $3",
                    best_replica.first, best_replica.second, tablet_id, ts_to_exclude);
  return best_replica.first;
}

Status ClusterLoadBalancer::MoveLeader(const LeaderMoveDetails& move_details) {
  LOG(INFO) << Format("Moving leader of tablet $0 from $1 to $2. Reason: $3",
                   move_details.tablet_id, move_details.from_ts, move_details.to_ts,
                   move_details.reason);
  auto tablet_opt = GetTabletInfo(move_details.tablet_id);
  if (!tablet_opt.has_value()) {
    return STATUS_FORMAT(
        NotFound, "Couldn't find tablet $0 to move leader from ts $1 to ts $2",
        move_details.tablet_id, move_details.from_ts, move_details.to_ts);
  }
  RETURN_NOT_OK(SendMoveLeader(
      tablet_opt->get(), move_details.from_ts, move_details.also_remove_replica,
      move_details.reason, move_details.to_ts));
  return state_->MoveLeader(
      move_details.tablet_id, move_details.from_ts, move_details.to_ts, move_details.to_ts_path);
}

void ClusterLoadBalancer::GetAllAffinitizedZones(
    const ReplicationInfoPB& replication_info,
    std::vector<AffinitizedZonesSet>* affinitized_zones) const {
  CatalogManagerUtil::GetAllAffinitizedZones(replication_info, affinitized_zones);
}

void ClusterLoadBalancer::PrepareGlobalStateForPass(bool initialize_ts_descs) {
  global_state_->ResetForPass();
}

// CatalogManager indirection methods that are set as virtual to be bypassed in testing.
std::optional<std::reference_wrapper<const TabletInfoPtr>> ClusterLoadBalancer::GetTabletInfo(
    const TabletId& id) const {
  auto it = per_run_state_->tablet_map_.find(id);
  if (it == per_run_state_->tablet_map_.end()) {
    return std::nullopt;
  }
  return std::cref(it->second);
}

bool ClusterLoadBalancer::SkipLoadBalancing(const TableInfo& table) const {
  // Skip load-balancing of some tables:
  // * system tables: they are virtual tables not hosted by tservers.
  // * colocated user tables: they occupy the same tablet as their colocated parent table, so load
  //   balancing just the colocated parent table is sufficient.
  // * deleted/deleting tables: as they are no longer in effect. For tables that are being deleted
  // currently as well, load distribution wouldn't matter as eventually they would get deleted.
  auto l = table.LockForRead();
  if (table.is_system()) {
    VLOG(3) << "Skipping system table " << table.id() << " for cluster balancing";
    return true;
  }
  // Replaces an unreachable branch: the table list of a run holds only primary tables.
  CHECK(!table.IsSecondaryTable()) << "Table " << table.id();
  if (l->started_deleting()) {
    VLOG(2) << "Skipping deleting / deleted table " << table.id() << " for cluster balancing";
    return true;
  }
  return false;
}

Status ClusterLoadBalancer::CountPendingTasks(const TableInfoPtr& table,
                                              int* pending_add_replica_tasks,
                                              int* pending_remove_replica_tasks,
                                              int* pending_stepdown_leader_tasks) {
  auto& table_uuid = table->id();
  GetPendingTasks(table,
                  &state_->pending_add_replica_tasks_[table_uuid],
                  &state_->pending_remove_replica_tasks_[table_uuid],
                  &state_->pending_stepdown_leader_tasks_[table_uuid],
                  &state_->pending_tier_migration_tasks_);

  *pending_add_replica_tasks += state_->pending_add_replica_tasks_[table_uuid].size();
  *pending_remove_replica_tasks += state_->pending_remove_replica_tasks_[table_uuid].size();
  *pending_stepdown_leader_tasks += state_->pending_stepdown_leader_tasks_[table_uuid].size();
  // The queue's processing thread already counted these replicas.
  Status add_status;
  state_->SetNotInitialized();
  for (const auto& [tablet_id, ts_uuid] : state_->pending_add_replica_tasks_[table_uuid]) {
    add_status = state_->AddStartingTablet(tablet_id, ts_uuid);
    if (!add_status.ok()) {
      break;
    }
  }
  state_->SetInitialized();
  RETURN_NOT_OK(add_status);
  // The queue's processing thread keeps the tier migrations in flight.
  if (global_state_->keeps_table_sets_) {
    return Status::OK();
  }
  // A pending AlterTabletTier is a migration in flight that no replica reports yet, and so is one
  // whose task already completed but whose replica has not reported since.
  for (const auto& [tablet_id, ts_uuids] : state_->pending_tier_migration_tasks_) {
    for (const auto& ts_uuid : ts_uuids) {
      global_state_->AddTierMigrationInFlight(tablet_id, ts_uuid);
    }
  }
  for (const auto& [key, awaiting] : tier_migrations_awaiting_report_) {
    if (awaiting.table_id != table_uuid) {
      continue;
    }
    const auto slash = key.find('/');
    global_state_->AddTierMigrationInFlight(key.substr(0, slash), key.substr(slash + 1));
  }
  return Status::OK();
}

void ClusterLoadBalancer::GetPendingTasks(const TableInfoPtr& table,
                                          TabletToTabletServerMap* add_replica_tasks,
                                          TabletToTabletServerMap* remove_replica_tasks,
                                          TabletToTabletServerMap* stepdown_leader_tasks,
                                          TabletToTabletServersMap* tier_migration_tasks) {
  auto tasks_it = global_state_->pending_tasks_.find(table->id());
  if (tasks_it == global_state_->pending_tasks_.end()) {
    return;
  }
  for (const auto& pending_task : tasks_it->second) {
    TrackTask(pending_task.task);
  }
}

Status ClusterLoadBalancer::SendAddReplica(
    const TabletInfoPtr& tablet, const TabletServerId& ts_uuid, const std::string& reason) {
  auto l = tablet->LockForRead();
  SCHECK_EQ(
      state_->pending_add_replica_tasks_[tablet->table()->id()].count(tablet->tablet_id()), 0U,
      IllegalState, "Sending duplicate add replica task.");
  auto task = VERIFY_RESULT(catalog_manager_->ScheduleAddServerTask(
      tablet, GetDefaultMemberType(), l->pb.committed_consensus_state(), ts_uuid, epoch_, reason));
  TrackTask(task);
  AddPendingTask(
      ClusterBalancerTaskType::kAddReplica, tablet->table()->id(), tablet->id(), ts_uuid, task);
  return Status::OK();
}

Status ClusterLoadBalancer::SendAlterTabletTier(
    const TabletInfoPtr& tablet, const TabletServerId& ts_uuid, const std::string& target_tier,
    const std::string& reason) {
  auto task = VERIFY_RESULT(catalog_manager_->ScheduleAlterTabletTierTask(
      tablet, ts_uuid, target_tier, epoch_, reason));
  TrackTask(task);
  AddPendingTask(
      ClusterBalancerTaskType::kAlterTabletTier, tablet->table()->id(), tablet->id(), ts_uuid,
      task);
  return Status::OK();
}

void ClusterLoadBalancer::TEST_ExpireTierMigrationsAwaitingReport() {
  for (auto& [_, awaiting] : tier_migrations_awaiting_report_) {
    awaiting.sent_at = MonoTime::kMin;
  }
}

Result<bool> ClusterLoadBalancer::TEST_IsTServerDead(const TabletServerId& ts_uuid) const {
  auto ts_desc = VERIFY_RESULT(catalog_manager_->master_->ts_manager()->LookupTSByUUID(ts_uuid));
  return !ts_desc->IsLiveAndHasReported();
}

Result<bool> ClusterLoadBalancer::TEST_IsTServerQuiet(const TabletServerId& ts_uuid) const {
  std::lock_guard shared_state_lock(shared_state_mutex_);
  return global_state_->quiet_tservers_.contains(ts_uuid);
}

Result<bool> ClusterLoadBalancer::HandleTierMigrations(
    TabletId* out_tablet_id, TabletServerId* out_ts_uuid) {
  const auto& desired_tier = state_->placement_.storage_tier();
  if (desired_tier.empty()) {
    return false;
  }
  const auto& options = *state_->options_;
  // With the placement's cap full nothing is sent, but the replicas are still visited when there
  // are awaiting-report entries to keep alive: PruneTierMigrationsAwaitingReport drops the ones
  // no run visits.
  const bool cap_full =
      global_state_->TotalTierMigrationsInFlight() >= options.kMaxConcurrentTierMigrations;
  if (cap_full && tier_migrations_awaiting_report_.empty()) {
    return false;
  }
  const auto now = MonoTime::Now();
  const auto awaiting_report_expiry =
      MonoDelta::FromMilliseconds(FLAGS_unresponsive_ts_rpc_timeout_ms);
  const auto& pending_removals = state_->pending_remove_replica_tasks_[state_->table_id_];
  for (const auto& [tablet_id, tablet_meta] : state_->per_tablet_meta_) {
    // A split parent is about to be deleted: rewriting its SSTs would be wasted work that holds
    // cap slots, so it is skipped like the move path skips it. Its children inherit the target
    // at creation. Any awaiting-report entry of its replicas is pruned at the end of the run.
    if (tablet_meta.is_split_parent) {
      continue;
    }
    auto tablet_opt = GetTabletInfo(tablet_id);
    if (!tablet_opt) {
      continue;
    }
    const auto& tablet = tablet_opt->get();
    const auto pending_it = state_->pending_tier_migration_tasks_.find(tablet_id);
    for (const auto& [ts_uuid, replica] : *tablet->GetReplicaLocations()) {
      if (state_->ShouldSkipReplica(replica)) {
        continue;
      }
      // Visited before the RUNNING filter: a replica is briefly UNKNOWN after every term or
      // config change (UpdateTabletReplicasAfterConfigChange), and that must not drop its
      // entry, which would allow a second send.
      const auto key = Format("$0/$1", tablet_id, ts_uuid);
      auto awaiting_it = tier_migrations_awaiting_report_.find(key);
      if (awaiting_it != tier_migrations_awaiting_report_.end()) {
        awaiting_it->second.seen_in_run = tier_migration_run_;
        const auto& awaiting = awaiting_it->second;
        // The tserver sets the migration IN_PROGRESS on every accepted AlterTabletTier and
        // re-reports the tablet, so a report with the target sent and that state (or DONE or
        // FAILED since: the passes can fail before the next heartbeat) is the one this entry
        // waits for. Until then the replica is as good as a pending task.
        const bool reported =
            replica.target_storage_tier == awaiting.target_tier &&
            (replica.tier_migration_state == tserver::TierMigrationStatusPB::IN_PROGRESS ||
             replica.tier_migration_state == tserver::TierMigrationStatusPB::DONE ||
             replica.tier_migration_state == tserver::TierMigrationStatusPB::FAILED);
        if (reported || now - awaiting.sent_at > awaiting_report_expiry) {
          tier_migrations_awaiting_report_.erase(awaiting_it);
          if (global_state_->keeps_table_sets_) {
            global_state_->SetTierMigrationSource(
                tablet_id, ts_uuid, GlobalLoadState::kTierAwaitingReport, false /* on */);
          }
        } else {
          if (global_state_->keeps_table_sets_) {
            global_state_->SetTierMigrationSource(
                tablet_id, ts_uuid, GlobalLoadState::kTierAwaitingReport, true /* on */);
          }
          continue;
        }
      }
      if (replica.state != tablet::RaftGroupStatePB::RUNNING) {
        continue;
      }
      const auto& ts_desc = state_->TsDesc(ts_uuid);
      if (!ts_desc) {
        continue;
      }

      if (cap_full) {
        continue;
      }
      if ((global_state_->check_ts_liveness_ && !ts_desc->IsLiveAndHasReported()) ||
          global_state_->blacklisted_servers_.count(ts_uuid)) {
        continue;
      }
      if (pending_it != state_->pending_tier_migration_tasks_.end() &&
          pending_it->second.count(ts_uuid)) {
        continue;
      }
      if (global_state_->TierMigrationsInFlightOn(ts_uuid) >=
          options.kMaxConcurrentTierMigrationsPerTs) {
        continue;
      }
      // A replica this or an earlier run decided to remove is deleted soon: do not rewrite its
      // SSTs first. The source of a move that is so far only an add is not known here.
      if (tablet_meta.removal_pending_tablet_servers.count(ts_uuid)) {
        continue;
      }
      // Replaces an unreachable branch: the analysis puts the tserver of a pending remove task
      // into removal_pending_tablet_servers.
      const auto pending_removal_it = pending_removals.find(tablet_id);
      CHECK(pending_removal_it == pending_removals.end() || pending_removal_it->second != ts_uuid)
          << "Tablet " << tablet_id << ", TS " << ts_uuid;

      // Checked before the target: remote bootstrap carries the source's target to a node that
      // may have no disk on it, where the replica runs on its home disk and still reports the
      // target. Not a counted warning: it would hold the balancer non-idle for as long as the
      // replica stays, and nothing moves it to a node that has the tier yet.
      if (!ts_desc->HasStorageTier(desired_tier)) {
        YB_LOG_EVERY_N_SECS_OR_VLOG(WARNING, 60, 1)
            << "Replica of tablet " << tablet_id << " on TS " << ts_uuid
            << " should be on storage tier '" << desired_tier
            << "', but that tablet server has no data directory on it";
        continue;
      }

      if (replica.target_storage_tier == desired_tier) {
        if (replica.tier_migration_state == tserver::TierMigrationStatusPB::FAILED) {
          // The tserver gave up: tier_migration_max_consecutive_failed_passes passes hit a hard
          // error without moving a file. A re-send would only start the same passes again, so
          // the replica is left where it is. Not a counted warning: that would hold the balancer
          // non-idle for as long as the replica stays FAILED.
          // TODO(TieredStorage): decide how a FAILED migration is retried or surfaced.
          YB_LOG_EVERY_N_SECS_OR_VLOG(WARNING, 60, 1)
              << "Replica of tablet " << tablet_id << " on TS " << ts_uuid
              << " gave up migrating to storage tier '" << desired_tier
              << "' (FAILED); not retried";
        }
        // Otherwise it is moving, or there.
        continue;
      }
      const auto reason = Format(
          "replica targets tier '$0', its placement asks for '$1'",
          replica.target_storage_tier.empty() ? "none" : replica.target_storage_tier,
          desired_tier);

      RETURN_NOT_OK(SendAlterTabletTier(tablet, ts_uuid, desired_tier, reason));
      if (global_state_->keeps_table_sets_) {
        global_state_->SetTierMigrationSource(
            tablet_id, ts_uuid, GlobalLoadState::kTierAwaitingReport, true /* on */);
      } else {
        global_state_->AddTierMigrationInFlight(tablet_id, ts_uuid);
      }
      state_->pending_tier_migration_tasks_[tablet_id].insert(ts_uuid);
      tier_migrations_awaiting_report_[key] = TierMigrationAwaitingReport{
          .target_tier = desired_tier,
          .table_id = tablet->table()->id(),
          .sent_at = now,
          .seen_in_run = tier_migration_run_};
      *out_tablet_id = tablet_id;
      *out_ts_uuid = ts_uuid;
      LOG(INFO) << "Tiered storage: migrating replica of tablet " << tablet_id << " on TS "
                << ts_uuid << " to tier '" << desired_tier << "': " << reason;
      return true;
    }
  }
  return false;
}

void ClusterLoadBalancer::PruneTierMigrationsAwaitingReport() {
  std::erase_if(tier_migrations_awaiting_report_, [this](const auto& entry) {
    if (entry.second.seen_in_run == tier_migration_run_) {
      return false;
    }
    if (global_state_->keeps_table_sets_) {
      const auto slash = entry.first.find('/');
      global_state_->SetTierMigrationSource(
          entry.first.substr(0, slash), entry.first.substr(slash + 1),
          GlobalLoadState::kTierAwaitingReport, false /* on */);
    }
    return true;
  });
}

Status ClusterLoadBalancer::SendRemoveReplica(
    const TabletInfoPtr& tablet, const TabletServerId& ts_uuid, const std::string& reason) {
  auto l = tablet->LockForRead();
  SCHECK_EQ(
      state_->pending_remove_replica_tasks_[tablet->table()->id()].count(tablet->tablet_id()), 0U,
      IllegalState, "Sending duplicate remove replica task.");
  auto task = VERIFY_RESULT(catalog_manager_->ScheduleRemoveServerTask(
      tablet, l->pb.committed_consensus_state(), ts_uuid, epoch_, reason));
  TrackTask(task);
  AddPendingTask(
      ClusterBalancerTaskType::kRemoveReplica, tablet->table()->id(), tablet->id(), ts_uuid, task);
  return Status::OK();
}

Status ClusterLoadBalancer::SendMoveLeader(
    const TabletInfoPtr& tablet, const TabletServerId& ts_uuid,
    bool also_remove_replica, const std::string& reason,
    const TabletServerId& new_leader_ts_uuid) {
  auto l = tablet->LockForRead();
  auto& actual_leader = state_->per_tablet_meta_[tablet->id()].leader_uuid;
  if (ts_uuid != actual_leader) {
    return STATUS_FORMAT(
        IllegalState, "Cannot send leader stepdown for tablet $0 to peer $1 as it is not the "
        "leader. Actual leader is $2", tablet->tablet_id(), ts_uuid, actual_leader);
  }
  SCHECK_EQ(
      state_->pending_stepdown_leader_tasks_[tablet->table()->id()].count(tablet->tablet_id()),
      0U, IllegalState, "Sending duplicate leader stepdown task.");
  auto task = VERIFY_RESULT(catalog_manager_->ScheduleTryStepDownTask(
      tablet, l->pb.committed_consensus_state(), ts_uuid, also_remove_replica, epoch_,
      reason, new_leader_ts_uuid));
  TrackTask(task);
  AddPendingTask(
      ClusterBalancerTaskType::kStepDownLeader, tablet->table()->id(), tablet->id(),
      new_leader_ts_uuid, task);
  return Status::OK();
}

consensus::PeerMemberType ClusterLoadBalancer::GetDefaultMemberType() {
  if (state_->options_->type == ReplicaType::kLive) {
    return consensus::PeerMemberType::PRE_VOTER;
  } else {
    return consensus::PeerMemberType::PRE_OBSERVER;
  }
}

Result<bool> ClusterLoadBalancer::IsConfigMemberInTransitionMode(const TabletId& tablet_id) const {
  auto tablet_opt = GetTabletInfo(tablet_id);
  if (!tablet_opt.has_value()) {
    return STATUS_FORMAT(
        NotFound, "Couldn't find tablet $0 to determine raft config status", tablet_id);
  }
  auto l = tablet_opt->get()->LockForRead();
  auto config = l->pb.committed_consensus_state().config();
  return CountVotersInTransition(config) != 0;
}

const PlacementInfoPB& ClusterLoadBalancer::GetLiveClusterPlacementInfo() const {
  auto l = catalog_manager_->ClusterConfig()->LockForRead();
  return l->pb.replication_info().live_replicas();
}

std::vector<scoped_refptr<TableInfo>> ClusterLoadBalancer::GetAllTablesClusterBalancerSkipped() {
  SharedLock<decltype(mutex_)> l(mutex_);
  std::vector<scoped_refptr<TableInfo>> tables;
  tables.reserve(skipped_tables_.size());
  for (const auto& [_, table] : skipped_tables_) {
    tables.push_back(table);
  }
  return tables;
}

}  // namespace master
}  // namespace yb
