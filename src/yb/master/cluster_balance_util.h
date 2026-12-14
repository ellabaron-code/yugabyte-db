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

#pragma once

#include <array>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "yb/gutil/casts.h"

#include "yb/common/replica_type.h"

#include "yb/master/catalog_entity_info.pb.h"
#include "yb/master/cluster_balance_activity_info.h"
#include "yb/master/cluster_balancer_queue.h"
#include "yb/master/table_index.h"
#include "yb/master/ts_descriptor.h"

#include "yb/util/size_literals.h"

DECLARE_int32(leader_balance_threshold);
DECLARE_int32(load_balancer_bg_task_wait_ms);
DECLARE_int32(load_balancer_max_concurrent_tablet_remote_bootstraps);
DECLARE_int32(load_balancer_max_concurrent_tablet_remote_bootstraps_per_table);
DECLARE_int32(load_balancer_max_inbound_remote_bootstraps_per_tserver);
DECLARE_int32(load_balancer_max_over_replicated_tablets);
DECLARE_int32(load_balancer_max_concurrent_adds);
DECLARE_int32(load_balancer_max_concurrent_removals);
DECLARE_int32(load_balancer_max_concurrent_moves);
DECLARE_int32(load_balancer_max_concurrent_moves_per_table);
DECLARE_int32(load_balancer_max_concurrent_tier_migrations);
DECLARE_int32(load_balancer_max_concurrent_tier_migrations_per_tserver);
DECLARE_int32(load_balancer_min_inbound_remote_bootstraps_per_tserver);
DECLARE_int64(remote_bootstrap_rate_limit_bytes_per_sec);
DECLARE_uint32(load_balancer_min_free_disk_space_pct);

namespace yb {
namespace master {

using ::yb::ReplicaType;

struct CBTabletMetadata {
  // The tablet is included in PerTableLoadState::num_running_tablets_. Kept across runs.
  bool counted_as_running = false;

  // The number of replicas on tablet servers of the cluster, in any state. Kept across runs.
  size_t replica_count = 0;

  bool is_missing_replicas() { return is_under_replicated || !under_replicated_placements.empty(); }

  bool has_wrong_placements() {
    return !wrong_placement_tablet_servers.empty() || !blacklisted_tablet_servers.empty();
  }

  bool has_badly_placed_leader() {
    return !leader_blacklisted_tablet_servers.empty();
  }

  bool has_over_max_placements() { return !over_max_placements.empty(); }

  // Can the TS be added to any of the placements that lack a replica for this tablet.
  bool CanAddTSToMissingPlacements(const std::shared_ptr<TSDescriptor> ts_descriptor) const;

  // Number of running replicas for this tablet.
  int running = 0;

  // Number of starting replicas for this tablet.
  int starting = 0;

  int NumReplicas() const { return running + starting; }

  // If this tablet has fewer replicas than the configured number in the PlacementInfoPB.
  bool is_under_replicated = false;

  // Set of placement ids that have less replicas available than the configured minimums.
  std::unordered_set<CloudInfoPB, cloud_hash, cloud_equal_to> under_replicated_placements;

  // Set of placement ids that have more replicas than the configured maximums. This is
  // independent of over-replication: a tablet with exactly num_replicas replicas can still have a
  // placement block above its maximum (e.g. after the placement policy is changed).
  std::unordered_set<CloudInfoPB, cloud_hash, cloud_equal_to> over_max_placements;

  // Current running and starting replica counts per placement block.
  std::unordered_map<CloudInfoPB, size_t, cloud_hash, cloud_equal_to> placement_replica_counts;

  // If this tablet has more replicas than the configured number in the PlacementInfoPB.
  bool is_over_replicated;

  // A split parent with at least one running child, so it is about to be deleted. Its replicas
  // are not counted as load (see PerTableLoadState::GetLoad) and are never moved, but they are
  // still tracked for under-replication, placement and blacklist handling. Not set for a hidden
  // parent (PITR, xCluster or CDC retains it, so it is not about to be deleted) or before any
  // child runs (nothing is counted in the parent's place yet).
  bool is_split_parent = false;

  // Set of tablet server ids that can be candidates for removal, due to tablet being
  // over-replicated. For tablets with placement information, this will be all tablet servers
  // that are housing replicas of this tablet, in a placement with strictly more replicas than the
  // configured minimum (as that means there is at least one of them we can remove, and still
  // respect the minimum).
  //
  // For tablets with no placement information, this will be all the tablet servers currently
  // serving this tablet, as we can downsize with no restrictions in this case.
  std::set<TabletServerId> over_replicated_tablet_servers;

  // Set of tablet server ids whose placement information does not match that listed in the
  // table's PlacementInfoPB. This will happen when we change the configuration for the table or
  // the cluster.
  std::set<TabletServerId> wrong_placement_tablet_servers;

  // Set of tablet server ids with a remove of this tablet's replica still in flight. They are
  // dropped from the load state by RemoveReplica but still host the replica until the remove task
  // completes, so they must not be picked as a destination for this tablet.
  std::set<TabletServerId> removal_pending_tablet_servers;

  // Set of tablet server ids that have been blacklisted and as such, should not get any more load
  // assigned to them and should be prioritized for removing load.
  std::set<TabletServerId> blacklisted_tablet_servers;
  std::set<TabletServerId> leader_blacklisted_tablet_servers;

  // The tablet server id of the leader in this tablet's peer group.
  TabletServerId leader_uuid;

  // Leader stepdown failures. We use this to prevent retrying the same leader stepdown too soon.
  LeaderStepDownFailureTimes leader_stepdown_failures;

  // The size of the largest replica of this tablet, in bytes.
  uint64_t size = 0;

  std::string ToString() const;

  // If the size is 0, conservatively assume it is very big.
  size_t GetSizeOrDefault() const {
    return size == 0 ? 1_GB : size;
  }
};

using PathToTablets = std::unordered_map<std::string, std::set<TabletId>>;

struct CBTabletServerMetadata {
  std::string ToString() const {
    std::stringstream out;
    out << Format("Descriptor: $0, ", descriptor->ToString());
    out << Format("running_tablets: $0, ", running_tablets);
    out << Format("starting_tablets: $0, ", starting_tablets);
    out << Format("split_parent_tablets: $0, ", split_parent_tablets);
    out << Format("leaders: $0, ", leaders);
    out << Format("disabled_by_ts_tablets: $0, ", disabled_by_ts_tablets);
    out << Format("sorted_path_load: $0, ", sorted_path_load_by_tablets_count);
    out << Format("path_to_tablets: $0, ", path_to_tablets);
    return out.str();
  }
  // The TSDescriptor for this tablet server.
  std::shared_ptr<TSDescriptor> descriptor = nullptr;

  // Map from path to the set of tablet ids that this tablet server is currently running
  // on the path.
  PathToTablets path_to_tablets;

  // Map from path to the number of replicas that this tablet server is currently starting
  // on the path.
  std::unordered_map<std::string, int> path_to_starting_tablets_count;

  // Set of paths sorted descending by tablets count. Changes with path_to_tablets and
  // path_to_starting_tablets_count (PerTableLoadState::UpdateSortedPathLoad).
  std::vector<std::string> sorted_path_load_by_tablets_count;

  // Set of paths sorted ascending by tablet leaders count. Changes with path_to_leaders and
  // path_to_tablets (PerTableLoadState::UpdateSortedPathLoad).
  std::vector<std::string> sorted_path_load_by_leader_count;

  // The set of tablet ids that this tablet server is currently running.
  std::set<TabletId> running_tablets;

  // The set of tablet ids that this tablet server is currently starting.
  std::set<TabletId> starting_tablets;

  // The subset of running_tablets and starting_tablets that are split parents about to be
  // deleted (CBTabletMetadata::is_split_parent). Not counted in this tablet server's load.
  std::set<TabletId> split_parent_tablets;

  // The set of tablet leader ids that this tablet server is currently running.
  std::set<TabletId> leaders;

  // Map from path to the set of tablet leader ids that this tablet server is currently running
  // on the path.
  PathToTablets path_to_leaders;

  // The set of tablet ids that this tablet server disabled (ex. after split).
  std::set<TabletId> disabled_by_ts_tablets;
};

struct CBTabletServerGlobalMetadata {
  std::string ToString() {
    return YB_STRUCT_TO_STRING(
        running_tablets_count, starting_tablets_count, split_parents_count, leaders_count,
        starting_tablets_size, disk_used_bytes, disk_capacity_bytes);
  }
  // Stores global load counts for a tablet server.
  // See definitions of these counts in CBTabletServerMetadata.
  int running_tablets_count = 0;
  int starting_tablets_count = 0;
  // Replicas of split parents about to be deleted. Included in the two counts above but not in
  // the global load.
  int split_parents_count = 0;
  int leaders_count = 0;
  // Size of all starting tablets on this TS, in bytes.
  size_t starting_tablets_size = 0;
  // Disk usage and capacity summed over the data paths this TS reported in its last heartbeat.
  uint64_t disk_used_bytes = 0;
  uint64_t disk_capacity_bytes = 0;
};

class PerTableLoadState;

// What a table adds to the metrics of a run.
struct TableRunMetrics {
  uint64_t load_difference = 0;
  uint64_t data_to_balance_bytes = 0;
  uint64_t tablets_in_wrong_placement = 0;
  uint64_t blacklisted_leaders = 0;
};

// The table states of one cluster that a run has to visit, so that a run does not go over all
// tables. Each table state keeps its own entries (PerTableLoadState::SetClusterSets).
struct ClusterTableSets {
  // tablets_missing_replicas_ is not empty.
  std::unordered_set<PerTableLoadState*> missing_replicas;
  // CheckTablets has something to do.
  std::unordered_set<PerTableLoadState*> to_check;
  // An input of the metrics of the table changed after the last run added them to `metrics`.
  std::unordered_set<PerTableLoadState*> metrics_changed;
  // Has data of one run: tablets_added_, skipped_by_run_, has_replicas_this_run_.
  std::unordered_set<PerTableLoadState*> run_data;
  // The sum of counted_metrics_ of the table states.
  TableRunMetrics metrics;
};

struct Options {
  Options() {
    if (kMaxConcurrentLeaderMovesPerTable == -1) {
      kMaxConcurrentLeaderMovesPerTable = kMaxConcurrentLeaderMoves;
    }
    if (kMaxTabletRemoteBootstraps < 0) {
      kMaxTabletRemoteBootstraps = std::numeric_limits<int>::max();
    }
    if (kMaxOverReplicatedTabletsPerTable < 0) {
      kMaxOverReplicatedTabletsPerTable = std::numeric_limits<int>::max();
    }
    if (kMaxTabletRemoteBootstrapsPerTable < 0) {
      kMaxTabletRemoteBootstrapsPerTable = std::numeric_limits<int>::max();
    }
    if (kMaxInboundRemoteBootstrapsPerTs < 0) {
      kMaxInboundRemoteBootstrapsPerTs = std::numeric_limits<int>::max();
    }
    if (kMaxConcurrentTierMigrations < 0) {
      kMaxConcurrentTierMigrations = std::numeric_limits<int>::max();
    }
    if (kMaxConcurrentTierMigrationsPerTs < 0) {
      kMaxConcurrentTierMigrationsPerTs = std::numeric_limits<int>::max();
    }
  }
  virtual ~Options() {}

  std::string ToString() {
    std::vector<std::pair<std::string, int>> lb_params = {
      {"AllowLimitStartingTablets", kAllowLimitStartingTablets},
      {"MaxTabletRemoteBootstraps", kMaxTabletRemoteBootstraps},
      {"MaxTabletRemoteBootstrapsPerTable", kMaxTabletRemoteBootstrapsPerTable},
      {"MaxInboundRemoteBootstrapsPerTs", kMaxInboundRemoteBootstrapsPerTs},
      {"AllowLimitOverReplicatedTablets", kAllowLimitOverReplicatedTablets},
      {"MaxOverReplicatedTablets", kMaxOverReplicatedTabletsPerTable},
      {"MaxConcurrentRemovals", kMaxConcurrentRemovals},
      {"MaxConcurrentAdds", kMaxConcurrentAdds},
      {"MaxConcurrentLeaderMoves", kMaxConcurrentLeaderMoves},
      {"MaxConcurrentLeaderMovesPerTable", kMaxConcurrentLeaderMovesPerTable}};

    std::stringstream out;
    for (const auto& param : lb_params) {
      out << Format("$0: $1, ", param.first, param.second);
    }
    out << Format("ReplicaType: $0, ", type);
    out << Format("LivePlacementUUID: $0, ", live_placement_uuid);
    out << Format("Read Replica Placement UUID: $0", placement_uuid);
    return out.str();
  }

  // If variance between load on TS goes past this number, we should try to balance.
  // Don't balance load variance lower than this else we will repeatedly bounce the same peer back
  // and forth.
  double kMinLoadVarianceToBalance = 2.0;

  // Whether to limit the number of tablets being spun up on the cluster at any given time.
  bool kAllowLimitStartingTablets = true;

  // Max number of tablets being remote bootstrapped across the cluster, if we enable limiting
  // this.
  int kMaxTabletRemoteBootstraps = FLAGS_load_balancer_max_concurrent_tablet_remote_bootstraps;

  // Max number of tablets being remote bootstrapped for a specific table, if we enable limiting
  // this.
  int kMaxTabletRemoteBootstrapsPerTable =
      FLAGS_load_balancer_max_concurrent_tablet_remote_bootstraps_per_table;

  // Max bootstrapping tablets per tablet server.
  int kMaxInboundRemoteBootstrapsPerTs =
      FLAGS_load_balancer_max_inbound_remote_bootstraps_per_tserver;

  int kMinInboundRemoteBootstrapsPerTs =
      FLAGS_load_balancer_min_inbound_remote_bootstraps_per_tserver;

  size_t kMaxInboundBytesPerTs =
      FLAGS_remote_bootstrap_rate_limit_bytes_per_sec * FLAGS_load_balancer_bg_task_wait_ms
      / 1000;

  // Whether to limit the number of tablets that have more peers than configured at any given
  // time.
  bool kAllowLimitOverReplicatedTablets = true;

  // Max number of running tablet replicas that are over the configured limit.
  int kMaxOverReplicatedTabletsPerTable = FLAGS_load_balancer_max_over_replicated_tablets;

  // Max number of over-replicated tablet peer removals to do in any one run of the load balancer.
  int kMaxConcurrentRemovals = FLAGS_load_balancer_max_concurrent_removals;

  // Max number of tablet peer replicas to add in any one run of the load balancer.
  int kMaxConcurrentAdds = FLAGS_load_balancer_max_concurrent_adds;

  // Max number of tablet leaders on tablet servers (across the cluster) to move in any one run of
  // the load balancer.
  int kMaxConcurrentLeaderMoves = FLAGS_load_balancer_max_concurrent_moves;

  // Max number of tablet leaders per table to move in any one run of the load balancer.
  int kMaxConcurrentLeaderMovesPerTable = FLAGS_load_balancer_max_concurrent_moves_per_table;

  // Tiered storage: tier migrations in flight at once (AlterTabletTier tasks pending, plus
  // replicas a tserver is still moving), within the placement this run balances and per tablet
  // server. The live replicas and each read replica placement run separately, each with its own
  // count.
  int kMaxConcurrentTierMigrations = FLAGS_load_balancer_max_concurrent_tier_migrations;
  int kMaxConcurrentTierMigrationsPerTs =
      FLAGS_load_balancer_max_concurrent_tier_migrations_per_tserver;

  // Either a live replica or a read.
  ReplicaType type;

  std::string placement_uuid;
  std::string live_placement_uuid;

  // TODO(bogdan): add state for leaders starting remote bootstraps, to limit on that end too.
};

// State for the cluster balancer that is not cleared between processing each placement (between
// the live and read-only placements).
class PerRunState {
 public:
  // Sets the counters of the pass to 0.
  void ResetCounters();
  uint32_t tablets_in_wrong_placement_ = 0;
  uint32_t blacklisted_leaders_ = 0;
  uint32_t total_table_load_difference_ = 0;
  uint64_t estimated_data_to_balance_bytes_ = 0;
  // The same tablets and tables as the tablet map and the tables of the catalog manager. The
  // queue's processing thread adds and erases the entries.
  TabletInfoMap tablet_map_;
  TableIndex tables_;
};

// The sets of tablets that the cluster balancer keeps for each table and tablet server. The four
// counts of a tablet server in CBTabletServerGlobalMetadata are the sizes of these sets, summed
// over the counted tables.
YB_DEFINE_ENUM(CBTabletSet, (kRunning)(kStarting)(kLeaders)(kSplitParents));

template <class T>
using CBTabletSetArray = std::array<T, kElementsInCBTabletSet>;

// Placement-wide state and metrics. This is cleared between processing each placement (between the
// live and read-only placements).
// What the replicas of one running tablet give to the state of its table in one cluster. Only
// the replicas on tablet servers in the placement of the cluster count.
struct CBTabletReplicaState {
  // A replica is on a tablet server of GlobalLoadState::dead_tservers_: `dead_ts`.
  bool on_dead_ts = false;
  TabletServerId dead_ts;
  // A replica is on a tablet server of the cluster that the master no longer lists.
  std::optional<TabletServerId> unknown_ts;
  // A replica moves to its target storage tier.
  bool tier_migration_in_progress = false;
  // Not OK when the state of a replica does not tell if it is consensus ready.
  Status replica_error;
  // The tablet servers of the replicas with should_disable_lb_move.
  std::vector<TabletServerId> disabled_on;
  // The tablet server and the drive of each replica that is not running and consensus ready.
  std::vector<std::pair<TabletServerId, std::string>> starting_on;

  // The next three have the pending tasks of the cluster balancer applied, as AnalyzeTablets
  // applied them in each run before.
  // The tablet server and the drive of each running replica. Not the one of a pending remove.
  std::vector<std::pair<TabletServerId, std::string>> running;
  // The tablet servers of the starting replicas, and the one of a pending add.
  std::vector<TabletServerId> starting;
  // The tablet server and the drive of each leader replica. A pending step down moves the
  // leader to its tablet server, with an empty drive.
  std::vector<std::pair<TabletServerId, std::string>> leaders;
  // A pending remove names a tablet server that has no running replica.
  bool pending_remove_not_running = false;

  // The tablet server of the leader replica, in any cluster, with the pending remove and the
  // pending step down applied.
  TabletServerId leader_uuid;
  // A pending step down, and the master does not know the tablet server of the leader.
  bool pending_stepdown_leader_unknown = false;
  // The tablet servers of the replicas that are blacklisted.
  std::vector<TabletServerId> blacklisted;
  // The tablet server of a leader replica that is leader blacklisted.
  std::vector<TabletServerId> leader_blacklisted;
  // The tablet server of a pending remove.
  std::optional<TabletServerId> removal_pending;
  // The number of replicas on tablet servers of the cluster, in any state.
  size_t replica_count = 0;
  // The tablet servers of those replicas.
  std::vector<TabletServerId> replica_on;

  bool IsDefault() const {
    return !on_dead_ts && disabled_on.empty() && starting_on.empty() && running.empty() &&
           starting.empty() && leaders.empty() && !pending_remove_not_running &&
           leader_uuid.empty() && !pending_stepdown_leader_unknown && blacklisted.empty() &&
           leader_blacklisted.empty() && !removal_pending && replica_count == 0 &&
           !unknown_ts && !tier_migration_in_progress && replica_error.ok();
  }
};

class PerTableLoadState;

// One tablet server in PerTableLoadState::sorted_load_, with the two loads that give its
// position. The order is the one of PerTableLoadState::CompareLoad without a tablet.
struct SortedLoadEntry {
  size_t load = 0;
  int global_load = 0;
  TabletServerId ts_uuid;

  auto operator<=>(const SortedLoadEntry&) const = default;
  std::string ToString() const { return ts_uuid; }
};
using SortedLoad = std::set<SortedLoadEntry>;

// One tablet server in a set of PerTableLoadState::sorted_leader_load_, with the values that
// give its position: a leader blacklisted tablet server is last, then by the two leader loads.
struct SortedLeaderLoadEntry {
  bool leader_blacklisted = false;
  size_t leader_load = 0;
  int global_leader_load = 0;
  TabletServerId ts_uuid;

  auto operator<=>(const SortedLeaderLoadEntry&) const = default;
  std::string ToString() const { return ts_uuid; }
};
using SortedLeaderLoad = std::set<SortedLeaderLoadEntry>;

class GlobalLoadState {
 public:
  // Get the global load for a certain TS.
  int GetGlobalLoad(const TabletServerId& ts_uuid) const;

  // Get global leader load for a certain TS.
  int GetGlobalLeaderLoad(const TabletServerId& ts_uuid) const;

  // Heartbeat-reported usage plus the size of the starting replicas.
  uint64_t GetEstimatedDiskUsedBytes(const TabletServerId& ts_uuid) const;

  // Whether the TS can take additional_bytes and still leave
  // FLAGS_load_balancer_min_free_disk_space_pct of its capacity free.
  bool HasFreeDiskSpaceFor(const TabletServerId& ts_uuid, uint64_t additional_bytes) const;

  // For logging: TSs already below FLAGS_load_balancer_min_free_disk_space_pct.
  std::vector<std::string> DescribeTabletServersLowOnDiskSpace() const;

  std::string ToString() {
    std::string out = "{ drive_aware: " + std::to_string(drive_aware_) + ", ts_info: {[";
    for (const auto& [_, ts_info] : ts_descs_) {
      out += " ts_descriptor_info: " + ts_info->ToString();
      if (per_ts_global_meta_.find(ts_info->permanent_uuid()) != per_ts_global_meta_.end()) {
        out += ", global_load_count: " + per_ts_global_meta_[ts_info->permanent_uuid()].ToString();
      }
    }
    out += "]}, total_starting_tablets: " + std::to_string(total_starting_tablets_) +
           ", num_tablets_in_skipped_tables: " + std::to_string(num_tablets_in_skipped_tables_) +
           " }";
    return out;
  }

  // Used to determine how many tablets are being remote bootstrapped across the cluster.
  int total_starting_tablets_ = 0;

  // Number of tablets in tables this run skipped with a kSkipTableLoadBalancing warning. They are
  // not in per_ts_global_meta_, so a tserver's global load or leader count can be low by up to
  // this many. Widens the minimum variance for global tablet moves only.
  size_t num_tablets_in_skipped_tables_ = 0;

  // The tablet servers the master knows, by uuid.
  std::map<TabletServerId, TSDescriptorPtr> ts_descs_;

  // The descriptor of `ts_uuid` in ts_descs_, null when the master does not know it.
  const TSDescriptorPtr& FindTsDesc(const TabletServerId& ts_uuid) const {
    static const TSDescriptorPtr kNoDesc;
    auto it = ts_descs_.find(ts_uuid);
    return it == ts_descs_.end() ? kNoDesc : it->second;
  }

  // The tablet servers of ts_descs_ that are not live, or have not sent a full tablet report,
  // and are not blacklisted. Empty without check_ts_liveness_.
  std::unordered_set<TabletServerId> dead_tservers_;
  // The tablet servers of ts_descs_ whose last heartbeat is older than
  // FLAGS_leader_balance_unresponsive_timeout_ms. They get no leaders.
  std::unordered_set<TabletServerId> quiet_tservers_;
  // Puts `ts_uuid` into dead_tservers_ or takes it out. Returns true if that changed the set.
  bool UpdateDeadTServer(const TabletServerId& ts_uuid);
  // The tablets that have a replica on `ts_uuid`, or nullptr.
  const std::unordered_set<TabletId>* TabletsOf(const TabletServerId& ts_uuid) const;
  // The replica state of the tablet for the cluster. A tablet server is in the placement of
  // the cluster by the rule of PerTableLoadState::IsTsInRunPlacement.
  CBTabletReplicaState TabletReplicaState(
      const TabletId& tablet_id, ReplicaType type, const std::string& placement_uuid,
      const std::string& live_placement_uuid) const;

  void SetTsDescs(const TSDescriptorVector& ts_descs) {
    ts_descs_.clear();
    for (const auto& ts_desc : ts_descs) {
      ts_descs_[ts_desc->permanent_uuid()] = ts_desc;
    }
  }

  bool drive_aware_ = true;

  // The value of FLAGS_transaction_tables_use_preferred_zones.
  bool transaction_tables_use_preferred_zones_ = false;

  // The list of tablet server ids that match the blacklist.
  std::set<TabletServerId> blacklisted_servers_;
  std::set<TabletServerId> leader_blacklisted_servers_;

  // List of tablet server ids that have pending deletes.
  std::unordered_map<TabletServerId, std::set<TabletId>> pending_deletes_;

  // Tiered storage: the replicas, by tablet server, with a migration in flight. Fed from three
  // sources that can all describe the same replica: its tablet report (still moving toward its
  // target), an AlterTabletTier task still pending, and the balancer's record of an
  // AlterTabletTier it sent whose report has not arrived yet, plus every one sent this run. Keyed
  // so a replica counts once whichever of them cover it. total_tier_migrations_in_flight_ is the
  // number of keys, for the placement's cap.
  std::unordered_map<TabletServerId, std::unordered_set<TabletId>> tier_migrations_in_flight_;
  int total_tier_migrations_in_flight_ = 0;

  // Records the replica as in flight; false when it already was.
  bool AddTierMigrationInFlight(const TabletId& tablet_id, const TabletServerId& ts_uuid) {
    if (!tier_migrations_in_flight_[ts_uuid].insert(tablet_id).second) {
      return false;
    }
    ++total_tier_migrations_in_flight_;
    return true;
  }

  int TierMigrationsInFlightOn(const TabletServerId& ts_uuid) const {
    auto it = tier_migrations_in_flight_.find(ts_uuid);
    return it == tier_migrations_in_flight_.end() ? 0 : narrow_cast<int>(it->second.size());
  }

  ClusterBalancerActivityInfo activity_info_;

  // A task the balancer started that has not finished.
  struct PendingTask {
    ClusterBalancerTaskType task_type;
    TabletId tablet_id;
    TabletServerId ts_uuid;
    std::shared_ptr<RetryingRpcTask> task;
  };
  // The pending tasks by table. The per-table task maps are filled from this list.
  std::unordered_map<TableId, std::vector<PendingTask>> pending_tasks_;

  // Returns false if the task is already in the list.
  bool AddPendingTask(const TableId& table_id, PendingTask pending_task);
  // Returns the removed entry, if the task was in the list.
  std::optional<PendingTask> RemovePendingTask(
      const TableId& table_id, const RetryingRpcTask* task);
  // A pending task of this type for the tablet, and for the tablet server if ts_uuid is set.
  const PendingTask* FindPendingTask(
      const TableId& table_id, ClusterBalancerTaskType task_type, const TabletId& tablet_id,
      const TabletServerId* ts_uuid = nullptr) const;

  // For the state the queue's processing thread keeps up to date.
  void SetDiskSpace(
      const TabletServerId& ts_uuid, uint64_t disk_used_bytes, uint64_t disk_capacity_bytes) {
    auto& meta = per_ts_global_meta_[ts_uuid];
    meta.disk_used_bytes = disk_used_bytes;
    meta.disk_capacity_bytes = disk_capacity_bytes;
  }
  // The counts of a tablet server come from the sets, so its entry stays.
  void RemoveTabletServer(const TabletServerId& ts_uuid) {
    SetTabletServerPlacement(ts_uuid, std::nullopt);
    SetDiskSpace(ts_uuid, 0, 0);
  }
  void ClearTabletServers() {
    ts_placement_uuid_.clear();
    placement_totals_.clear();
    for (auto& [_, meta] : per_ts_global_meta_) {
      meta.disk_used_bytes = 0;
      meta.disk_capacity_bytes = 0;
    }
  }
  // The placement of a registered tablet server, nullopt when it is no longer registered. The
  // totals of a placement include only its registered tablet servers.
  void SetTabletServerPlacement(
      const TabletServerId& ts_uuid, const std::optional<std::string>& placement_uuid);

  // The placement that the current pass balances.
  std::string pass_placement_uuid_;

  // Time at which the current run started. Only the balancer thread reads and writes it.
  MonoTime current_time_ = MonoTime::Now();

  // check_ts_liveness_ is used to indicate if the TS descriptors
  // need to be checked if they are live and considered for Load balancing.
  // In most scenarios, this would be true, except when we use the cluster_balance_mocked.h
  // for triggering LB scenarios.
  bool check_ts_liveness_ = true;

  // The totals of the placement of the current pass.
  int TotalStartingTablets() const;
  int TotalTierMigrationsInFlight() const;

  // The sources of a tier migration in flight: the tablet report, a pending AlterTabletTier task,
  // and the balancer's record of an AlterTabletTier whose report has not arrived.
  static constexpr uint8_t kTierReported = 1;
  static constexpr uint8_t kTierPendingTask = 2;
  static constexpr uint8_t kTierAwaitingReport = 4;
  // A replica is in tier_migrations_in_flight_ while it has one source or more and its table is
  // counted.
  void SetTierMigrationSource(
      const TabletId& tablet_id, const TabletServerId& ts_uuid, uint8_t source, bool on);

  // The pass gives the number of tablets of a table it skips, and 0 for a table it does not skip.
  // num_tablets_in_skipped_tables_ is the sum.
  void SetTableSkipped(const TableId& table_id, size_t num_tablets);

  // True when the queue's processing thread keeps the sets of each table and tablet server, and
  // the counts in per_ts_global_meta_ with them. A PerTableLoadState then changes the counts only
  // through AddToTabletSet / RemoveFromTabletSet, and only for the decisions of the pass. False in
  // the mocked balancer, where a PerTableLoadState changes the counts itself.
  bool keeps_table_sets_ = false;

  // The functions below change a set and the count of the tablet server in the same step. The
  // count changes only when the table is counted (SetTableCounted).

  // Return true when the set changed.
  bool AddToTabletSet(
      CBTabletSet set, const TableId& table_id, const TabletServerId& ts_uuid,
      const TabletId& tablet_id, uint64_t starting_size = 0);
  bool RemoveFromTabletSet(
      CBTabletSet set, const TableId& table_id, const TabletServerId& ts_uuid,
      const TabletId& tablet_id);

  // The pass sets this for each table it balances, and clears it for each table it skips.
  void SetTableCounted(const TableId& table_id, bool counted);


  // The data of the queue items. Each function calculates the sets of the tablet again.
  void SetTabletState(
      const TabletId& tablet_id, const TableId& table_id, bool running, bool hidden,
      const std::vector<TabletId>& split_children);
  void SetTabletReplicas(
      const TabletId& tablet_id, std::shared_ptr<const TabletReplicaMap> replicas);
  void SetTabletTask(
      const TabletId& tablet_id, ClusterBalancerTaskType task_type, const TabletServerId& ts_uuid,
      bool added);
  void RemoveTablet(const TabletId& tablet_id);
  void ClearTablets();
  // The table of the tablet, or an empty string when it is not known.
  const TableId& TableOfTablet(const TabletId& tablet_id) const;
  // The tablets of the table, or nullptr.
  const std::unordered_set<TabletId>* TabletsOfTable(const TableId& table_id) const;
  // RUNNING in the catalog.
  bool IsTabletRunning(const TabletId& tablet_id) const;
  // The replicas of the tablet, can be nullptr.
  std::shared_ptr<const TabletReplicaMap> TabletReplicas(const TabletId& tablet_id) const;
  // The placement uuid of a registered tablet server, or nullptr.
  const std::string* PlacementUuidOf(const TabletServerId& ts_uuid) const;
  // The tables that have a replica on a tablet server of the read replica cluster. A tablet
  // server that is not registered counts for each cluster.
  std::unordered_set<TableId> TablesWithReplicasIn(
      const std::string& placement_uuid, const std::string& live_placement_uuid) const;
  // Calculates the sets of each tablet that has a replica on the tablet server again.
  void UpdateTabletSetsOf(const TabletServerId& ts_uuid);
  // The size of the largest replica of the tablet.
  uint64_t TabletSize(const TabletId& tablet_id) const;
  // A split parent is a running tablet that is not hidden and has a running child in the table.
  bool IsSplitParent(const TabletId& tablet_id) const;
  // The split parent of a child, or nullptr.
  const TabletId* SplitParentOf(const TabletId& tablet_id) const;
  // The leader step down failures of the tablet, or nullptr.
  const LeaderStepDownFailureTimes* LeaderStepDownFailures(const TabletId& tablet_id) const;
  void SetLeaderStepDownFailure(
      const TabletId& tablet_id, const TabletServerId& ts_uuid, MonoTime failure_time);
  // Erases the failure if it is still the one of `failure_time`.
  void EraseLeaderStepDownFailure(
      const TabletId& tablet_id, const TabletServerId& ts_uuid, MonoTime failure_time);

  // Starts a pass: clears the data that belongs to one pass.
  void ResetForPass();

  // A table state has the tablet server in its sorted_load_ / no longer has it. A change of a
  // global load of the tablet server moves it in sorted_load_ or sorted_leader_load_ of each of
  // these table states.
  void AddSortedLoadTable(const TabletServerId& ts_uuid, PerTableLoadState* table_state);
  void RemoveSortedLoadTable(const TabletServerId& ts_uuid, PerTableLoadState* table_state);
  // While set, a change of a global load moves no tablet server. When cleared, each tablet server
  // whose global load changed meanwhile moves one time. For a step that changes many counts and
  // reads no sorted_load_ and no sorted_leader_load_.
  void SetDeferGlobalLoadChanges(bool defer);

 private:
  // `leaders`: the global leader load changed, else the global load.
  void GlobalLoadChanged(const TabletServerId& ts_uuid, bool leaders);
  std::unordered_map<TabletServerId, std::unordered_set<PerTableLoadState*>> sorted_load_tables_;
  bool defer_global_load_changes_ = false;
  // By `leaders`.
  std::array<std::unordered_set<TabletServerId>, 2> deferred_global_load_changes_;

  // What the processing thread knows about one tablet.
  struct TabletFacts {
    TableId table_id;
    // RUNNING in the catalog.
    bool running = false;
    bool hidden = false;
    std::vector<TabletId> split_children;
    std::shared_ptr<const TabletReplicaMap> replicas;
    // The tablet server of the pending task of each ClusterBalancerTaskType.
    std::array<std::optional<TabletServerId>, kElementsInClusterBalancerTaskType> pending_task_ts;
    // The tablet servers that have this tablet in each set.
    CBTabletSetArray<std::vector<TabletServerId>> in_sets;
    // Tablet server -> the sources (kTier...) of its tier migration in flight.
    std::unordered_map<TabletServerId, uint8_t> tier_sources;
    // Kept here too, so that a tablet entry that is erased and added again gets them.
    LeaderStepDownFailureTimes leader_stepdown_failures;
  };

  struct PlacementTotals {
    int starting_tablets = 0;
    int tier_migrations_in_flight = 0;
  };
  void ChangePlacementTotal(
      const TabletServerId& ts_uuid, int PlacementTotals::* total, int delta);
  void ClearTierMigrations(const TabletId& tablet_id, TabletFacts* facts);
  bool TableCounted(const TableId& table_id) const;
  // A replica is in tier_migrations_in_flight_ when it has a source and its table is counted.
  void SetTierMigrationInFlight(
      const TabletId& tablet_id, const TabletServerId& ts_uuid, bool in_flight);
  void SetTabletTable(const TabletId& tablet_id, TabletFacts* facts, const TableId& table_id);
  void EraseTableTablet(const TableId& table_id, const TabletId& tablet_id);

  // For each set: tablet -> size counted in starting_tablets_size (0 except in kStarting).
  using TabletSets = CBTabletSetArray<std::unordered_map<TabletId, uint64_t>>;

  struct TableSets {
    bool counted = false;
    // Not 0 when the pass skipped the table.
    size_t skipped_tablets = 0;
    std::unordered_map<TabletServerId, TabletSets> per_ts;
    // The tablets of the table that have a tier migration source.
    std::unordered_set<TabletId> tier_tablets;
  };

  void ChangeCount(
      CBTabletSet set, const TabletServerId& ts_uuid, int count_delta, int64_t size_delta);

  // Calculates the sets that the tablet must be in and applies the difference.
  void UpdateTabletSets(const TabletId& tablet_id);
  // The parent of a split child depends on the child.
  void UpdateSplitParentOf(const TabletId& tablet_id);
  bool IsSplitParent(const TabletFacts& facts) const;

  std::unordered_map<TableId, TableSets> table_sets_;
  std::unordered_map<TabletId, TabletFacts> tablet_facts_;
  // Table -> its tablets in tablet_facts_.
  std::unordered_map<TableId, std::unordered_set<TabletId>> table_tablets_;
  // Split child -> split parent.
  std::unordered_map<TabletId, TabletId> split_parent_of_;
  // Tablet server -> the tablets that have a replica on it.
  std::unordered_map<TabletServerId, std::unordered_set<TabletId>> ts_tablets_;
  // Placement uuid -> the totals of its registered tablet servers.
  std::unordered_map<std::string, PlacementTotals> placement_totals_;
  // The registered tablet servers.
  std::unordered_map<TabletServerId, std::string> ts_placement_uuid_;

  // Map from tablet server ids to the global metadata we store for each.
  std::unordered_map<TabletServerId, CBTabletServerGlobalMetadata> per_ts_global_meta_;

  friend class PerTableLoadState;
};

class PerTableLoadState {
 public:
  TableId table_id_;
  explicit PerTableLoadState(GlobalLoadState* global_state);

  virtual ~PerTableLoadState();

  // Adds or erases the entry of a pending task. Erases the entry whatever tablet server it names.
  void SetPendingTask(
      ClusterBalancerTaskType task_type, const TabletId& tablet_id, const TabletServerId& ts_uuid,
      bool added);

  // Comparators used for sorting by load.
  bool CompareLoad(
      const TabletServerId& a, const TabletServerId& b,
      optional_ref<const TabletId> tablet_id);

  // Comparator functor to be able to wrap around the public but non-static compare methods that
  // end up using internal state of the class.
  struct LoadComparator {
    LoadComparator(
        PerTableLoadState* state, optional_ref<const TabletId> tablet_id)
        : state_(state), tablet_id_(tablet_id) {}

    bool operator()(const TabletServerId& a, const TabletServerId& b) const {
      return state_->CompareLoad(a, b, tablet_id_);
    }

    PerTableLoadState* state_;
    optional_ref<const TabletId> tablet_id_;
  };

  // Get the load for a certain TS: its running and starting replicas, minus the split parents
  // about to be deleted.
  size_t GetLoad(const TabletServerId& ts_uuid) const;
  size_t GetTabletDriveLoad(const TabletServerId& ts_uuid, const TabletId& tablet_id) const;
  size_t GetPossiblyTransientLoad(const TabletServerId& ts_uuid) const;

  // Get the load for a certain TS.
  size_t GetLeaderLoad(const TabletServerId& ts_uuid) const;

  // The entry of a running tablet. Adds the tablet to num_running_tablets_ once.
  CBTabletMetadata& AddRunningTablet(const TabletId& tablet_id);
  // Erases the entry of a tablet that stopped running or was removed.
  void EraseTablet(const TabletId& tablet_id);
  // Change the entry of the tablet, if the table has one.
  void SetTabletSize(const TabletId& tablet_id, uint64_t size);
  void SetSplitParent(const TabletId& tablet_id, bool is_split_parent);
  // Takes out what the tablet gave to tablets_on_dead_ts_ and to the tablet server entries
  // before, and puts in `replica_state`.
  void SetTabletReplicaState(const TabletId& tablet_id, CBTabletReplicaState replica_state);
  // The steps of AnalyzeTablets for the pending tasks of the table: the two checks below, and
  // tablets_added_ for a pending add. Only for a tablet that is still in the table.
  Status ApplyPendingTasks();
  // The steps of AnalyzeTablets for a pending task. The sets of the tablet servers already
  // have the pending tasks; these set the fields that a run fills.
  Status ApplyPendingRemove(const TabletId& tablet_id, const TabletServerId& from_ts);
  Status ApplyPendingStepDown(const TabletId& tablet_id, const TabletServerId& to_ts);
  // The zone or the storage tiers of the tablet server changed, or it was removed.
  void TabletServerChanged(const TabletServerId& ts_uuid);
  // The blacklisted tablet servers changed.
  void BlacklistChanged();
  // UpdateTabletReplicaCounts for every tablet. For a new placement of the table, or a new
  // FLAGS_replication_factor.
  void UpdateAllTabletReplicaCounts();
  // The master replaced its tablet servers.
  void ClearTabletServers();
  void SetLeaderStepDownFailure(
      const TabletId& tablet_id, const TabletServerId& ts_uuid, MonoTime failure_time);
  // Erases the failure if it is still the one of `failure_time`.
  void EraseLeaderStepDownFailure(
      const TabletId& tablet_id, const TabletServerId& ts_uuid, MonoTime failure_time);
  void UpdateAverageTabletSize();
  // Changes the descriptor in the entry of the tablet server, if the table has one.
  void SetTsDescriptor(const TSDescriptorPtr& ts_desc);

  // per_ts_meta_ has an entry only for a tablet server that has something of this table.
  // Adds the entry of a tablet server that got a replica of a tablet of this table.
  void AddTabletServerEntry(const TabletServerId& ts_uuid);
  // The entry of `ts_uuid`, or an empty one.
  const CBTabletServerMetadata& TsMeta(const TabletServerId& ts_uuid) const;
  // The descriptor of `ts_uuid`, null when the master does not know it.
  const TSDescriptorPtr& TsDesc(const TabletServerId& ts_uuid) const;

  bool IsTsInLivePlacement(const TSDescriptorPtr& ts_desc) {
    return ts_desc->placement_uuid() == options_->live_placement_uuid;
  }

  // Whether the tserver belongs to the placement this run balances: the live placement for a
  // live run, the run's read replica placement otherwise.
  bool IsTsInRunPlacement(const TSDescriptorPtr& ts_desc) {
    if (options_->type == ReplicaType::kLive) {
      return IsTsInLivePlacement(ts_desc);
    }
    return !IsTsInLivePlacement(ts_desc) && ts_desc->placement_uuid() == options_->placement_uuid;
  }

  // Whether the replica is outside the placement this run balances (or its tserver is gone).
  bool ShouldSkipReplica(const TabletReplica& replica);

  // Called when a run analyzes the table. Returns an error when a tablet of the table has a
  // replica that stops the run for this table, and sets the activity flags of the run. Reads
  // only what SetTabletReplicaState keeps.
  Status CheckTablets();

  // The cluster of this state. sorted_load_ holds only tablet servers of this cluster.
  void SetCluster(
      ReplicaType type, const std::string& placement_uuid,
      const std::string& live_placement_uuid);
  // Puts the tablet server into sorted_load_ or takes it out: it is in when it is live with a
  // full tablet report, in the cluster of this state and not in ts_outside_placement_.
  void UpdateSortedLoadMember(const TabletServerId& ts_uuid);
  // Moves the tablet server to its position in sorted_load_ after a change of one of its loads.
  void UpdateSortedLoad(const TabletServerId& ts_uuid);
  // Puts the tablet server into the set of its priority in sorted_leader_load_, or takes it
  // out: it is in when it is in sorted_load_ of the live cluster, not blacklisted and not in
  // quiet_tservers_. The priority follows the leader blacklist and affinitized_zones_.
  void UpdateSortedLeaderLoadMember(const TabletServerId& ts_uuid);
  // Moves the tablet server to its position in its set of sorted_leader_load_ after a change of
  // one of its leader loads.
  void UpdateSortedLeaderLoad(const TabletServerId& ts_uuid);
  // affinitized_zones_ was set. Changes the priorities when the zones are other ones.
  void AffinitizedZonesChanged();

  void SetInitialized() {
    DCHECK(!initialized_);
    initialized_ = true;
  }

  void SetNotInitialized() {
    initialized_ = false;
  }

  // Checks whether a replica of tablet_id can be added to to_ts. from_ts is the tserver the
  // replica is moving from, or empty if this add has no source. Placement block maximums are
  // enforced here, with one exemption: if from_ts is in the same placement block as to_ts, the
  // move is allowed even if the block is at its maximum, since the remove that follows restores
  // the block to its cap (this keeps e.g. blacklist-driven same-block moves from deadlocking).
  // The exemption does not apply to under-replicated tablets, as no remove follows the add.
  // Callers must pass from_ts explicitly (empty if none) to make that decision conscious.
  Result<bool> CanAddTabletToTabletServer(
      const TabletId& tablet_id, const TabletServerId& to_ts, const TabletServerId& from_ts);
  // CanAddTabletToTabletServer says no for every tablet: the checks of it that do not look at
  // the tablet.
  bool RefusesAllTablets(const TabletServerId& to_ts);

  // Whether a candidate in 'to_block' (its placement block from GetValidPlacement; ignored when
  // placement_ has no blocks) must have placement_'s storage tier: true with tiered storage on
  // when some non-blacklisted tserver of this run's placement that can serve that block has
  // registered the tier. Otherwise the tier is not enforced there, so it never blocks repair
  // into a block without it or a drain of the last tservers that had it. Liveness is ignored on
  // purpose: a tier tserver missing a few heartbeats must not let replicas land on the wrong
  // disk. Computed once per block (or once per placement) per run.
  bool IsStorageTierEnforced(const std::optional<CloudInfoPB>& to_block);

  // Sets placement_ and the values that depend on placement_ alone. With num_replicas_from_flag
  // the number of replicas of the table is FLAGS_replication_factor.
  void SetPlacement(const PlacementInfoPB& placement, bool num_replicas_from_flag);

  // The number of replicas of a tablet of this table.
  int32_t num_replicas() const;

  // Effective maximum number of replicas for the placement block matching cloud_info (as returned
  // by GetValidPlacement). Blocks without an explicit maximum are bounded by num_replicas.
  size_t PlacementBlockMaxReplicas(const CloudInfoPB& cloud_info) const;

  // For a TS specified by ts_uuid, this function checks if there is a placement
  // block in placement_info where this TS can be placed. If there doesn't exist
  // any, it returns std::nullopt. On the other hand if there is a placement block
  // that satisfies the criteria then it returns the cloud info of that block.
  // If there wasn't any placement information passed in placement_info then
  // it returns the cloud info of the TS itself.
  // The answer is looked up once for each tablet server and kept in ts_valid_placement_.
  const std::optional<CloudInfoPB>& GetValidPlacement(const TabletServerId& ts_uuid);

  Result<bool> CanSelectWrongPlacementReplicaToMove(
    const TabletId& tablet_id, TabletServerId* out_from_ts, TabletServerId* out_to_ts);

  Status AddReplica(const TabletId& tablet_id, const TabletServerId& to_ts);

  Status RemoveReplica(const TabletId& tablet_id, const TabletServerId& from_ts);

  Status MoveLeader(const TabletId& tablet_id,
                    const TabletServerId& from_ts,
                    const TabletServerId& to_ts = "",
                    const TabletServerId& to_ts_path = "");

  int AdjustLeaderBalanceThreshold(int zone_set_size);

  Status RemoveRunningTablet(const TabletId& tablet_id, const TabletServerId& ts_uuid);

  Status AddStartingTablet(const TabletId& tablet_id, const TabletServerId& ts_uuid);

  Status AddLeaderTablet(const TabletId& tablet_id,
                         const TabletServerId& ts_uuid,
                         const std::string& ts_path);

  Status RemoveLeaderTablet(const TabletId& tablet_id, const TabletServerId& ts_uuid);


  std::string ToString() const {
    std::stringstream out;
    out << "{ ";
    if (VLOG_IS_ON(3)) {
      out << "per_tablet_meta: [";
      for (const auto& tablet_meta : per_tablet_meta_) {
        out << " " + tablet_meta.first + ": " + tablet_meta.second.ToString();
      }
      out << "], ";
    }
    out << "per_ts_meta: [";
    for (const auto& ts_meta : per_ts_meta_) {
      out << " " + ts_meta.first + ": " + ts_meta.second.ToString();
    }
    out << " ], ";

    out << Format("placement: $0, ", placement_.ShortDebugString());
    out << Format("total_running: $0, ", total_running_);
    out << Format("total_starting: $0, ", total_starting_);
    out << Format("sorted_load: $0, ", sorted_load_);
    out << Format("tablets_missing_replicas: $0, ", tablets_missing_replicas_);
    out << Format("tablets_over_replicated: $0, ", tablets_over_replicated_);
    out << Format("tablets_wrong_placement: $0, ", tablets_wrong_placement_);
    out << Format("tablets_with_badly_placed_leaders: $0, ", tablets_with_badly_placed_leaders_);
    out << Format("tablets_added: $0, ", tablets_added_);
    out << Format("sorted_leader_load: $0, ", sorted_leader_load_);
    out << Format("allow_only_leader_balancing: $0, ", allow_only_leader_balancing_);

    out << "affinitized_zones: [";
    for (size_t i = 0; i < affinitized_zones_.size(); ++i) {
      out << "priority " << i << ": [";
      for (const auto& zone : affinitized_zones_[i]) {
        out << zone.ShortDebugString() << ", ";
      }
      out << "], ";
    }
    out << " ] }";
    out << ", num_running_tablets: " << num_running_tablets_;
    out << ", num_split_parents: " << num_split_parents_;
    out << ", average_tablet_size: " << average_tablet_size_;
    return out.str();
  }

  // PerTableLoadState member fields

  // Map from tablet ids to the metadata we store for each.
  std::unordered_map<TabletId, CBTabletMetadata> per_tablet_meta_;

  // Map from tablet server ids to the metadata we store for each.
  std::unordered_map<TabletServerId, CBTabletServerMetadata> per_ts_meta_;

  // Placement information for this table. This will be used for both
  // determining over-replication, by checking num_replicas, but also for az awareness, by keeping
  // track of the placement block policies between cluster and table level.
  PlacementInfoPB placement_;

  // The replication info of the table has a read replica placement. Set with placement_, by
  // the events that can change the replication info of the table.
  bool has_read_replica_placement_ = true;

  // placement_ has no number of replicas and the table uses FLAGS_replication_factor. The flag
  // can change at runtime, so num_replicas() reads it each time.
  bool num_replicas_from_flag_ = false;

  // Cache for IsStorageTierEnforced, per block.
  std::unordered_map<CloudInfoPB, bool, cloud_hash, cloud_equal_to> storage_tier_enforced_by_block_;

  // Effective maximum replicas per placement block of placement_, see SetPlacement. With
  // num_replicas_from_flag_ it has no entry for a block without an explicit maximum.
  std::unordered_map<CloudInfoPB, size_t, cloud_hash, cloud_equal_to>
      placement_block_max_replicas_;

  // Total number of running tablet replicas in the cluster.
  int total_running_ = 0;

  // Total number of tablet replicas being started across the cluster.
  int total_starting_ = 0;

  // The tablet servers that the placement of the table allows, and those outside it that have a
  // replica of a running tablet of the table, sorted ascending by load. Not all live tablet
  // servers: one outside the placement that has only a pending add, or only replicas of tablets
  // that are not running, is not here.
  // No run builds or sorts it: UpdateSortedLoadMember keeps the members and UpdateSortedLoad the
  // order, at each change.
  SortedLoad sorted_load_;

  // Set of tablet ids that have been determined to have missing replicas. This can mean they are
  // generically under-replicated (2 replicas active, but 3 configured), or missing replicas in
  // certain placements (3 replicas active out of 3 configured, but no replicas in one of the AZs
  // listed in the placement blocks).
  std::set<TabletId> tablets_missing_replicas_;

  // Set of tablet ids that have been temporarily over-replicated. This is used to pick tablets
  // to potentially bring back down to their proper configured size, if there are more running than
  // expected.
  std::set<TabletId> tablets_over_replicated_;

  // Tablets with a placement block above its maximum that, at analysis time, are neither missing
  // replicas nor over-replicated, so the maximum violation is repaired by an add-before-remove
  // move (HandleAddIfOverMaxPlacement). Missing replicas and over-replication are handled first by
  // their own paths, and the removal path steers over-replicated removals to the offending block.
  // Membership is not updated as adds happen within a run; tablets_added_ guards re-handling.
  std::set<TabletId> tablets_over_max_placements_;

  // Set of tablet ids that have been determined to have replicas in incorrect placements.
  std::set<TabletId> tablets_wrong_placement_;

  // Set of tablet ids that have leaders in leader blacklisted placements.
  std::set<TabletId> tablets_with_badly_placed_leaders_;

  // List of tablet ids that have been added to a new tablet server.
  std::set<TabletId> tablets_added_;

  // Table server ids that are eligible for leader placement.
  // Holds only tablet servers that are in sorted_load_.
  // The outer list is sorted by descending priority (value 1 is highest priority).
  // The inner list servers are sorted by ascending leader load.
  // Blacklisted servers are considered to have least priority and maximum load.
  // Ex: Say we have the following servers:
  // A: 3 leaders, priority 1
  // B: 2 leaders, priority 1
  // C: 5 leaders, priority 2
  // D: 4 leaders, No priority
  // E: 3 leaders, No priority
  // F: 1 leaders, No priority, leader blacklist
  // We will populate in the following manner:
  // [[B,A] [C],[E,D,F]]
  // And if B was also leader blacklisted:
  // [[A] [C],[E,D,B,F]]
  // If affinitized leaders is not enabled, all servers are treated as priority 1.
  // No run builds or sorts it: UpdateSortedLeaderLoadMember keeps the members and
  // UpdateSortedLeaderLoad the order, at each change. The last set is never empty.
  std::vector<SortedLeaderLoad> sorted_leader_load_;

  std::unordered_map<TableId, TabletToTabletServerMap> pending_add_replica_tasks_;
  std::unordered_map<TableId, TabletToTabletServerMap> pending_remove_replica_tasks_;
  std::unordered_map<TableId, TabletToTabletServerMap> pending_stepdown_leader_tasks_;
  // Tiered storage: AlterTabletTier tasks of this table still pending, plus the ones sent this
  // run, so a replica is told once. A task completes on the tserver's reply; from then until the
  // replica's next report the balancer's own record of the send
  // (ClusterLoadBalancer::tier_migrations_awaiting_report_) stands in for it.
  TabletToTabletServersMap pending_tier_migration_tasks_;

  // The knobs we use for tweaking the flow of the algorithm.
  Options* options_;

  // Pointer to the cluster global state so that it can be updated when operations like add or
  // remove are executed.
  GlobalLoadState* global_state_;

  // Allow only leader balancing for this table: tablets_on_dead_ts_ is not empty.
  // Changes only in SetTabletReplicaState and EraseTablet.
  bool allow_only_leader_balancing_ = false;
  // The running tablets with a replica on a tablet server of GlobalLoadState::dead_tservers_
  // that is in the placement of the cluster.
  std::unordered_set<TabletId> tablets_on_dead_ts_;
  // The running tablets with CBTabletReplicaState::unknown_ts, tier_migration_in_progress, a
  // replica that is not consensus ready (starting_on), and replica_error.
  std::unordered_set<TabletId> tablets_on_unknown_ts_;
  std::unordered_set<TabletId> tablets_with_tier_migration_;
  std::unordered_set<TabletId> tablets_with_starting_replica_;
  std::unordered_set<TabletId> tablets_with_replica_error_;
  // What each tablet gave to the tablet server entries (SetTabletReplicaState).
  std::unordered_map<TabletId, CBTabletReplicaState> tablet_replica_states_;
  // Takes the tablet out of the sets of the tablet server.
  void TakeOutOfTsSets(const TabletServerId& ts_uuid, const TabletId& tablet_id);
  // Sets the fields of the tablet entry that follow from its replicas and pending tasks, and
  // split_parent_tablets of its tablet servers, from tablet_replica_states_.
  void UpdateTabletReplicaCounts(const TabletId& tablet_id);

  // List of availability zones for affinitized leaders. Empty for a transaction status table
  // without FLAGS_transaction_tables_use_preferred_zones.
  std::vector<AffinitizedZonesSet> affinitized_zones_;

  // Changes only in AddRunningTablet and EraseTablet.
  int num_running_tablets_ = 0;

  // Running split parents about to be deleted, which are left out of the load (see
  // CBTabletServerMetadata::split_parent_tablets). Included in num_running_tablets_.
  // Changes only in AddRunningTablet, SetSplitParent and EraseTablet.
  int num_split_parents_ = 0;

  // Sum of CBTabletMetadata::size of the running tablets, and their average size.
  // Change only in AddRunningTablet, SetTabletSize and EraseTablet.
  uint64_t total_tablet_size_ = 0;
  uint64_t average_tablet_size_ = 0;

  // A run leaves this table out.
  bool skipped() const;
  // The events of the table and of the tablespaces say so (ClusterLoadBalancer::UpdateTableSkip).
  void SetSkippedByEvents(bool skipped);
  // The current run found a problem. The next run clears it.
  void SetSkippedByRun(bool skipped);
  // For a table with no read replica placement in a read replica cluster: the current run found
  // a replica of the table in the cluster. The next run clears it.
  void SetHasReplicasThisRun(bool has_replicas);
  void SetHasReadReplicaPlacement(bool has_placement);
  bool skipped_by_run() const { return skipped_by_run_; }

  // Gives the table state the sets of its cluster. It keeps its entries in them from here.
  void SetClusterSets(ClusterTableSets* cluster_sets);
  // tablets_missing_replicas_ changed.
  void MissingReplicasChanged();
  // An input of the metrics of the table changed.
  void MetricsChanged();
  // tablets_added_ got a tablet.
  void RunDataChanged();
  // What the table adds to ClusterTableSets::metrics now.
  TableRunMetrics counted_metrics_;

  // The result of ClusterLoadBalancer::EstimateTableLoadDifference for this table. Empty after a
  // change of one of its inputs: the tablet servers of sorted_load_ and their loads of this
  // table, the blacklist, the placement, the number of tablets. A run fills it again.
  std::optional<Result<size_t>> load_estimate_;

 private:
  // False only while a run applies the pending add tasks of the table (CountPendingTasks):
  // the queue's processing thread already counted them.
  bool initialized_ = true;

  bool skipped_by_events_ = false;
  bool skipped_by_run_ = false;
  bool has_replicas_this_run_ = false;
  ClusterTableSets* cluster_sets_ = nullptr;
  // One of the sets that CheckTablets reads changed.
  void CheckSetsChanged();
  void ResetLoadEstimate();

  std::unordered_map<TabletServerId, std::optional<CloudInfoPB>> ts_valid_placement_;
  // The entry of `ts_uuid`, added when it is missing. Null when the master does not know it.
  CBTabletServerMetadata* GetOrAddTsMeta(const TabletServerId& ts_uuid);
  void EraseTsMetaIfEmpty(const TabletServerId& ts_uuid);

  // The position of each tablet server of sorted_load_.
  std::unordered_map<TabletServerId, SortedLoad::iterator> sorted_load_pos_;
  // The set and the position of each tablet server of sorted_leader_load_. A set that moves in
  // memory keeps its nodes, so the positions stay valid when the vector grows.
  struct SortedLeaderLoadPos {
    size_t priority;
    SortedLeaderLoad::iterator it;
  };
  std::unordered_map<TabletServerId, SortedLeaderLoadPos> sorted_leader_load_pos_;
  // The zones of the last AffinitizedZonesChanged.
  std::optional<std::string> last_affinitized_zones_;
  void ClearSortedLoad();
  // Sets sorted_path_load_by_tablets_count and sorted_path_load_by_leader_count of the tablet
  // server.
  void UpdateSortedPathLoad(const TabletServerId& ts_uuid);
  // See SetCluster.
  bool cluster_set_ = false;
  ReplicaType cluster_type_ = ReplicaType::kLive;
  std::string cluster_placement_uuid_;
  std::string cluster_live_placement_uuid_;
  // Tablet servers that no placement block of the table matches and that have no replica of
  // the table. They are not in the lists. Kept across runs.
  std::unordered_set<TabletServerId> ts_outside_placement_;
  // The number of replicas of the table on each tablet server of the cluster.
  std::unordered_map<TabletServerId, int> ts_replica_counts_;
  // Puts the tablet server into ts_outside_placement_ or takes it out.
  void UpdateTsOutsidePlacement(const TabletServerId& ts_uuid);
  // The placement of the last SetPlacement, serialized.
  std::optional<std::string> last_placement_;
  const std::string uninitialized_ts_meta_format_msg_ =
      "Found uninitialized ts_meta: ts_uuid: $0, table_uuid: $1";

  DISALLOW_COPY_AND_ASSIGN(PerTableLoadState);
}; // PerTableLoadState

// Valid tservers should not include blacklisted tservers. Disk space is not considered, so the
// distribution returned here is not necessarily one the cluster balancer is able to reach.
using TsTableLoadMap = std::unordered_map<TabletServerId, size_t>;
Result<TsTableLoadMap> CalculateOptimalLoadDistribution(
    const TSDescriptorVector& valid_tservers, const PlacementInfoPB& placement_info,
    const TsTableLoadMap& current_loads, size_t num_tablets);
size_t CalculateTableLoadDifference(
    const TsTableLoadMap& current_loads, const TsTableLoadMap& goal_loads);

} // namespace master
} // namespace yb
