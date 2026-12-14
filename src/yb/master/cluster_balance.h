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

#include <atomic>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <boost/circular_buffer.hpp>

#include "yb/master/catalog_manager.h"
#include "yb/master/master_fwd.h"
#include "yb/master/cluster_balance_util.h"
#include "yb/master/cluster_balance_activity_info.h"
#include "yb/master/cluster_balancer_queue.h"
#include "yb/master/ts_descriptor.h"
#include "yb/master/ysql_tablespace_manager.h"

#include "yb/util/random.h"

DECLARE_int32(load_balancer_max_concurrent_tablet_remote_bootstraps);
DECLARE_int32(load_balancer_max_over_replicated_tablets);
DECLARE_int32(load_balancer_max_concurrent_adds);
DECLARE_int32(load_balancer_max_concurrent_moves);
DECLARE_int32(load_balancer_max_concurrent_removals);

YB_STRONGLY_TYPED_BOOL(StepdownIfLeader);

namespace yb {
namespace master {

//  This class keeps state with regards to the full cluster load of tablets on tablet servers. We
//  count a tablet towards a tablet server's load if it is either RUNNING, or is in the process of
//  starting up, hence NOT_STARTED or BOOTSTRAPPING.
//
//  This class also keeps state for the process of balancing load, which is done by temporarily
//  enlarging the replica set for a tablet by adding a new peer on a less loaded TS, and
//  subsequently removing a peer that is more loaded.
//
//  The policy for balancing the relicas involves a two step process:
//  1) Add replicas to tablet peer groups, if required, potentially leading to temporary
//  over-replication.
//  1.1) If any tablet has less replicas than the configured RF, or if there is any placement block
//  with fewer replicas than the specified minimum in that placement, we will try to add replicas,
//  so as to reach the client requirements.
//  1.2) If any tablet has replicas placed on tablet servers that do not conform to the specified
//  placement, then we should remove these. However, we never want to under-replicate a whole peer
//  group, or any individual placement block, so we will first add a new replica that will allow
//  the invalid ones to be removed.
//  1.3) If we have no placement related issues, then we just want try to equalize load
//  distribution across the cluster, while still maintaining the placement requirements.
//  2) Remove replicas from tablet peer groups if they are either over-replicated, or placed on
//  tablet servers they shouldn't be.
//  2.1) If we have replicas living on tablet servers where they should not, due to placement
//  constraints, or tablet servers being blacklisted, we try to remove those replicas with high
//  priority, but naturally, only if removing said replica does not lead to under-replication.
//  2.2) If we have no placement related issues, then we just try to shrink back any temporarily
//  over-replicated tablet peer groups, while still conforming to the placement requirements.
//
//  This class also balances the leaders on tablet servers, starting from the server with the most
//  leaders and moving some leaders to the servers with less to achieve an even distribution. If
//  a threshold is set in the configuration, the balancer will just keep the numbers of leaders
//  on each server below it instead of maintaining an even distribution.
class ClusterLoadBalancer {
 public:
  explicit ClusterLoadBalancer(CatalogManager* cm);
  virtual ~ClusterLoadBalancer();

  void InitMetrics();

  // Executes one run of the cluster balancing algorithm. This currently does not persist any state,
  // so it needs to scan the in-memory tablet and TS data in the CatalogManager on every run and
  // create a new PerTableLoadState object.
  // Runs the cluster balancer for the cluster `placement_uuid`.
  void RunClusterBalancerWithOptions(const std::string& placement_uuid)
      REQUIRES(shared_state_mutex_);

  // Runs the cluster balancer once for the live and all read only clusters, in order
  // of the cluster config. Uses the shared state as it is.
  void RunClusterBalancerPass(const LeaderEpoch& epoch);

  // For tests: waits until the shared state has every change made before the call, then runs
  // RunClusterBalancerPass.
  void RunClusterBalancer(const LeaderEpoch& epoch);

  // Sets whether to enable or disable the cluster balancer, on demand.
  void SetLoadBalancerEnabled(bool is_enabled) { is_enabled_ = is_enabled; }

  // Applies one change to the shared state. Only the processing thread of the cluster balancer
  // queue calls this.
  void ApplyQueueItem(const ClusterBalancerItem& item) EXCLUDES(shared_state_mutex_);

  // Tiered storage, tests only: age every awaiting-report entry past the task deadline.
  void TEST_ExpireTierMigrationsAwaitingReport();

  // Tests only: true when the balancer counts the tserver as dead.
  Result<bool> TEST_IsTServerDead(const TabletServerId& ts_uuid) const;

  // Tests only: true when the tserver's last heartbeat is too old for it to get leaders.
  Result<bool> TEST_IsTServerQuiet(const TabletServerId& ts_uuid) const;

  bool IsLoadBalancerEnabled() const;

  bool CanBalanceGlobalLoad() const;

  // Minimum global load variance between two tservers for a global tablet move. Widened by the
  // tablets missing from the global counts because their table was skipped this run. Global leader
  // moves do not use this, they keep kMinLoadVarianceToBalance.
  double MinGlobalLoadVarianceToBalance() const;

  void ReportMetrics();

  MonoTime LastRunTime() const;

  Status IsIdle() const;
  ClusterBalancerActivityInfo GetLatestActivityInfo() const;

  const ClusterBalancerActivityBuffer& TEST_activity_buffer() const { return activity_buffer_; }

  // Returns the TableInfo of all the tables for whom cluster balancing is being skipped.
  // As of today, this constitutes all the system tables, colocated user tables
  // and tables which have been marked as DELETING OR DELETED.
  // N.B. Currently this function is only used in test code. If using in production be mindful
  // that this function will not return colocated user tables as those are pre-filtered by the
  // table API the cluster balancer uses.
  std::vector<scoped_refptr<TableInfo>> GetAllTablesClusterBalancerSkipped();

  // Return the replication info for 'table'.
  virtual ReplicationInfoPB GetTableReplicationInfo(const TableInfoPtr& table) const;

  //
  // Catalog manager indirection methods.
  //
 protected:
  //
  // Indirection methods to CatalogManager that we override in the subclasses (or testing).
  //

  // Prepares global_state_ for a pass. The balancer keeps the state, which the queue's processing
  // thread keeps up to date, and clears only the data of one pass. The mocked balancer makes a new
  // state.
  virtual void PrepareGlobalStateForPass(bool initialize_ts_descs);

  virtual std::optional<std::reference_wrapper<const TabletInfoPtr>> GetTabletInfo(
      const TabletId& id) const;

  // Should skip cluster balancing of this table?
  bool SkipLoadBalancing(const TableInfo& table) const;

  // Increment the provided variables by the number of pending tasks that were found. Do not call
  // more than once for the same table because it also modifies the internal state.
  Status CountPendingTasks(
      const TableInfoPtr& table,
      int* pending_add_replica_tasks,
      int* pending_remove_replica_tasks,
      int* pending_stepdown_leader_tasks);

  // The real balancer keeps the task maps up to date and only tracks the pending tasks of the
  // table here. The mocked balancer fills the maps.
  virtual void GetPendingTasks(const TableInfoPtr& table,
                               TabletToTabletServerMap* add_replica_tasks,
                               TabletToTabletServerMap* remove_replica_tasks,
                               TabletToTabletServerMap* stepdown_leader_tasks,
                               TabletToTabletServersMap* tier_migration_tasks);

  // Issue the calls to CatalogManager to change the config for this particular tablet.
  virtual Status SendAddReplica(
      const TabletInfoPtr& tablet, const TabletServerId& ts_uuid, const std::string& reason);
  virtual Status SendRemoveReplica(
      const TabletInfoPtr& tablet, const TabletServerId& ts_uuid, const std::string& reason);
  // If new_leader_ts_uuid is empty, a server will be picked by random to be the new leader.
  virtual Status SendMoveLeader(
      const TabletInfoPtr& tablet, const TabletServerId& ts_uuid,
      bool also_remove_replica, const std::string& reason,
      const TabletServerId& new_leader_ts_uuid = "");
  // Tiered storage: tell the replica of 'tablet' on 'ts_uuid' to move its SSTs to 'target_tier'.
  virtual Status SendAlterTabletTier(
      const TabletInfoPtr& tablet, const TabletServerId& ts_uuid, const std::string& target_tier,
      const std::string& reason);

  // If type_ is live, return PRE_VOTER, otherwise, return PRE_OBSERVER.
  consensus::PeerMemberType GetDefaultMemberType();

  //
  // Higher level methods and members.
  //

  // Resets the pointer state_ to point to the correct table's state.
  virtual void ResetTableStatePtr(const TableId& table_id, Options* options = nullptr);

  // Goes over the tablet_map_ and the set of live TSDescriptors to compute the load distribution
  // across the tablets for the given table. Returns an OK status if the method succeeded or an
  // error if there are transient errors in updating the internal state.
  Status AnalyzeTablets(const TableInfoPtr& table);

  // Finds all under-replicated tablets and processes them in order of priority.
  void ProcessUnderReplicatedTablets(
      int& remaining_adds, bool& task_added, TabletId& out_tablet_id, TabletServerId& out_to_ts);

  // Processes any required replica additions, as part of moving load from a highly loaded TS to
  // one that is less loaded.
  //
  // Returns true if a move was actually made.
  Result<bool> HandleAddReplicas(
      TabletId* out_tablet_id, TabletServerId* out_from_ts, TabletServerId* out_to_ts);

  // Tiered storage: sends one AlterTabletTier to a replica of this table whose tablespace asks
  // for another tier than the replica targets. Bounded by the in-flight caps. A replica whose
  // migration the tserver gave up on (FAILED) is logged and left alone, and a split parent about
  // to be deleted is skipped. Returns true if one was sent.
  Result<bool> HandleTierMigrations(TabletId* out_tablet_id, TabletServerId* out_ts_uuid);

  // Tiered storage: drops the awaiting-report entries no table's tier step visited this run.
  void PruneTierMigrationsAwaitingReport();

  // Processes any required replica removals, as part of having added an extra replica to a
  // tablet's set of peers, which caused its quorum to be larger than the configured number.
  //
  // Returns true if a move was actually made.
  Result<bool> HandleRemoveReplicas(TabletId* out_tablet_id, TabletServerId* out_from_ts);

  // Methods for load preparation, called by ClusterLoadBalancer while analyzing tablets and
  // building the initial state.

  // If a tablet is under-replicated, or has certain placements that have less than the minimum
  // required number of replicas, we need to add extra tablets to its peer set.
  // Takes in a specific tablet id which we will try to fix.
  //
  // Returns true if a move was actually made.
  Result<bool> HandleAddIfMissingPlacement(const TabletId& tablet_id, TabletServerId* out_to_ts);

  // If we find a tablet with peers that violate the placement information, we want to move load
  // away from the invalid placement peers, to new peers that are valid. To ensure we do not
  // under-replicate a tablet, we first find the tablet server to add load to, essentially
  // over-replicating the tablet temporarily.
  //
  // Returns true if a move was actually made.
  Result<bool> HandleAddIfWrongPlacement(
      TabletId* out_tablet_id, TabletServerId* out_from_ts, TabletServerId* out_to_ts);

  // Moves a replica from a placement block above its maximum to one with remaining capacity, for
  // tablets that are neither missing replicas nor over-replicated (those are owned by their own
  // paths; see tablets_over_max_placements_). Like HandleAddIfWrongPlacement, this adds the
  // destination replica first, temporarily over-replicating the tablet; the remove path then drops
  // a replica from the offending block. Runs after HandleAddIfWrongPlacement (draining blacklisted
  // or wrongly-placed servers unblocks node decommissioning) and before normal load balancing.
  Result<bool> HandleAddIfOverMaxPlacement(
      TabletId* out_tablet_id, TabletServerId* out_from_ts, TabletServerId* out_to_ts);

  // If we find a tablet with peers that violate the placement information, we first over-replicate
  // the peer group, in the add portion of the algorithm. We then eventually remove extra replicas
  // on the remove path, here.
  //
  // Returns true if a move was actually made.
  Result<bool> HandleRemoveIfWrongPlacement(TabletId* out_tablet_id, TabletServerId* out_from_ts);

  struct LeaderMoveDetails {
    TabletId tablet_id;
    TabletServerId from_ts;
    TabletServerId to_ts;
    std::string to_ts_path;
    std::string reason;
    // Whether to also remove the replica after stepping down the leader.
    bool also_remove_replica = false;
  };
  // Move leaders load from a lower priority to a high priority TServers.
  // This is called before normal leader load balancing which balances load within each priority.
  //
  // Returns true if we could find a leader to rebalance and sets the output parameters.
  // Returns false otherwise. If error is found, returns Status.
  Result<std::optional<LeaderMoveDetails>> GetLeaderToMoveAcrossAffinitizedPriorities();

  // Processes any tablet leaders that are on a highly loaded tablet server and need to be moved.
  //
  // Returns true if a move was actually made.
  Result<bool> HandleLeaderMoves(
      TabletId* out_tablet_id, TabletServerId* out_from_ts, TabletServerId* out_to_ts);

  virtual void GetAllAffinitizedZones(
      const ReplicationInfoPB& replication_info,
      std::vector<AffinitizedZonesSet>* affinitized_zones) const;

  // Go through sorted_leader_load_ one priority at a time and move leaders so as to get an even
  // balance per table and globally.
  //
  // Returns leader if we could find a leader to rebalance and sets the output parameters.
  // Returns std::nullopt otherwise. If error is found, returns Status.
  Result<std::optional<LeaderMoveDetails>> GetLeaderToMoveWithinAffinitizedPriorities();

  // Go through sorted_load_ and figure out which tablet to rebalance and from which TS that is
  // serving it to which other TS.
  //
  // Returns true if we could find a tablet to rebalance and sets the three output parameters.
  // Returns false otherwise.
  Result<bool> GetLoadToMove(
      TabletId* moving_tablet_id, TabletServerId* from_ts, TabletServerId* to_ts);

  Result<std::optional<TabletId>> GetTabletToMove(
      const TabletServerId& from_ts, const TabletServerId& to_ts);
  // `from_ts` has a tablet that passes the checks of GetTabletToMove that do not look at the
  // target tablet server.
  bool HasTabletToMoveFrom(const TabletServerId& from_ts);

  // Issue the change config and modify the in-memory state for adding or moving a replica on the
  // specified tablet server.
  // from_ts may be empty for adds and is only used for logging. The remove replica for moves
  // happens in a later cluster balancer iteration (once the tablet is over-replicated).
  Status AddOrMoveReplica(
      const TabletId& tablet_id, const TabletServerId& from_ts, const TabletServerId& to_ts,
      const std::string& reason);

  // Issue the change config and modify the in-memory state for removing a replica on the specified
  // tablet server.
  Status RemoveReplica(
      const TabletId& tablet_id, const TabletServerId& ts_uuid, const std::string& reason);

  // Select the best leader from the tablet's replicas based on leader affinity / preferred zones.
  // Returns the TabletServerId of the preferred leader, or empty string if no preferred leader
  // could be determined.
  TabletServerId SelectBestLeaderAfterStepdown(
      const TabletId& tablet_id, const TabletServerId& ts_to_exclude);

  // Issue the change config and modify the in-memory state for moving a tablet leader on the
  // specified tablet server to the other specified tablet server.
  Status MoveLeader(const LeaderMoveDetails& move_details);

  // Populates pb with the replication_info in tablet's config at cluster placement_uuid_.
  Status PopulateReplicationInfo(
      const scoped_refptr<TableInfo>& table, const ReplicationInfoPB& replication_info);

  // Sets the placement of table_state from replication_info, for a cluster of this type and
  // placement uuid.
  static void SetPlacement(
      PerTableLoadState* table_state, ReplicaType type, const std::string& placement_uuid,
      const ReplicationInfoPB& replication_info);

  // Sets affinitized_zones_ of the table state.
  void PopulatePreferredZones(
      PerTableLoadState* table_state, const TableInfo& table,
      const ReplicationInfoPB& replication_info) const;

  virtual const PlacementInfoPB& GetLiveClusterPlacementInfo() const;

  //
  // Generic load information methods.
  //

  // Get the total number of extra replicas.
  size_t get_total_over_replication() const;

  size_t get_total_under_replication() const;

  // Convenience methods for getting totals of starting or running tablets.
  size_t get_total_starting_tablets() const;
  int get_total_running_tablets() const;

  size_t get_total_wrong_placement() const;
  size_t get_badly_placed_leaders() const;
  size_t get_total_blacklisted_servers() const;
  size_t get_total_leader_blacklisted_servers() const;

  // Estimates the number of replica adds that would take the current table from its load
  // distribution to the goal one. Only reported through the total_table_load_difference and
  // estimated_data_to_balance_bytes metrics; the algorithm does not use it.
  Result<size_t> EstimateTableLoadDifference() const;

  using PerTableStates = std::unordered_map<TableId, std::unique_ptr<PerTableLoadState>>;

  // One cluster the balancer balances: the live cluster or a read replica cluster.
  struct ClusterState {
    ReplicaType type = ReplicaType::kLive;
    // The options of the current run of the cluster. The table states point to it.
    Options options;
    // Before per_table_states_: a table state takes itself out of the sets when it goes away.
    ClusterTableSets table_sets;
    PerTableStates per_table_states_;
  };

  // The clusters by placement uuid. The queue's processing thread adds and erases the entries.
  std::map<std::string, ClusterState> clusters_ GUARDED_BY(shared_state_mutex_);
  // The cluster of the current run. It points to an entry of clusters_.
  ClusterState* cluster_ = nullptr;

  PerTableStates& per_table_states() { return cluster_->per_table_states_; }

  // The queue's processing thread keeps one state for each primary table in each cluster. A run
  // clears and fills the states of the tables it balances.
  void AddTableState(
      const std::string& placement_uuid, ClusterState* cluster, const TableId& table_id)
      REQUIRES(shared_state_mutex_);
  // Gives the table state the cluster it is in (PerTableLoadState::SetCluster).
  void SetTableStateCluster(
      const std::string& placement_uuid, const ClusterState& cluster,
      PerTableLoadState* table_state) REQUIRES(shared_state_mutex_);
  void UpdateTableStateClusters() REQUIRES(shared_state_mutex_);
  // The tablet server is live or dead now: each table state takes it into sorted_load_ or out.
  void UpdateSortedLoadMember(const TabletServerId& ts_uuid) REQUIRES(shared_state_mutex_);
  void EraseTableState(const TableId& table_id) REQUIRES(shared_state_mutex_);

  // Sets the placement of the table's state in the cluster, if the cluster has one, from
  // queue_tablespace_manager_ and queue_cluster_replication_info_.
  void SetTablePlacement(
      const std::string& placement_uuid, ClusterState* cluster,
      const scoped_refptr<TableInfo>& table) REQUIRES(shared_state_mutex_);

  // The state of the table load in the cluster, as far as this run of the algorithm is concerned.
  // It points to the appropriate object in per_table_states().
  PerTableLoadState* state_ = nullptr;

  std::unique_ptr<GlobalLoadState> global_state_;
  std::unique_ptr<PerRunState> per_run_state_;

  // Adds the tablet server to or removes it from the blacklist sets of the shared state.
  // Returns true if the tablet server went on or off a blacklist.
  bool UpdateSharedBlacklists(const TSDescriptorPtr& ts_desc) REQUIRES(shared_state_mutex_);

  // One function for each ClusterBalancerItemType. ApplyQueueItem calls the function at the index
  // of the item type in kApplyFunctions.
  using ApplyFunction = void (ClusterLoadBalancer::*)(const ClusterBalancerItem& item);
  static const std::array<ApplyFunction, kElementsInClusterBalancerItemType> kApplyFunctions;
  void ApplyTServersReset(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTServerRegistered(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTServerRemoved(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTServerFaultyDriveChanged(const ClusterBalancerItem& item)
      REQUIRES(shared_state_mutex_);
  void ApplyTServerDiskChanged(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyPendingDeleteAdded(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyPendingDeleteCleared(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyBlacklistsChanged(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyDriveAwareChanged(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyBecameLeader(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTabletStateChanged(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTabletRemoved(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  // Sets CBTabletMetadata::is_split_parent of the tablet in the states of its table.
  void UpdateSplitParentFlag(const TabletId& tablet_id) REQUIRES(shared_state_mutex_);
  // The placement uuid of the live cluster.
  std::string LivePlacementUuid() REQUIRES(shared_state_mutex_);
  // The placement that the replicas of a cluster are tested against. `type` and
  // `placement_uuid` come in as the ones of the cluster.
  virtual void GetClusterPlacement(
      ReplicaType* type, std::string* placement_uuid, std::string* live_placement_uuid)
      REQUIRES(shared_state_mutex_);
  // These tablet servers went on or off a blacklist of the global state.
  void BlacklistedTServersChanged(const std::vector<TabletServerId>& ts_uuids)
      REQUIRES(shared_state_mutex_);
  // Set the replica state (PerTableLoadState::SetTabletReplicaState) in the states of the table
  // of: the tablet, the tablets with a replica on the tablet server, on a dead tablet server, on
  // any tablet server.
  void UpdateTabletReplicaState(const TabletId& tablet_id) REQUIRES(shared_state_mutex_);
  void UpdateTabletsOfTServer(const TabletServerId& ts_uuid) REQUIRES(shared_state_mutex_);
  void UpdateTabletsOfDeadTServers() REQUIRES(shared_state_mutex_);
  void UpdateTabletsOfAllTServers() REQUIRES(shared_state_mutex_);
  void ApplyTabletReplicasChanged(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTaskAdded(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTaskRemoved(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTServerDead(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTServerBack(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  // The tablet server is dead or back: updates GlobalLoadState::dead_tservers_, the replica
  // state of the tablets with a replica on it, and the sorted lists.
  void TServerLivenessChanged(const TabletServerId& ts_uuid) REQUIRES(shared_state_mutex_);
  void ApplyTServerQuiet(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTServerNotQuiet(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  // Puts the tablet server into GlobalLoadState::quiet_tservers_ or takes it out. A quiet tablet
  // server is in no sorted_leader_load_.
  void SetTServerQuiet(const TSDescriptorPtr& ts_desc, bool quiet) REQUIRES(shared_state_mutex_);
  void ApplyTabletMapAdded(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTabletMapErased(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTableAdded(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTableErased(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTableStateChanged(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyClusterChanged(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyClusterRemoved(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTablespacesChanged(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyTransactionTablesUsePreferredZonesChanged(const ClusterBalancerItem& item)
      REQUIRES(shared_state_mutex_);
  void ApplyLeaderStepDownFailed(const ClusterBalancerItem& item) REQUIRES(shared_state_mutex_);
  void ApplyLeaderStepDownFailureExpired(const ClusterBalancerItem& item)
      REQUIRES(shared_state_mutex_);
  void ApplyReplicationFactorChanged(const ClusterBalancerItem& item)
      REQUIRES(shared_state_mutex_);

  bool HasSharedTServer(const TabletServerId& ts_uuid) REQUIRES(shared_state_mutex_);

  // The one mutex of the shared state: global_state_ and the two blacklists below. The queue's
  // processing thread holds it to apply an item. A pass holds it from start to end and works on
  // global_state_ directly.
  mutable std::mutex shared_state_mutex_;
  BlacklistPB shared_server_blacklist_ GUARDED_BY(shared_state_mutex_);
  BlacklistPB shared_leader_blacklist_ GUARDED_BY(shared_state_mutex_);

  // The inputs of the placement of a table, from the last kTablespacesChanged and kClusterChanged
  // items. They stay when the master becomes the leader again.
  std::shared_ptr<YsqlTablespaceManager> queue_tablespace_manager_ GUARDED_BY(shared_state_mutex_);
  ReplicationInfoPB queue_cluster_replication_info_ GUARDED_BY(shared_state_mutex_);

  // The catalog manager of the Master that actually has the Tablet and TS state. The object is not
  // managed by this class, but by the Master's unique_ptr.
  CatalogManager* catalog_manager_;

  scoped_refptr<AtomicGauge<int64_t>> is_load_balancing_enabled_metric_;
  scoped_refptr<AtomicGauge<uint32_t>> tablets_in_wrong_placement_metric_;
  scoped_refptr<AtomicGauge<uint32_t>> blacklisted_leaders_metric_;
  scoped_refptr<AtomicGauge<uint32_t>> total_table_load_difference_metric_;
  scoped_refptr<AtomicGauge<uint64_t>> estimated_data_to_balance_bytes_metric_;

  friend class LoadBalancerMockedBase;

 private:
  // Returns true if at least one member in the tablet's configuration is transitioning into a
  // VOTER, but it's not a VOTER yet.
  Result<bool> IsConfigMemberInTransitionMode(const TabletId& tablet_id) const;

  std::string GetSortedLoad() const;
  std::string GetSortedLeaderLoad() const;

  // Report unusual state at the beginning of a cluster balancer run which may prevent it from
  // making moves.
  void ReportUnusualClusterBalancerState() const;

  Result<std::optional<LeaderMoveDetails>> GetLeaderToMove(const SortedLeaderLoad& leader_set);

  void TrackTask(const std::shared_ptr<RetryingRpcTask>& task);

  // Add a task to, or remove it from, the kept task list and the task maps of the table's state in
  // each cluster. The caller holds shared_state_mutex_: a handler of the queue, or the run.
  void AddPendingTask(
      ClusterBalancerTaskType task_type, const TableId& table_id, const TabletId& tablet_id,
      const TabletServerId& ts_uuid,
      const std::shared_ptr<RetryingRpcTask>& task) NO_THREAD_SAFETY_ANALYSIS;
  void RemovePendingTask(
      const TableId& table_id, const RetryingRpcTask* task) NO_THREAD_SAFETY_ANALYSIS;

  struct UnderReplicatedTabletInfo {
    TabletId tablet_id;
    int tablet_count;
    PerTableLoadState* table_state;

    UnderReplicatedTabletInfo(TabletId tablet_id, int tablet_count, PerTableLoadState* table_state)
        : tablet_id(tablet_id), tablet_count(tablet_count), table_state(table_state) {}

    bool operator<(const UnderReplicatedTabletInfo& other) const {
      return (tablet_count < other.tablet_count);
    }
  };

  // Goes over all table states and returns a priority-sorted list of under-replicated tablets.
  std::vector<UnderReplicatedTabletInfo> CollectUnderReplicatedTablets();

  // Checks if we are at our RBS limit. Used by adds to tablets below RF, which skip the
  // overreplicated tablets limit.
  Status CheckRemoteBootstrapLimits();

  // Checks if we are at our RBS or overreplicated tablets limit. Used by any add that
  // over-replicates a tablet.
  Status CanAddReplicas();

  // Random number generator for picking items at random from sets, using ReservoirSample.
  ThreadSafeRandom random_;

  // Controls whether to run the cluster balancing algorithm or not.
  std::atomic<bool> is_enabled_;

  // Circular buffer of cluster balancer activity.
  ClusterBalancerActivityBuffer activity_buffer_;

  // Check if we are able to balance global load. With the current algorithm, we only allow for
  // global load balancing once all tables are themselves balanced.
  // This value is only set to true once ClusterBalancerActivityInfo::CanPerformGlobalMoves()
  // becomes true, and this value is only set to false once we perform a non-global move.
  bool can_perform_global_operations_ = false;

  typedef rw_spinlock LockType;
  mutable LockType mutex_;

  // The tables that a run leaves out, and why: SkipLoadBalancing, or the tablespace information
  // does not have the placement of the table yet. The events of the table and of the tablespaces
  // keep the entries (UpdateTableSkip); a run only reads them.
  enum class TableSkipReason { kSkipLoadBalancing, kNoPlacement };
  std::unordered_map<TableId, TableSkipReason> event_skipped_tables_
      GUARDED_BY(shared_state_mutex_);
  // Sets the entry of the table in event_skipped_tables_, and whether the global loads count
  // the table.
  void UpdateTableSkip(const TableInfoPtr& table) REQUIRES(shared_state_mutex_);
  // Clears the data that the last run left in the table states.
  void ResetRunData() REQUIRES(shared_state_mutex_);
  // The run leaves the table out, with a warning.
  void SkipTableForRun(const TableInfoPtr& table, const std::string& message)
      REQUIRES(shared_state_mutex_);
  // Brings the metrics of the tables of the current cluster up to date and adds them to the
  // metrics of the run.
  void AddClusterMetrics() REQUIRES(shared_state_mutex_);
  void AddTabletsToTableState(
      const std::string& placement_uuid, const ClusterState& cluster,
      PerTableLoadState* table_state) REQUIRES(shared_state_mutex_);

  // The tables the cluster balancer skips (SkipLoadBalancing). The queue's processing thread adds
  // and erases the entries. For components outside the cluster balancer (tests, admin UI).
  std::map<TableId, TableInfoPtr> skipped_tables_ GUARDED_BY(mutex_);

  void UpdatePerRunMetrics();

  LeaderEpoch epoch_;

  // Tiered storage: the AlterTabletTier sends whose replica has not reported the new intent yet,
  // keyed by tablet id and tserver uuid. The task completes on the tserver's reply and the report
  // that carries the target arrives a heartbeat later, so without this record a run in between
  // would see the replica in neither the pending tasks nor its report: not counted against the
  // caps, and told again. An entry is dropped when the replica reports the target sent with its
  // migration IN_PROGRESS, DONE or FAILED, when it is older than the task's own deadline
  // (unresponsive_ts_rpc_timeout_ms: the task gave up and no report is coming, e.g. the tablet
  // was gone), and at the end of a run whose tier step did not visit it. Only the balancer's own
  // thread touches it.
  struct TierMigrationAwaitingReport {
    std::string target_tier;
    TableId table_id;
    MonoTime sent_at;
    uint64_t seen_in_run = 0;
  };
  std::unordered_map<std::string, TierMigrationAwaitingReport> tier_migrations_awaiting_report_;

  // Counts full runs (live placement plus read replicas), for
  // TierMigrationAwaitingReport::seen_in_run.
  uint64_t tier_migration_run_ = 0;

  DISALLOW_COPY_AND_ASSIGN(ClusterLoadBalancer);
};

}  // namespace master
}  // namespace yb
