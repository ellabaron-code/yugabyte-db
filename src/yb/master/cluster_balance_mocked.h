// Copyright (c) YugabyteDB, Inc.

#pragma once

#include "yb/master/cluster_balance.h"
#include "yb/master/cluster_balance_util.h"
#include "yb/master/master_fwd.h"
#include "yb/master/ts_manager.h"

#include "yb/util/flags.h"

DECLARE_bool(load_balancer_drive_aware);
DECLARE_bool(transaction_tables_use_preferred_zones);

namespace yb::master {

class ClusterLoadBalancerMocked : public ClusterLoadBalancer {
 public:
  explicit ClusterLoadBalancerMocked(const TableId& table_id) : ClusterLoadBalancer(nullptr)  {
    const int kHighNumber = 100;
    options_.kMaxConcurrentAdds = kHighNumber;
    options_.kMaxConcurrentRemovals = kHighNumber;
    options_.kAllowLimitStartingTablets = false;
    options_.kAllowLimitOverReplicatedTablets = false;

    ResetKeptState(table_id);
    ResetOptions();
  }

  // Starts from empty kept data, as a new master leader does. There is no queue here: the handlers
  // of the queue get the tablet servers and the blacklists of the test directly.
  void ResetKeptState(const TableId& table_id) NO_THREAD_SAFETY_ANALYSIS {
    state_ = nullptr;
    clusters_.clear();
    cluster_ = &clusters_[""];
    global_state_ = std::make_unique<GlobalLoadState>();
    global_state_->keeps_table_sets_ = true;
    global_state_->check_ts_liveness_ = false;
    ClusterBalancerItem blacklists;
    blacklists.server_blacklist = blacklist_;
    blacklists.leader_blacklist = leader_blacklist_;
    ApplyBlacklistsChanged(blacklists);
    for (const auto& ts_desc : ts_descs_) {
      ClusterBalancerItem item;
      item.ts = ts_desc;
      ApplyTServerRegistered(item);
    }
    AddTableState("", cluster_, table_id);
    ResetTableStatePtr(table_id, nullptr);
  }

  // The handlers of the queue get the tablets and the replicas of the table. The tests have no
  // task objects, so the global state gets the pending tasks without the handlers.
  void ApplyTableData(const TableInfoPtr& table) NO_THREAD_SAFETY_ANALYSIS {
    AddTableState("", cluster_, table->id());
    auto tablets = table->GetTabletsIncludeInactive();
    if (!tablets.ok()) {
      // AnalyzeTablets reports the error.
      return;
    }
    for (const auto& tablet : *tablets) {
      ClusterBalancerItem tablet_state;
      tablet_state.tablet_id = tablet->id();
      tablet_state.table_id = table->id();
      {
        auto lock = tablet->LockForRead();
        tablet_state.tablet_running = lock->is_running();
        tablet_state.tablet_hidden = lock->is_hidden();
        const auto& split_children = lock->pb.split_tablet_ids();
        tablet_state.split_children.assign(split_children.begin(), split_children.end());
      }
      ApplyTabletStateChanged(tablet_state);
      ClusterBalancerItem tablet_replicas;
      tablet_replicas.tablet_id = tablet->id();
      tablet_replicas.replicas = tablet->GetReplicaLocations();
      ApplyTabletReplicasChanged(tablet_replicas);
    }
    for (const auto& [tablet_id, ts_uuid] : pending_add_replica_tasks_) {
      global_state_->SetTabletTask(
          tablet_id, ClusterBalancerTaskType::kAddReplica, ts_uuid, true /* added */);
    }
    for (const auto& [tablet_id, ts_uuid] : pending_remove_replica_tasks_) {
      global_state_->SetTabletTask(
          tablet_id, ClusterBalancerTaskType::kRemoveReplica, ts_uuid, true /* added */);
    }
    for (const auto& [tablet_id, ts_uuid] : pending_stepdown_leader_tasks_) {
      global_state_->SetTabletTask(
          tablet_id, ClusterBalancerTaskType::kStepDownLeader, ts_uuid, true /* added */);
    }
    for (const auto& [tablet_id, ts_uuids] : pending_tier_migration_tasks_) {
      for (const auto& ts_uuid : ts_uuids) {
        global_state_->SetTabletTask(
            tablet_id, ClusterBalancerTaskType::kAlterTabletTier, ts_uuid, true /* added */);
      }
    }
    // The handlers of the task events do this for a real balancer.
    for (const auto& tablet : *tablets) {
      UpdateTabletReplicaState(tablet->id());
    }
  }

  // Overrides for base class functionality to bypass calling CatalogManager.
  void GetAllDescriptors(TSDescriptorVector* ts_descs) const {
    *ts_descs = ts_descs_;
  }

  void PrepareGlobalStateForPass(bool initialize_ts_descs) override {
    global_state_ = std::make_unique<GlobalLoadState>();
    global_state_->drive_aware_ = FLAGS_load_balancer_drive_aware;
    global_state_->transaction_tables_use_preferred_zones_ =
        FLAGS_transaction_tables_use_preferred_zones;
    global_state_->check_ts_liveness_ = false;
    if (initialize_ts_descs) {
      global_state_->SetTsDescs(ts_descs_);
    }
  }

  void GetAllAffinitizedZones(
      const ReplicationInfoPB& replication_info,
      std::vector<AffinitizedZonesSet>* affinitized_zones) const override {
    *affinitized_zones = affinitized_zones_;
  }

  std::optional<std::reference_wrapper<const TabletInfoPtr>> GetTabletInfo(
      const TabletId& id) const override {
    auto it = tablet_map_.find(id);
    if (it == tablet_map_.end()) {
      return std::nullopt;
    }
    return std::cref(it->second);
  }

  ReplicationInfoPB GetTableReplicationInfo(const TableInfoPtr& table) const override {
    return replication_info_;
  }

  const PerTableLoadState* GetTableState(const TableId& table_id) {
    return per_table_states()[table_id].get();
  }

  Status SendAddReplica(
      const TabletInfoPtr& tablet, const TabletServerId& ts_uuid, const std::string& reason)
      override {
    return Status::OK();
  }
  Status SendRemoveReplica(
      const TabletInfoPtr& tablet, const TabletServerId& ts_uuid, const std::string& reason)
      override {
    return Status::OK();
  }
  Status SendMoveLeader(
      const TabletInfoPtr& tablet, const TabletServerId& ts_uuid,
      bool also_remove_replica, const std::string& reason,
      const TabletServerId& new_leader_ts_uuid) override {
    return Status::OK();
  }

  void GetPendingTasks(const TableInfoPtr& table,
                       TabletToTabletServerMap* pending_add_replica_tasks,
                       TabletToTabletServerMap* pending_remove_replica_tasks,
                       TabletToTabletServerMap* pending_stepdown_leader_tasks,
                       TabletToTabletServersMap* pending_tier_migration_tasks) override {
    *pending_add_replica_tasks = pending_add_replica_tasks_;
    *pending_remove_replica_tasks = pending_remove_replica_tasks_;
    *pending_stepdown_leader_tasks = pending_stepdown_leader_tasks_;
    *pending_tier_migration_tasks = pending_tier_migration_tasks_;
  }

  struct TierMigrationSent {
    TabletId tablet_id;
    TabletServerId ts_uuid;
    std::string target_tier;
  };
  Status SendAlterTabletTier(
      const TabletInfoPtr& tablet, const TabletServerId& ts_uuid, const std::string& target_tier,
      const std::string& reason) override {
    tier_migrations_sent_.push_back({tablet->tablet_id(), ts_uuid, target_tier});
    return Status::OK();
  }

  // Every table state has the options of the mock, which the tests change.
  void ResetTableStatePtr(const TableId& table_id, Options* options) override {
    ClusterLoadBalancer::ResetTableStatePtr(table_id, &options_);
  }

  // The mock has one cluster entry. The options of the test give its placement.
  void GetClusterPlacement(
      ReplicaType* type, std::string* placement_uuid,
      std::string* live_placement_uuid) override {
    *type = options_.type;
    *placement_uuid = options_.placement_uuid;
    *live_placement_uuid = options_.live_placement_uuid;
  }

  void SetOptions(ReplicaType type, const std::string& placement_uuid) {
    state_->options_->type = type;
    state_->options_->placement_uuid = placement_uuid;
  }

  void ResetOptions() { SetOptions(ReplicaType::kLive, ""); }

  Options options_;
  TSDescriptorVector ts_descs_;
  std::vector<AffinitizedZonesSet> affinitized_zones_;
  TabletInfoMap tablet_map_;
  TableIndex tables_;
  ReplicationInfoPB replication_info_;
  BlacklistPB blacklist_;
  BlacklistPB leader_blacklist_;
  TabletToTabletServerMap pending_add_replica_tasks_;
  TabletToTabletServerMap pending_remove_replica_tasks_;
  TabletToTabletServerMap pending_stepdown_leader_tasks_;
  TabletToTabletServersMap pending_tier_migration_tasks_;
  std::vector<TierMigrationSent> tier_migrations_sent_;

  friend class TestLoadBalancerEnterprise;
};

} // namespace yb::master
