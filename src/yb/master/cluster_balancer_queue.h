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
#include <atomic>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "yb/gutil/ref_counted.h"

#include "yb/master/catalog_entity_info.pb.h"
#include "yb/master/master_fwd.h"

#include "yb/rpc/rpc_fwd.h"

#include "yb/util/enums.h"
#include "yb/util/lockfree.h"
#include "yb/util/status_fwd.h"

namespace yb {

class Thread;

namespace master {

// One change of the data the cluster balancer works on. The item carries the data of the change.
YB_DEFINE_ENUM(ClusterBalancerItemType,
    // The tablet server map was replaced (loaded from the sys catalog). The loaded tablet servers
    // follow as kTServerRegistered items.
    (kTServersReset)
    // `ts` registered, or registered again.
    (kTServerRegistered)
    // `ts` was removed or replaced.
    (kTServerRemoved)
    // The faulty drive state of `ts` changed.
    (kTServerFaultyDriveChanged)
    // The disk space of `ts` changed to `disk_used_bytes` / `disk_capacity_bytes`.
    (kTServerDiskChanged)
    // A delete of `tablet_id` on `ts_uuid` is pending / is no longer pending.
    (kPendingDeleteAdded)
    (kPendingDeleteCleared)
    // The blacklists of the cluster config changed to `server_blacklist` / `leader_blacklist`.
    (kBlacklistsChanged)
    // FLAGS_load_balancer_drive_aware changed to `flag`.
    (kDriveAwareChanged)
    // This master became the leader and loads the sys catalog: it has no tables and no tablets.
    // The loaded ones follow as kTableAdded, kTabletMapAdded and kTabletStateChanged items.
    (kBecameLeader)
    // The committed state of `tablet_id` of `table_id` changed to `tablet_running`,
    // `tablet_hidden` and `split_children`. The first item for a tablet adds the tablet.
    (kTabletStateChanged)
    // `tablet_id` was removed from its table.
    (kTabletRemoved)
    // The replicas of `tablet_id` changed to `replicas`.
    (kTabletReplicasChanged)
    // A task of `task_type` that the cluster balancer started for `tablet_id` and `ts_uuid` was
    // added to / removed from its table.
    (kTaskAdded)
    (kTaskRemoved)
    // `ts` stopped sending heartbeats and is not live.
    (kTServerDead)
    // `ts` is live again and its full tablet report is complete.
    (kTServerBack)
    // `tablet` was added to / `tablet_id` was erased from the tablet map of the catalog manager.
    (kTabletMapAdded)
    (kTabletMapErased)
    // `table` was added to (or replaced in) / `table_id` was erased from the tables of the
    // catalog manager.
    (kTableAdded)
    (kTableErased)
    // The committed state or the system flag of `table` changed.
    (kTableStateChanged)
    // The cluster `placement_uuid` was added or its placement changed. `flag` is true for the
    // live cluster and false for a read replica cluster. `replication_info` is the new
    // replication info of the cluster config.
    (kClusterChanged)
    // The cluster `placement_uuid` was removed.
    (kClusterRemoved)
    // The catalog manager replaced its tablespace information with `tablespace_manager`.
    (kTablespacesChanged)
    // FLAGS_transaction_tables_use_preferred_zones changed to `flag`.
    (kTransactionTablesUsePreferredZonesChanged)
    // A leader step down of `tablet_id` in favor of `ts_uuid` failed at `failure_time`.
    (kLeaderStepDownFailed)
    // The failure of `failure_time` is older than FLAGS_min_leader_stepdown_retry_interval_ms.
    (kLeaderStepDownFailureExpired)
    // FLAGS_replication_factor changed.
    (kReplicationFactorChanged)
    // `ts` sent no heartbeat for FLAGS_leader_balance_unresponsive_timeout_ms / sent one again.
    (kTServerQuiet)
    (kTServerNotQuiet));

// The tasks of the cluster balancer. `ts_uuid` of the item is the tablet server that gets the
// replica, loses the replica, becomes the leader, or changes the storage tier of its replica.
YB_DEFINE_ENUM(ClusterBalancerTaskType,
    (kAddReplica)(kRemoveReplica)(kStepDownLeader)(kAlterTabletTier));

struct ClusterBalancerItem : public MPSCQueueEntry<ClusterBalancerItem> {
  ClusterBalancerItemType type;
  TSDescriptorPtr ts;
  TabletServerId ts_uuid;
  TabletId tablet_id;
  TabletInfoPtr tablet;
  TableInfoPtr table;
  uint64_t disk_used_bytes = 0;
  uint64_t disk_capacity_bytes = 0;
  BlacklistPB server_blacklist;
  BlacklistPB leader_blacklist;
  bool flag = false;
  TableId table_id;
  std::string placement_uuid;
  bool tablet_running = false;
  bool tablet_hidden = false;
  std::vector<TabletId> split_children;
  std::shared_ptr<const TabletReplicaMap> replicas;
  ClusterBalancerTaskType task_type = ClusterBalancerTaskType::kAddReplica;
  std::shared_ptr<RetryingRpcTask> task;
  ReplicationInfoPB replication_info;
  std::shared_ptr<YsqlTablespaceManager> tablespace_manager;
  MonoTime failure_time;
};

// Receives every change of the data the cluster balancer works on. Any thread adds items; one
// processing thread takes them out in order and applies them.
class ClusterBalancerQueue {
 public:
  using ApplyFn = std::function<void(const ClusterBalancerItem&)>;

  ClusterBalancerQueue();
  ~ClusterBalancerQueue();

  // Start and stop the processing thread. Items added while it is stopped stay in the queue.
  // `scheduler` runs the quiet timers of the tablet servers.
  Status Start(ApplyFn apply, rpc::Scheduler* scheduler);
  void Shutdown();

  void TServersReset();
  void TServerRegistered(const TSDescriptorPtr& ts);
  void TServerRemoved(const TSDescriptorPtr& ts);
  void TServerFaultyDriveChanged(const TSDescriptorPtr& ts);
  void TServerDiskChanged(
      const TSDescriptorPtr& ts, uint64_t disk_used_bytes, uint64_t disk_capacity_bytes);
  void PendingDeleteAdded(const TabletServerId& ts_uuid, const TabletId& tablet_id);
  void PendingDeleteCleared(const TabletServerId& ts_uuid, const TabletId& tablet_id);
  void BlacklistsChanged(const BlacklistPB& server_blacklist, const BlacklistPB& leader_blacklist);
  void DriveAwareChanged(bool drive_aware);
  void BecameLeader();
  void TabletStateChanged(
      const TabletId& tablet_id, const TableId& table_id, bool tablet_running, bool tablet_hidden,
      std::vector<TabletId> split_children);
  void TabletRemoved(const TabletId& tablet_id);
  void TabletReplicasChanged(
      const TabletId& tablet_id, std::shared_ptr<const TabletReplicaMap> replicas);
  void TaskAdded(
      ClusterBalancerTaskType task_type, const TableId& table_id, const TabletId& tablet_id,
      const TabletServerId& ts_uuid, std::shared_ptr<RetryingRpcTask> task);
  void TaskRemoved(
      ClusterBalancerTaskType task_type, const TableId& table_id, const TabletId& tablet_id,
      const TabletServerId& ts_uuid, std::shared_ptr<RetryingRpcTask> task);
  void TServerDead(const TSDescriptorPtr& ts);
  void TServerBack(const TSDescriptorPtr& ts);
  void TabletMapAdded(const TabletInfoPtr& tablet);
  void TabletMapErased(const TabletId& tablet_id);
  void TableAdded(const TableInfoPtr& table);
  void TableErased(const TableId& table_id);
  void TableStateChanged(const TableInfoPtr& table);
  void ClusterChanged(
      const std::string& placement_uuid, bool live, const ReplicationInfoPB& replication_info);
  void ClusterRemoved(const std::string& placement_uuid);
  void TablespacesChanged(const std::shared_ptr<YsqlTablespaceManager>& tablespace_manager);
  void TransactionTablesUsePreferredZonesChanged(bool use_preferred_zones);
  void LeaderStepDownFailed(
      const TabletId& tablet_id, const TabletServerId& ts_uuid, MonoTime failure_time);
  void LeaderStepDownFailureExpired(
      const TabletId& tablet_id, const TabletServerId& ts_uuid, MonoTime failure_time);
  void ReplicationFactorChanged();
  // Called for each heartbeat of `ts`. Starts the quiet timer of the tablet server when it does
  // not run: the timer adds a kTServerQuiet item when the last heartbeat is older than
  // FLAGS_leader_balance_unresponsive_timeout_ms, and stops. The first heartbeat after that adds
  // a kTServerNotQuiet item and starts the timer again.
  void TServerHeartbeat(const TSDescriptorPtr& ts);
  // Sends one item for each cluster that differs between `old_info` (null: no clusters) and
  // `new_info`, the replication info of the cluster config.
  void ReplicationInfoChanged(
      const ReplicationInfoPB* old_info, const ReplicationInfoPB& new_info);

  // True when the processing thread has applied every item added before this call.
  bool Idle() const;
  // No item waits in the queue. Only for the processing thread.
  bool NoItemWaits() { return queue_.Empty(); }

  // Waits until the processing thread has applied every item added before this call.
  void WaitForItemsAdded() const;

  // Number of items applied, by type.
  uint64_t TEST_NumApplied(ClusterBalancerItemType type) const {
    return num_applied_[std::to_underlying(type)].load(std::memory_order_relaxed);
  }

 private:
  void Push(ClusterBalancerItemType type, std::unique_ptr<ClusterBalancerItem> item = nullptr);
  void Run();
  void StartQuietTimer(const TSDescriptorPtr& ts, MonoDelta delay);
  void QuietTimerFired(const TSDescriptorPtr& ts);

  // Shared with the scheduled timer calls, which can outlive this queue.
  struct TimerContext {
    std::mutex mutex;
    ClusterBalancerQueue* queue = nullptr;
  };
  std::shared_ptr<TimerContext> timer_context_;
  std::atomic<rpc::Scheduler*> scheduler_{nullptr};

  MPSCQueue<ClusterBalancerItem> queue_;
  std::atomic<uint64_t> num_pushed_{0};
  std::atomic<uint64_t> num_popped_{0};
  std::array<std::atomic<uint64_t>, kElementsInClusterBalancerItemType> num_applied_{};

  std::mutex wake_mutex_;
  std::condition_variable wake_cond_;
  // Set by Push when the processing thread can be asleep.
  std::atomic<bool> has_work_{false};
  std::atomic<bool> stop_{false};

  ApplyFn apply_;
  scoped_refptr<Thread> thread_;
};

}  // namespace master
}  // namespace yb
