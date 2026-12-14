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

#include "yb/master/cluster_balancer_queue.h"

#include <chrono>
#include <map>
#include <memory>
#include <thread>

#include "yb/master/catalog_entity_info.h"
#include "yb/master/ts_descriptor.h"

#include "yb/rpc/scheduler.h"

#include "yb/util/status.h"
#include "yb/util/sync_point.h"
#include "yb/util/thread.h"

DECLARE_int32(leader_balance_unresponsive_timeout_ms);

namespace yb::master {

ClusterBalancerQueue::ClusterBalancerQueue() = default;

ClusterBalancerQueue::~ClusterBalancerQueue() {
  Shutdown();
  queue_.Drain();
}

Status ClusterBalancerQueue::Start(ApplyFn apply, rpc::Scheduler* scheduler) {
  if (thread_) {
    return Status::OK();
  }
  timer_context_ = std::make_shared<TimerContext>();
  {
    std::lock_guard lock(timer_context_->mutex);
    timer_context_->queue = this;
  }
  scheduler_ = scheduler;
  apply_ = std::move(apply);
  stop_.store(false);
  return Thread::Create("catalog manager", "balancer_queue", [this] { Run(); }, &thread_);
}

void ClusterBalancerQueue::Shutdown() {
  if (!thread_) {
    return;
  }
  {
    std::lock_guard lock(timer_context_->mutex);
    timer_context_->queue = nullptr;
  }
  scheduler_ = nullptr;
  {
    std::lock_guard lock(wake_mutex_);
    stop_.store(true);
    has_work_.store(true);
  }
  wake_cond_.notify_one();
  thread_->Join();
  thread_.reset();
}

void ClusterBalancerQueue::Push(
    ClusterBalancerItemType type, std::unique_ptr<ClusterBalancerItem> item) {
  if (!item) {
    item = std::make_unique<ClusterBalancerItem>();
  }
  item->type = type;
  num_pushed_.fetch_add(1, std::memory_order_acq_rel);
  queue_.Push(item.release());
  if (!has_work_.exchange(true, std::memory_order_acq_rel)) {
    std::lock_guard lock(wake_mutex_);
    wake_cond_.notify_one();
  }
}

void ClusterBalancerQueue::Run() {
  for (;;) {
    while (auto* raw_item = queue_.Pop()) {
      std::unique_ptr<ClusterBalancerItem> item(raw_item);
      TEST_SYNC_POINT("ClusterBalancerQueue::Run:BeforeApply");
      if (apply_) {
        apply_(*item);
      }
      num_applied_[std::to_underlying(item->type)].fetch_add(1, std::memory_order_relaxed);
      num_popped_.fetch_add(1, std::memory_order_acq_rel);
    }
    if (stop_.load()) {
      return;
    }
    // Clear the flag first, then look at the queue again: a Push after the clear sets the flag,
    // a Push before it is seen by Empty().
    has_work_.store(false, std::memory_order_release);
    if (!queue_.Empty()) {
      has_work_.store(true, std::memory_order_release);
      continue;
    }
    std::unique_lock lock(wake_mutex_);
    wake_cond_.wait(lock, [this] { return has_work_.load(std::memory_order_acquire); });
  }
}

bool ClusterBalancerQueue::Idle() const {
  return num_popped_.load(std::memory_order_acquire) ==
         num_pushed_.load(std::memory_order_acquire);
}

void ClusterBalancerQueue::WaitForItemsAdded() const {
  const auto num_pushed = num_pushed_.load(std::memory_order_acquire);
  while (num_popped_.load(std::memory_order_acquire) < num_pushed &&
         !stop_.load(std::memory_order_acquire)) {
    std::this_thread::sleep_for(std::chrono::microseconds(100));
  }
}

void ClusterBalancerQueue::TServersReset() {
  Push(ClusterBalancerItemType::kTServersReset);
}

void ClusterBalancerQueue::TServerRegistered(const TSDescriptorPtr& ts) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->ts = ts;
  Push(ClusterBalancerItemType::kTServerRegistered, std::move(item));
}

void ClusterBalancerQueue::TServerRemoved(const TSDescriptorPtr& ts) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->ts = ts;
  Push(ClusterBalancerItemType::kTServerRemoved, std::move(item));
}

void ClusterBalancerQueue::TServerFaultyDriveChanged(const TSDescriptorPtr& ts) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->ts = ts;
  Push(ClusterBalancerItemType::kTServerFaultyDriveChanged, std::move(item));
}

void ClusterBalancerQueue::TServerDiskChanged(
    const TSDescriptorPtr& ts, uint64_t disk_used_bytes, uint64_t disk_capacity_bytes) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->ts = ts;
  item->disk_used_bytes = disk_used_bytes;
  item->disk_capacity_bytes = disk_capacity_bytes;
  Push(ClusterBalancerItemType::kTServerDiskChanged, std::move(item));
}

void ClusterBalancerQueue::PendingDeleteAdded(
    const TabletServerId& ts_uuid, const TabletId& tablet_id) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->ts_uuid = ts_uuid;
  item->tablet_id = tablet_id;
  Push(ClusterBalancerItemType::kPendingDeleteAdded, std::move(item));
}

void ClusterBalancerQueue::PendingDeleteCleared(
    const TabletServerId& ts_uuid, const TabletId& tablet_id) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->ts_uuid = ts_uuid;
  item->tablet_id = tablet_id;
  Push(ClusterBalancerItemType::kPendingDeleteCleared, std::move(item));
}

void ClusterBalancerQueue::BlacklistsChanged(
    const BlacklistPB& server_blacklist, const BlacklistPB& leader_blacklist) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->server_blacklist = server_blacklist;
  item->leader_blacklist = leader_blacklist;
  Push(ClusterBalancerItemType::kBlacklistsChanged, std::move(item));
}

void ClusterBalancerQueue::DriveAwareChanged(bool drive_aware) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->flag = drive_aware;
  Push(ClusterBalancerItemType::kDriveAwareChanged, std::move(item));
}

void ClusterBalancerQueue::TransactionTablesUsePreferredZonesChanged(bool use_preferred_zones) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->flag = use_preferred_zones;
  Push(ClusterBalancerItemType::kTransactionTablesUsePreferredZonesChanged, std::move(item));
}

void ClusterBalancerQueue::ReplicationFactorChanged() {
  Push(ClusterBalancerItemType::kReplicationFactorChanged);
}

void ClusterBalancerQueue::TServerHeartbeat(const TSDescriptorPtr& ts) {
  if (!scheduler_.load() || !ts->TryStartQuietTimer()) {
    return;
  }
  if (ts->ClearQuiet()) {
    auto item = std::make_unique<ClusterBalancerItem>();
    item->ts = ts;
    Push(ClusterBalancerItemType::kTServerNotQuiet, std::move(item));
  }
  StartQuietTimer(
      ts, MonoDelta::FromMilliseconds(FLAGS_leader_balance_unresponsive_timeout_ms));
}

void ClusterBalancerQueue::StartQuietTimer(const TSDescriptorPtr& ts, MonoDelta delay) {
  auto* scheduler = scheduler_.load();
  if (!scheduler) {
    ts->QuietTimerStopped();
    return;
  }
  // The timer does not keep the descriptor of a removed tablet server alive.
  scheduler->Schedule(
      [context = timer_context_, weak_ts = std::weak_ptr<TSDescriptor>(ts)](const Status& status) {
    auto ts = weak_ts.lock();
    if (!ts) {
      return;
    }
    std::lock_guard lock(context->mutex);
    if (!status.ok() || !context->queue) {
      ts->QuietTimerStopped();
      return;
    }
    context->queue->QuietTimerFired(ts);
  }, std::chrono::milliseconds(delay.ToMilliseconds()));
}

void ClusterBalancerQueue::QuietTimerFired(const TSDescriptorPtr& ts) {
  const auto timeout =
      MonoDelta::FromMilliseconds(FLAGS_leader_balance_unresponsive_timeout_ms);
  const auto time_since_heartbeat = ts->TimeSinceHeartbeat();
  if (time_since_heartbeat < timeout) {
    // The timer is not set again at each heartbeat: it looks at the last one when it fires.
    StartQuietTimer(ts, timeout - time_since_heartbeat);
    return;
  }
  ts->SetQuiet();
  ts->QuietTimerStopped();
  auto item = std::make_unique<ClusterBalancerItem>();
  item->ts = ts;
  Push(ClusterBalancerItemType::kTServerQuiet, std::move(item));
}

void ClusterBalancerQueue::LeaderStepDownFailed(
    const TabletId& tablet_id, const TabletServerId& ts_uuid, MonoTime failure_time) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->tablet_id = tablet_id;
  item->ts_uuid = ts_uuid;
  item->failure_time = failure_time;
  Push(ClusterBalancerItemType::kLeaderStepDownFailed, std::move(item));
}

void ClusterBalancerQueue::LeaderStepDownFailureExpired(
    const TabletId& tablet_id, const TabletServerId& ts_uuid, MonoTime failure_time) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->tablet_id = tablet_id;
  item->ts_uuid = ts_uuid;
  item->failure_time = failure_time;
  Push(ClusterBalancerItemType::kLeaderStepDownFailureExpired, std::move(item));
}

void ClusterBalancerQueue::BecameLeader() {
  Push(ClusterBalancerItemType::kBecameLeader);
}

void ClusterBalancerQueue::TabletStateChanged(
    const TabletId& tablet_id, const TableId& table_id, bool tablet_running, bool tablet_hidden,
    std::vector<TabletId> split_children) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->tablet_id = tablet_id;
  item->table_id = table_id;
  item->tablet_running = tablet_running;
  item->tablet_hidden = tablet_hidden;
  item->split_children = std::move(split_children);
  Push(ClusterBalancerItemType::kTabletStateChanged, std::move(item));
}

void ClusterBalancerQueue::TabletRemoved(const TabletId& tablet_id) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->tablet_id = tablet_id;
  Push(ClusterBalancerItemType::kTabletRemoved, std::move(item));
}

void ClusterBalancerQueue::TabletReplicasChanged(
    const TabletId& tablet_id, std::shared_ptr<const TabletReplicaMap> replicas) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->tablet_id = tablet_id;
  item->replicas = std::move(replicas);
  Push(ClusterBalancerItemType::kTabletReplicasChanged, std::move(item));
}

void ClusterBalancerQueue::TaskAdded(
    ClusterBalancerTaskType task_type, const TableId& table_id, const TabletId& tablet_id,
    const TabletServerId& ts_uuid, std::shared_ptr<RetryingRpcTask> task) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->task_type = task_type;
  item->table_id = table_id;
  item->tablet_id = tablet_id;
  item->ts_uuid = ts_uuid;
  item->task = std::move(task);
  Push(ClusterBalancerItemType::kTaskAdded, std::move(item));
}

void ClusterBalancerQueue::TaskRemoved(
    ClusterBalancerTaskType task_type, const TableId& table_id, const TabletId& tablet_id,
    const TabletServerId& ts_uuid, std::shared_ptr<RetryingRpcTask> task) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->task_type = task_type;
  item->table_id = table_id;
  item->tablet_id = tablet_id;
  item->ts_uuid = ts_uuid;
  item->task = std::move(task);
  Push(ClusterBalancerItemType::kTaskRemoved, std::move(item));
}

void ClusterBalancerQueue::TServerDead(const TSDescriptorPtr& ts) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->ts = ts;
  Push(ClusterBalancerItemType::kTServerDead, std::move(item));
}

void ClusterBalancerQueue::TServerBack(const TSDescriptorPtr& ts) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->ts = ts;
  Push(ClusterBalancerItemType::kTServerBack, std::move(item));
}

void ClusterBalancerQueue::TabletMapAdded(const TabletInfoPtr& tablet) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->tablet = tablet;
  Push(ClusterBalancerItemType::kTabletMapAdded, std::move(item));
}

void ClusterBalancerQueue::TabletMapErased(const TabletId& tablet_id) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->tablet_id = tablet_id;
  Push(ClusterBalancerItemType::kTabletMapErased, std::move(item));
}

void ClusterBalancerQueue::TableAdded(const TableInfoPtr& table) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->table = table;
  Push(ClusterBalancerItemType::kTableAdded, std::move(item));
}

void ClusterBalancerQueue::TableErased(const TableId& table_id) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->table_id = table_id;
  Push(ClusterBalancerItemType::kTableErased, std::move(item));
}

void ClusterBalancerQueue::TableStateChanged(const TableInfoPtr& table) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->table = table;
  Push(ClusterBalancerItemType::kTableStateChanged, std::move(item));
}

void ClusterBalancerQueue::ClusterChanged(
    const std::string& placement_uuid, bool live, const ReplicationInfoPB& replication_info) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->placement_uuid = placement_uuid;
  item->flag = live;
  item->replication_info = replication_info;
  Push(ClusterBalancerItemType::kClusterChanged, std::move(item));
}

void ClusterBalancerQueue::ClusterRemoved(const std::string& placement_uuid) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->placement_uuid = placement_uuid;
  Push(ClusterBalancerItemType::kClusterRemoved, std::move(item));
}

void ClusterBalancerQueue::TablespacesChanged(
    const std::shared_ptr<YsqlTablespaceManager>& tablespace_manager) {
  auto item = std::make_unique<ClusterBalancerItem>();
  item->tablespace_manager = tablespace_manager;
  Push(ClusterBalancerItemType::kTablespacesChanged, std::move(item));
}

namespace {

struct ClusterOfConfig {
  bool live;
  std::string placement;
};

// The clusters of `info` by placement uuid. There is always a live cluster.
std::map<std::string, ClusterOfConfig> ClustersOfConfig(const ReplicationInfoPB& info) {
  std::map<std::string, ClusterOfConfig> clusters;
  clusters[info.live_replicas().placement_uuid()] =
      {true, info.live_replicas().SerializeAsString()};
  for (const auto& read_replica : info.read_replicas()) {
    clusters.try_emplace(
        read_replica.placement_uuid(), ClusterOfConfig{false, read_replica.SerializeAsString()});
  }
  return clusters;
}

// The preferred zones of `info`, which belong to no single cluster.
std::string PreferredZonesOfConfig(const ReplicationInfoPB& info) {
  ReplicationInfoPB preferred_zones;
  *preferred_zones.mutable_affinitized_leaders() = info.affinitized_leaders();
  *preferred_zones.mutable_multi_affinitized_leaders() = info.multi_affinitized_leaders();
  return preferred_zones.SerializeAsString();
}

}  // namespace

void ClusterBalancerQueue::ReplicationInfoChanged(
    const ReplicationInfoPB* old_info, const ReplicationInfoPB& new_info) {
  std::map<std::string, ClusterOfConfig> old_clusters;
  if (old_info) {
    old_clusters = ClustersOfConfig(*old_info);
  }
  const auto new_clusters = ClustersOfConfig(new_info);
  const bool preferred_zones_changed =
      old_info && PreferredZonesOfConfig(*old_info) != PreferredZonesOfConfig(new_info);
  for (const auto& [placement_uuid, _] : old_clusters) {
    if (!new_clusters.contains(placement_uuid)) {
      ClusterRemoved(placement_uuid);
    }
  }
  for (const auto& [placement_uuid, cluster] : new_clusters) {
    auto it = old_clusters.find(placement_uuid);
    if (preferred_zones_changed || it == old_clusters.end() || it->second.live != cluster.live ||
        it->second.placement != cluster.placement) {
      ClusterChanged(placement_uuid, cluster.live, new_info);
    }
  }
}

}  // namespace yb::master
