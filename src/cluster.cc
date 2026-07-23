#include "cluster.h"

#include <algorithm>
#include <cstdlib>
#include <cstring>

#include "cluster_logic.h"
#include "common.h"

namespace minikafka {
namespace {

PartState ToState(const PartitionMeta& pm) {
  PartState s;
  s.leader = pm.leader();
  s.epoch = pm.leader_epoch();
  s.replicas.assign(pm.replicas().begin(), pm.replicas().end());
  s.isr.assign(pm.isr().begin(), pm.isr().end());
  return s;
}

void FromState(const PartState& s, PartitionMeta* pm) {
  pm->set_leader(s.leader);
  pm->set_leader_epoch(s.epoch);
  pm->clear_replicas();
  for (int b : s.replicas) pm->add_replicas(b);
  pm->clear_isr();
  for (int b : s.isr) pm->add_isr(b);
}

}  // namespace

bool Cluster::Start(const Config& cfg, ApplyFn apply, std::string* err) {
  cfg_ = cfg;
  apply_ = std::move(apply);
  if (!redis_.Connect(cfg.redis_host, cfg.redis_port, err)) return false;
  // Register liveness before serving so the controller can see us.
  bool ok = false;
  if (!redis_.Set("mk:broker:" + std::to_string(cfg_.id), cfg_.advertise, cfg_.lease_ms,
                  false, &ok)) {
    *err = "redis SET failed";
    return false;
  }
  LoadMeta();
  sub_redis_.Subscribe(cfg.redis_host, cfg.redis_port, "mk:events",
                       [this](const std::string&) { LoadMeta(); }, err);
  hb_thread_ = std::thread([this] { HeartbeatLoop(); });
  ctl_thread_ = std::thread([this] { ControllerLoop(); });
  return true;
}

void Cluster::Stop() {
  stop_.store(true);
  if (hb_thread_.joinable()) hb_thread_.join();
  if (ctl_thread_.joinable()) ctl_thread_.join();
  sub_redis_.Stop();
  // Graceful shutdown: drop liveness (and lease) immediately so failover is
  // fast; a SIGKILLed broker instead ages out via the key TTL (~3s).
  redis_.Del("mk:broker:" + std::to_string(cfg_.id));
  std::string val;
  bool found = false;
  if (redis_.Get("mk:controller", &val, &found) && found &&
      val == std::to_string(cfg_.id))
    redis_.Del("mk:controller");
}

void Cluster::HeartbeatLoop() {
  int64_t last_poll = 0;
  while (!stop_.load()) {
    redis_.Set("mk:broker:" + std::to_string(cfg_.id), cfg_.advertise, cfg_.lease_ms,
               false, nullptr);
    // Refresh the alive-broker cache.
    std::vector<std::string> keys;
    if (redis_.ScanKeys("mk:broker:*", &keys)) {
      std::map<int, std::string> alive;
      for (const auto& k : keys) {
        std::string addr;
        bool found = false;
        if (redis_.Get(k, &addr, &found) && found)
          alive[atoi(k.c_str() + strlen("mk:broker:"))] = addr;
      }
      std::lock_guard<std::mutex> lk(mu_);
      alive_.swap(alive);
    }
    // Poll fallback in case a pub/sub notification was dropped.
    if (NowMs() - last_poll > 2000) {
      last_poll = NowMs();
      LoadMeta();
    }
    for (int i = 0; i < 10 && !stop_.load(); i++)
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
}

void Cluster::ControllerLoop() {
  const std::string me = std::to_string(cfg_.id);
  while (!stop_.load()) {
    bool held = false;
    bool acquired = false;
    if (!redis_.Set("mk:controller", me, cfg_.lease_ms, /*nx=*/true, &acquired)) {
      std::this_thread::sleep_for(std::chrono::milliseconds(cfg_.tick_ms));
      continue;
    }
    if (acquired) {
      held = true;
      LOGF("broker %d: became controller", cfg_.id);
      LoadMeta();  // adopt the latest committed metadata before acting on it
    } else {
      std::string cur;
      bool found = false;
      redis_.Get("mk:controller", &cur, &found);
      if (found && cur == me) {
        redis_.PExpire("mk:controller", cfg_.lease_ms, nullptr);
        held = true;
      }
    }
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (is_controller_ && !held) LOGF("broker %d: lost controller lease", cfg_.id);
      is_controller_ = held;
    }

    if (held) {
      std::set<int> alive_ids;
      {
        std::lock_guard<std::mutex> lk(mu_);
        for (const auto& [id, _] : alive_) alive_ids.insert(id);
      }
      alive_ids.insert(cfg_.id);  // we are alive even if the cache lags
      ClusterMeta to_apply;
      bool apply = false;
      {
        std::lock_guard<std::mutex> lk(mu_);
        ClusterMeta m = meta_;
        bool changed = false;
        // Bootstrap the internal offsets topic once brokers are known.
        bool has_offsets = false;
        for (const auto& t : m.topics())
          if (t.name() == kOffsetsTopic) has_offsets = true;
        if (!has_offsets && !alive_ids.empty()) {
          const int rf = std::min<int>(3, alive_ids.size());
          std::vector<int> ids(alive_ids.begin(), alive_ids.end());
          auto assign = AssignReplicas(ids, cfg_.offsets_partitions, rf);
          TopicMeta* t = m.add_topics();
          t->set_name(kOffsetsTopic);
          for (int p = 0; p < cfg_.offsets_partitions; p++) {
            PartState s;
            s.replicas = assign[p];
            s.isr = assign[p];
            s.leader = assign[p][0];
            s.epoch = 1;
            PartitionMeta* pm = t->add_partitions();
            pm->set_id(p);
            FromState(s, pm);
          }
          changed = true;
          LOGF("controller: created %s with %d partitions rf=%d", kOffsetsTopic,
               cfg_.offsets_partitions, rf);
        }
        // Elections for dead/offline leaders.
        for (auto& t : *m.mutable_topics()) {
          for (auto& pm : *t.mutable_partitions()) {
            PartState s = ToState(pm);
            if (ReconcilePartition(&s, alive_ids, cfg_.unclean_elections)) {
              LOGF("controller: %s-%d leader -> %d epoch=%d isr=%zu", t.name().c_str(),
                   pm.id(), s.leader, s.epoch, s.isr.size());
              FromState(s, &pm);
              changed = true;
            }
          }
        }
        if (changed && StoreMetaLocked(&m)) {
          to_apply = meta_;
          apply = true;
        }
      }
      if (apply && apply_) apply_(to_apply);
    }
    for (int i = 0; i < cfg_.tick_ms / 100 && !stop_.load(); i++)
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
}

bool Cluster::LoadMeta() {
  std::string blob;
  bool found = false;
  if (!redis_.Get("mk:meta", &blob, &found) || !found) return false;
  ClusterMeta m;
  if (!m.ParseFromString(blob)) return false;
  ClusterMeta to_apply;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (m.version() <= meta_.version()) return true;  // stale or same
    meta_ = m;
    to_apply = m;
  }
  if (apply_) apply_(to_apply);
  return true;
}

bool Cluster::StoreMetaLocked(ClusterMeta* m) {
  m->set_version(meta_.version() + 1);
  m->set_controller(cfg_.id);
  std::string blob;
  m->SerializeToString(&blob);
  bool applied = false;
  if (!redis_.FencedSetAndPublish("mk:controller", std::to_string(cfg_.id), "mk:meta",
                                  blob, "mk:events", "meta", &applied) ||
      !applied) {
    LOGF("broker %d: fenced metadata write rejected (lease lost)", cfg_.id);
    is_controller_ = false;
    return false;
  }
  meta_ = *m;
  return true;
}

ClusterMeta Cluster::meta() const {
  std::lock_guard<std::mutex> lk(mu_);
  return meta_;
}

std::map<int, std::string> Cluster::alive() const {
  std::lock_guard<std::mutex> lk(mu_);
  return alive_;
}

std::string Cluster::AddrOf(int id) const {
  {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = alive_.find(id);
    if (it != alive_.end()) return it->second;
  }
  // Cache miss: the broker may have just (re)joined.
  std::string addr;
  bool found = false;
  if (redis_.Get("mk:broker:" + std::to_string(id), &addr, &found) && found) return addr;
  return "";
}

bool Cluster::IsController() const {
  std::lock_guard<std::mutex> lk(mu_);
  return is_controller_;
}

int Cluster::ControllerId() const {
  std::string val;
  bool found = false;
  if (redis_.Get("mk:controller", &val, &found) && found) return atoi(val.c_str());
  return -1;
}

std::string Cluster::ControllerAddr() const {
  const int id = ControllerId();
  return id < 0 ? "" : AddrOf(id);
}

int64_t Cluster::NextProducerId() {
  long long v = 0;
  if (!redis_.Incr("mk:pid", &v)) return -1;
  return v;
}

Err Cluster::CreateTopic(const std::string& name, int partitions, int rf) {
  if (name.empty() || partitions < 1 || rf < 1 || name == kOffsetsTopic)
    return INVALID_REQUEST;
  ClusterMeta to_apply;
  Err result = NONE;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (!is_controller_) return NOT_CONTROLLER;
    ClusterMeta m = meta_;
    for (const auto& t : m.topics()) {
      if (t.name() == name)  // idempotent re-create
        return t.partitions_size() == partitions ? NONE : INVALID_REQUEST;
    }
    std::vector<int> ids;
    for (const auto& [id, _] : alive_) ids.push_back(id);
    if (static_cast<int>(ids.size()) < rf) return NOT_ENOUGH_REPLICAS;
    auto assign = AssignReplicas(ids, partitions, rf);
    TopicMeta* t = m.add_topics();
    t->set_name(name);
    for (int p = 0; p < partitions; p++) {
      PartState s;
      s.replicas = assign[p];
      s.isr = assign[p];
      s.leader = assign[p][0];
      s.epoch = 1;
      PartitionMeta* pm = t->add_partitions();
      pm->set_id(p);
      FromState(s, pm);
    }
    if (!StoreMetaLocked(&m)) return NOT_CONTROLLER;
    to_apply = meta_;
    LOGF("controller: created topic %s partitions=%d rf=%d", name.c_str(), partitions, rf);
  }
  if (apply_) apply_(to_apply);
  return result;
}

Err Cluster::AlterIsr(const std::string& topic, int partition, int leader_id,
                      int leader_epoch, const std::vector<int>& new_isr) {
  ClusterMeta to_apply;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (!is_controller_) return NOT_CONTROLLER;
    ClusterMeta m = meta_;
    PartitionMeta* target = nullptr;
    for (auto& t : *m.mutable_topics())
      if (t.name() == topic)
        for (auto& pm : *t.mutable_partitions())
          if (pm.id() == partition) target = &pm;
    if (!target) return UNKNOWN_TOPIC_OR_PARTITION;
    // Fencing: only the *current* leader at the *current* epoch may alter the
    // ISR. A zombie leader (deposed but not yet aware) is rejected here, so it
    // can never shrink the ISR to itself and start acking alone.
    if (target->leader() != leader_id || target->leader_epoch() != leader_epoch)
      return FENCED_LEADER_EPOCH;
    std::set<int> reps(target->replicas().begin(), target->replicas().end());
    bool has_leader = false;
    for (int b : new_isr) {
      if (!reps.count(b)) return INVALID_REQUEST;
      if (b == leader_id) has_leader = true;
    }
    if (!has_leader || new_isr.empty()) return INVALID_REQUEST;
    target->clear_isr();
    for (int b : new_isr) target->add_isr(b);
    if (!StoreMetaLocked(&m)) return NOT_CONTROLLER;
    to_apply = meta_;
    LOGF("controller: %s-%d isr -> %zu members (leader %d epoch %d)", topic.c_str(),
         partition, new_isr.size(), leader_id, leader_epoch);
  }
  if (apply_) apply_(to_apply);
  return NONE;
}

void Cluster::Refresh() { LoadMeta(); }

}  // namespace minikafka
