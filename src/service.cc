#include "service.h"

#include <algorithm>
#include <set>

#include "common.h"

namespace minikafka {
namespace {

Err ToErr(Ec e) { return static_cast<Err>(static_cast<int>(e)); }

int Clamp(int v, int lo, int hi, int dflt) {
  if (v <= 0) return dflt;
  return std::max(lo, std::min(v, hi));
}

}  // namespace

bool BrokerService::Start(const Config& cfg, std::string* err) {
  cfg_ = cfg;
  coord_.Init({cfg.id, cfg.offsets_partitions, 500, 10000, 5000},
              [this](const std::set<std::string>& topics) { return PartitionCounts(topics); });
  Cluster::Config cc;
  cc.id = cfg.id;
  cc.advertise = cfg.advertise();
  cc.redis_host = cfg.redis_host;
  cc.redis_port = cfg.redis_port;
  cc.offsets_partitions = cfg.offsets_partitions;
  cc.unclean_elections = cfg.unclean_elections;
  if (!cluster_.Start(cc, [this](const ClusterMeta& m) { ApplyMetadata(m); }, err))
    return false;
  bg_thread_ = std::thread([this] { BackgroundLoop(); });
  LOGF("broker %d: started at %s (data: %s)", cfg.id, cfg.advertise().c_str(),
       cfg.data_dir.c_str());
  return true;
}

void BrokerService::Shutdown() {
  stop_.store(true);
  if (bg_thread_.joinable()) bg_thread_.join();
  {
    std::lock_guard<std::mutex> lk(fetchers_mu_);
    for (auto& [_, f] : fetchers_) f.stop->store(true);
    for (auto& [_, f] : fetchers_)
      if (f.thread.joinable()) f.thread.join();
    fetchers_.clear();
  }
  cluster_.Stop();
  std::lock_guard<std::mutex> lk(parts_mu_);
  for (auto& [_, p] : parts_) p->Flush();
  LOGF("broker %d: clean shutdown", cfg_.id);
}

// ---------------- partitions & metadata application ----------------

Partition* BrokerService::GetPartition(const std::string& topic, int idx, bool create) {
  std::lock_guard<std::mutex> lk(parts_mu_);
  auto key = std::make_pair(topic, idx);
  auto it = parts_.find(key);
  if (it != parts_.end()) return it->second.get();
  if (!create) return nullptr;
  auto p = std::make_unique<Partition>();
  PartitionConfig pc;
  pc.broker_id = cfg_.id;
  pc.min_insync = cfg_.min_insync;
  pc.max_unreplicated_bytes = cfg_.max_unreplicated_bytes;
  pc.flush_each_append = cfg_.flush_always;
  pc.segment_bytes = cfg_.segment_bytes;
  std::string err;
  const std::string dir = cfg_.data_dir + "/" + topic + "-" + std::to_string(idx);
  if (!p->Open(dir, pc, &err)) {
    LOGF("broker %d: failed to open %s: %s", cfg_.id, dir.c_str(), err.c_str());
    return nullptr;
  }
  Partition* raw = p.get();
  parts_[key] = std::move(p);
  return raw;
}

void BrokerService::ApplyMetadata(const ClusterMeta& meta) {
  std::lock_guard<std::mutex> apply_lk(apply_mu_);
  if (meta.version() <= applied_version_) return;
  applied_version_ = meta.version();
  {
    std::lock_guard<std::mutex> lk(meta_mu_);
    meta_cache_ = meta;
  }
  for (const auto& t : meta.topics()) {
    for (const auto& pm : t.partitions()) {
      bool mine = false;
      for (int b : pm.replicas()) mine |= (b == cfg_.id);
      if (!mine) continue;
      Partition* p = GetPartition(t.name(), pm.id(), /*create=*/true);
      if (!p) continue;
      std::vector<int> replicas(pm.replicas().begin(), pm.replicas().end());
      std::vector<int> isr(pm.isr().begin(), pm.isr().end());
      if (pm.leader() == cfg_.id) {
        StopFetcher(t.name(), pm.id());
        p->BecomeLeader(pm.leader_epoch(), replicas, isr);
        if (t.name() == kOffsetsTopic) coord_.OnOffsetsPartition(pm.id(), p, true);
      } else {
        p->BecomeFollower(pm.leader_epoch());
        StartFetcher(t.name(), pm.id(), p);
        if (t.name() == kOffsetsTopic) coord_.OnOffsetsPartition(pm.id(), p, false);
      }
    }
  }
}

std::map<std::string, int> BrokerService::PartitionCounts(
    const std::set<std::string>& topics) {
  std::lock_guard<std::mutex> lk(meta_mu_);
  std::map<std::string, int> out;
  for (const auto& t : meta_cache_.topics())
    if (topics.count(t.name())) out[t.name()] = t.partitions_size();
  return out;
}

bool BrokerService::LeaderEpochOf(const std::string& topic, int idx, int* leader,
                                  int* epoch) {
  std::lock_guard<std::mutex> lk(meta_mu_);
  for (const auto& t : meta_cache_.topics()) {
    if (t.name() != topic) continue;
    for (const auto& pm : t.partitions()) {
      if (pm.id() != idx) continue;
      *leader = pm.leader();
      *epoch = pm.leader_epoch();
      return true;
    }
  }
  return false;
}

// ---------------- follower replication ----------------

void BrokerService::StartFetcher(const std::string& topic, int idx, Partition* p) {
  std::lock_guard<std::mutex> lk(fetchers_mu_);
  auto key = std::make_pair(topic, idx);
  if (fetchers_.count(key)) return;  // already running; it re-resolves the leader
  Fetcher f;
  f.stop = std::make_shared<std::atomic<bool>>(false);
  f.thread = std::thread([this, topic, idx, p, stop = f.stop] {
    FetcherLoop(topic, idx, p, stop);
  });
  fetchers_[key] = std::move(f);
}

void BrokerService::StopFetcher(const std::string& topic, int idx) {
  Fetcher f;
  {
    std::lock_guard<std::mutex> lk(fetchers_mu_);
    auto it = fetchers_.find({topic, idx});
    if (it == fetchers_.end()) return;
    f = std::move(it->second);
    fetchers_.erase(it);
  }
  f.stop->store(true);
  if (f.thread.joinable()) f.thread.join();
}

void BrokerService::FetcherLoop(std::string topic, int idx, Partition* p,
                                std::shared_ptr<std::atomic<bool>> stop) {
  auto nap = [&](int ms) {
    for (int i = 0; i < ms / 50 + 1 && !stop->load(); i++)
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
  };
  while (!stop->load() && !stop_.load()) {
    if (p->is_leader()) {
      nap(200);
      continue;
    }
    const int my_epoch = p->epoch();
    int leader = -1, meta_epoch = -1;
    if (!LeaderEpochOf(topic, idx, &leader, &meta_epoch) || meta_epoch != my_epoch ||
        leader < 0 || leader == cfg_.id) {
      cluster_.Refresh();
      nap(200);
      continue;
    }
    const std::string addr = cluster_.AddrOf(leader);
    if (addr.empty()) {
      nap(200);
      continue;
    }
    Broker::Stub* stub = GetStub(addr);
    FetchRequest req;
    req.set_topic(topic);
    req.set_partition(idx);
    req.set_offset(p->leo());
    req.set_max_bytes(1 << 20);
    req.set_max_wait_ms(500);
    req.set_replica_id(cfg_.id);
    req.set_leader_epoch(my_epoch);
    FetchResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(3000));
    grpc::Status st = stub->Fetch(&ctx, req, &resp);
    if (!st.ok()) {
      nap(200);
      continue;
    }
    switch (resp.error()) {
      case NONE: {
        const Ec ec = p->AppendAsFollower(resp.frames(), resp.high_watermark(), my_epoch);
        if (ec == Ec::kInvalidRequest) {
          // Frames did not line up with our log end: diverged. Truncate to the
          // leader's log end (never above our own) and refetch.
          p->TruncateAndReset(std::min(p->leo(), resp.log_end_offset()));
        }
        break;
      }
      case OFFSET_OUT_OF_RANGE:
        // Our log is longer than the new leader's: drop the unacked tail. Safe
        // because HW <= new leader LEO, so no committed record is dropped.
        p->TruncateAndReset(resp.log_end_offset());
        break;
      case NOT_LEADER:
      case FENCED_LEADER_EPOCH:
        cluster_.Refresh();
        nap(100);
        break;
      default:
        nap(100);
        break;
    }
  }
}

Broker::Stub* BrokerService::GetStub(const std::string& addr) {
  std::lock_guard<std::mutex> lk(stubs_mu_);
  auto it = stubs_.find(addr);
  if (it != stubs_.end()) return it->second.get();
  auto channel = grpc::CreateChannel(addr, grpc::InsecureChannelCredentials());
  auto stub = Broker::NewStub(channel);
  Broker::Stub* raw = stub.get();
  stubs_[addr] = std::move(stub);
  return raw;
}

// ---------------- background maintenance ----------------

void BrokerService::BackgroundLoop() {
  int64_t last_isr_check = 0;
  while (!stop_.load()) {
    const int64_t now = NowMs();
    coord_.Tick(now);
    std::vector<std::pair<std::pair<std::string, int>, Partition*>> snapshot;
    {
      std::lock_guard<std::mutex> lk(parts_mu_);
      for (auto& [k, p] : parts_) snapshot.emplace_back(k, p.get());
    }
    for (auto& [k, p] : snapshot) p->MaybeCheckpointHw();
    if (now - last_isr_check >= 1000) {
      last_isr_check = now;
      for (auto& [k, p] : snapshot) {
        Partition::IsrChange ch = p->CheckIsr(now, cfg_.replica_lag_ms);
        if (!ch.want) continue;
        const std::string ctl = cluster_.ControllerAddr();
        if (ctl.empty()) continue;
        AlterIsrRequest req;
        req.set_topic(k.first);
        req.set_partition(k.second);
        req.set_leader_id(cfg_.id);
        req.set_leader_epoch(ch.epoch);
        for (int b : ch.isr) req.add_new_isr(b);
        AlterIsrResponse resp;
        grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
        grpc::Status st = GetStub(ctl)->AlterIsr(&ctx, req, &resp);
        if (st.ok() && resp.error() == NONE)
          LOGF("broker %d: AlterIsr %s-%d -> %zu members accepted", cfg_.id,
               k.first.c_str(), k.second, ch.isr.size());
        // The new ISR takes effect when the controller publishes metadata.
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }
}

// ---------------- RPC handlers ----------------

grpc::Status BrokerService::GetMetadata(grpc::ServerContext*, const MetadataRequest* req,
                                        MetadataResponse* resp) {
  {
    std::lock_guard<std::mutex> lk(meta_mu_);
    *resp->mutable_meta() = meta_cache_;
  }
  for (const auto& [id, addr] : cluster_.alive()) {
    BrokerInfo* b = resp->add_brokers();
    b->set_id(id);
    b->set_addr(addr);
  }
  resp->set_error(NONE);
  if (!req->group().empty()) {
    const int idx = coord_.PartitionOf(req->group());
    int leader = -1, epoch = 0;
    resp->mutable_coordinator()->set_id(-1);
    if (LeaderEpochOf(kOffsetsTopic, idx, &leader, &epoch) && leader >= 0) {
      const std::string addr = cluster_.AddrOf(leader);
      if (!addr.empty()) {
        resp->mutable_coordinator()->set_id(leader);
        resp->mutable_coordinator()->set_addr(addr);
      }
    }
  }
  return grpc::Status::OK;
}

grpc::Status BrokerService::CreateTopic(grpc::ServerContext*, const CreateTopicRequest* req,
                                        CreateTopicResponse* resp) {
  if (cluster_.IsController()) {
    resp->set_error(cluster_.CreateTopic(req->name(), req->partitions(),
                                         req->replication_factor()));
    return grpc::Status::OK;
  }
  // Forward to the controller (like Kafka's envelope forwarding).
  const std::string ctl = cluster_.ControllerAddr();
  if (ctl.empty() || ctl == cfg_.advertise()) {
    resp->set_error(NOT_CONTROLLER);
    return grpc::Status::OK;
  }
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
  grpc::Status st = GetStub(ctl)->CreateTopic(&ctx, *req, resp);
  if (!st.ok()) resp->set_error(NOT_CONTROLLER);
  return grpc::Status::OK;
}

grpc::Status BrokerService::InitProducer(grpc::ServerContext*, const InitProducerRequest*,
                                         InitProducerResponse* resp) {
  const int64_t pid = cluster_.NextProducerId();
  resp->set_error(pid < 0 ? INVALID_REQUEST : NONE);
  resp->set_producer_id(pid);
  return grpc::Status::OK;
}

grpc::Status BrokerService::Produce(grpc::ServerContext*, const ProduceRequest* req,
                                    ProduceResponse* resp) {
  resp->set_base_offset(-1);
  if (req->topic() == kOffsetsTopic) {  // internal topic: commits only
    resp->set_error(INVALID_REQUEST);
    return grpc::Status::OK;
  }
  Partition* p = GetPartition(req->topic(), req->partition(), /*create=*/false);
  if (!p) {
    int leader, epoch;
    resp->set_error(LeaderEpochOf(req->topic(), req->partition(), &leader, &epoch)
                        ? NOT_LEADER
                        : UNKNOWN_TOPIC_OR_PARTITION);
    return grpc::Status::OK;
  }
  std::vector<std::pair<std::string_view, std::string_view>> recs;
  recs.reserve(req->records_size());
  for (const auto& r : req->records()) recs.emplace_back(r.key(), r.value());
  AppendResult res = p->AppendAsLeader(req->producer_id(), req->base_seq(), recs,
                                       req->acks());
  Ec ec = res.err;
  if (ec == Ec::kNone && req->acks() == -1)
    ec = p->WaitCommitted(res.last_offset, Clamp(req->timeout_ms(), 1, 30000, 15000));
  resp->set_error(ToErr(ec));
  if (ec == Ec::kNone) resp->set_base_offset(res.base_offset);
  resp->set_high_watermark(p->hw());
  return grpc::Status::OK;
}

grpc::Status BrokerService::Fetch(grpc::ServerContext*, const FetchRequest* req,
                                  FetchResponse* resp) {
  Partition* p = GetPartition(req->topic(), req->partition(), /*create=*/false);
  if (!p) {
    int leader, epoch;
    resp->set_error(LeaderEpochOf(req->topic(), req->partition(), &leader, &epoch)
                        ? NOT_LEADER
                        : UNKNOWN_TOPIC_OR_PARTITION);
    return grpc::Status::OK;
  }
  const size_t max_bytes =
      static_cast<size_t>(Clamp(req->max_bytes(), 1, 8 << 20, 1 << 20));
  const int wait_ms = std::min(req->max_wait_ms(), 30000);
  const bool replica = req->replica_id() >= 0;
  FetchResult r = p->FetchFrom(req->offset(), max_bytes, req->replica_id(),
                               req->leader_epoch());
  if (r.err == Ec::kNone && r.frames.empty() && wait_ms > 0) {
    p->AwaitData(req->offset(), replica, wait_ms);  // long-poll
    r = p->FetchFrom(req->offset(), max_bytes, req->replica_id(), req->leader_epoch());
  }
  resp->set_error(ToErr(r.err));
  resp->set_frames(std::move(r.frames));
  resp->set_high_watermark(r.hw);
  resp->set_log_end_offset(r.leo);
  resp->set_leader_epoch(r.epoch);
  return grpc::Status::OK;
}

grpc::Status BrokerService::AlterIsr(grpc::ServerContext*, const AlterIsrRequest* req,
                                     AlterIsrResponse* resp) {
  if (!cluster_.IsController()) {
    resp->set_error(NOT_CONTROLLER);
    return grpc::Status::OK;
  }
  std::vector<int> isr(req->new_isr().begin(), req->new_isr().end());
  resp->set_error(cluster_.AlterIsr(req->topic(), req->partition(), req->leader_id(),
                                    req->leader_epoch(), isr));
  return grpc::Status::OK;
}

grpc::Status BrokerService::JoinGroup(grpc::ServerContext*, const JoinGroupRequest* req,
                                      JoinGroupResponse* resp) {
  std::set<std::string> topics(req->topics().begin(), req->topics().end());
  auto r = coord_.Join(req->group(), req->member_id(), topics, req->session_timeout_ms());
  resp->set_error(static_cast<Err>(r.err));
  resp->set_member_id(r.member_id);
  resp->set_generation(r.generation);
  for (const auto& [t, p] : r.assignment) {
    TopicPartition* tp = resp->add_assignment();
    tp->set_topic(t);
    tp->set_partition(p);
  }
  return grpc::Status::OK;
}

grpc::Status BrokerService::Heartbeat(grpc::ServerContext*, const HeartbeatRequest* req,
                                      HeartbeatResponse* resp) {
  resp->set_error(static_cast<Err>(
      coord_.Heartbeat(req->group(), req->member_id(), req->generation())));
  return grpc::Status::OK;
}

grpc::Status BrokerService::LeaveGroup(grpc::ServerContext*, const LeaveGroupRequest* req,
                                       LeaveGroupResponse* resp) {
  resp->set_error(static_cast<Err>(coord_.Leave(req->group(), req->member_id())));
  return grpc::Status::OK;
}

grpc::Status BrokerService::CommitOffsets(grpc::ServerContext*,
                                          const CommitOffsetsRequest* req,
                                          CommitOffsetsResponse* resp) {
  std::vector<std::tuple<std::string, int, int64_t>> offs;
  for (const auto& e : req->offsets())
    offs.emplace_back(e.tp().topic(), e.tp().partition(), e.offset());
  resp->set_error(static_cast<Err>(
      coord_.Commit(req->group(), req->member_id(), req->generation(), offs)));
  return grpc::Status::OK;
}

grpc::Status BrokerService::FetchOffsets(grpc::ServerContext*,
                                         const FetchOffsetsRequest* req,
                                         FetchOffsetsResponse* resp) {
  std::vector<std::pair<std::string, int>> tps;
  for (const auto& tp : req->tps()) tps.emplace_back(tp.topic(), tp.partition());
  std::vector<int64_t> out;
  resp->set_error(static_cast<Err>(coord_.FetchOffsets(req->group(), tps, &out)));
  for (size_t i = 0; i < tps.size() && i < out.size(); i++) {
    OffsetEntry* e = resp->add_offsets();
    e->mutable_tp()->set_topic(tps[i].first);
    e->mutable_tp()->set_partition(tps[i].second);
    e->set_offset(out[i]);
  }
  return grpc::Status::OK;
}

}  // namespace minikafka
