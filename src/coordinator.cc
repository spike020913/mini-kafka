#include "coordinator.h"

#include <cinttypes>
#include <random>

#include "common.h"
#include "record.h"

namespace minikafka {

void Coordinator::Init(const Config& cfg, PartitionCountsFn counts_fn) {
  cfg_ = cfg;
  counts_fn_ = std::move(counts_fn);
}

bool Coordinator::OwnedLocked(const std::string& group) const {
  const int idx = PartitionOf(group);
  return owned_.count(idx) && !loading_.count(idx);
}

std::string Coordinator::EncodeKey(const std::string& group, const std::string& topic,
                                   int part) {
  std::string k = group;
  k.push_back('\0');
  k += topic;
  k.push_back('\0');
  PutU32(&k, static_cast<uint32_t>(part));
  return k;
}

bool Coordinator::DecodeKey(std::string_view key, std::string* group, std::string* topic,
                            int* part) {
  const size_t a = key.find('\0');
  if (a == std::string_view::npos) return false;
  const size_t b = key.find('\0', a + 1);
  if (b == std::string_view::npos || key.size() != b + 1 + 4) return false;
  group->assign(key.data(), a);
  topic->assign(key.data() + a + 1, b - a - 1);
  *part = static_cast<int>(GetU32(key.data() + b + 1));
  return true;
}

void Coordinator::DropGroupsOfLocked(int idx) {
  for (auto it = groups_.begin(); it != groups_.end();) {
    if (PartitionOf(it->first) == idx)
      it = groups_.erase(it);
    else
      ++it;
  }
}

void Coordinator::OnOffsetsPartition(int idx, Partition* p, bool leader) {
  if (!leader) {
    std::lock_guard<std::mutex> lk(mu_);
    if (owned_.count(idx)) {
      owned_.erase(idx);
      DropGroupsOfLocked(idx);
      LOGF("coordinator: resigned for __offsets-%d", idx);
      cv_.notify_all();
    }
    return;
  }
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (owned_.count(idx) && owned_[idx] == p) return;  // already replayed
    loading_.insert(idx);
    DropGroupsOfLocked(idx);
  }
  // Replay the offsets partition outside the coordinator lock (it can be big).
  std::map<std::string, std::map<std::pair<std::string, int>, int64_t>> replayed;
  int64_t n = 0;
  std::string err;
  p->ScanAll(
      [&](const ScanRecord& r) {
        std::string group, topic;
        int part;
        if (r.value.size() == 8 && DecodeKey(r.key, &group, &topic, &part)) {
          replayed[group][{topic, part}] = static_cast<int64_t>(GetU64(r.value.data()));
          n++;
        }
      },
      &err);
  {
    std::lock_guard<std::mutex> lk(mu_);
    owned_[idx] = p;
    for (auto& [g, offs] : replayed) groups_[g].offsets = std::move(offs);
    loading_.erase(idx);
    cv_.notify_all();
  }
  LOGF("coordinator: took over __offsets-%d (%" PRId64 " commit records replayed)", idx, n);
}

void Coordinator::StartRebalanceLocked(Group* g, int64_t now) {
  g->state = State::kRebalancing;
  g->settle_at = now + cfg_.rebalance_settle_ms;
  g->hard_deadline = now + cfg_.rebalance_max_ms;
  for (auto& [_, m] : g->members) m.joined_round = false;
}

void Coordinator::FinalizeLocked(Group* g) {
  // Members that failed to rejoin in time are dropped (they will rejoin later
  // and trigger a fresh rebalance).
  for (auto it = g->members.begin(); it != g->members.end();)
    it = it->second.joined_round ? std::next(it) : g->members.erase(it);
  g->generation++;
  std::set<std::string> all_topics;
  std::vector<MemberSub> subs;
  for (auto& [id, m] : g->members) {
    subs.push_back({id, m.topics});
    all_topics.insert(m.topics.begin(), m.topics.end());
  }
  const auto counts = counts_fn_ ? counts_fn_(all_topics) : std::map<std::string, int>{};
  auto assignment = AssignPartitions(subs, counts);
  for (auto& [id, m] : g->members) m.assignment = assignment[id];
  g->state = g->members.empty() ? State::kEmpty : State::kStable;
  cv_.notify_all();
}

Coordinator::JoinResult Coordinator::Join(const std::string& group, std::string member_id,
                                          const std::set<std::string>& topics,
                                          int session_ms) {
  std::unique_lock<std::mutex> lk(mu_);
  if (!OwnedLocked(group)) return {kErrNotCoordinator, member_id, 0, {}};
  Group& g = groups_[group];
  if (member_id.empty()) {
    static std::mt19937_64 rng{std::random_device{}()};
    char buf[32];
    snprintf(buf, sizeof(buf), "m-%08" PRIx64, static_cast<uint64_t>(rng()) & 0xffffffff);
    member_id = buf;
  }
  Member& m = g.members[member_id];
  m.topics = topics;
  m.session_ms = session_ms > 0 ? session_ms : 10000;
  m.last_hb = NowMs();
  if (g.state != State::kRebalancing)
    StartRebalanceLocked(&g, NowMs());
  else
    g.settle_at = std::max(g.settle_at, NowMs() + cfg_.rebalance_settle_ms);
  m.joined_round = true;  // after StartRebalance, which clears the flags

  while (true) {
    if (!OwnedLocked(group)) return {kErrNotCoordinator, member_id, 0, {}};
    Group& gg = groups_[group];  // re-resolve: map may have been rebuilt
    if (gg.state != State::kRebalancing) break;
    const int64_t now = NowMs();
    bool all_joined = true;
    for (auto& [_, mm] : gg.members) all_joined &= mm.joined_round;
    const int64_t deadline = all_joined ? gg.settle_at : gg.hard_deadline;
    if (now >= deadline) {
      FinalizeLocked(&gg);
      break;
    }
    cv_.wait_for(lk, std::chrono::milliseconds(deadline - now));
  }
  Group& gg = groups_[group];
  auto it = gg.members.find(member_id);
  if (it == gg.members.end()) return {kErrUnknownMember, member_id, 0, {}};
  it->second.last_hb = NowMs();
  return {kErrNone, member_id, gg.generation, it->second.assignment};
}

int Coordinator::Heartbeat(const std::string& group, const std::string& member,
                           int generation) {
  std::lock_guard<std::mutex> lk(mu_);
  if (!OwnedLocked(group)) return kErrNotCoordinator;
  auto git = groups_.find(group);
  if (git == groups_.end()) return kErrUnknownMember;
  auto mit = git->second.members.find(member);
  if (mit == git->second.members.end()) return kErrUnknownMember;
  mit->second.last_hb = NowMs();
  if (git->second.state == State::kRebalancing) return kErrRebalanceInProgress;
  if (generation != git->second.generation) return kErrIllegalGeneration;
  return kErrNone;
}

int Coordinator::Leave(const std::string& group, const std::string& member) {
  std::lock_guard<std::mutex> lk(mu_);
  if (!OwnedLocked(group)) return kErrNotCoordinator;
  auto git = groups_.find(group);
  if (git == groups_.end()) return kErrNone;
  if (git->second.members.erase(member) && git->second.state == State::kStable)
    StartRebalanceLocked(&git->second, NowMs());  // survivors rejoin via heartbeat
  cv_.notify_all();
  return kErrNone;
}

int Coordinator::Commit(const std::string& group, const std::string& member,
                        int generation,
                        const std::vector<std::tuple<std::string, int, int64_t>>& offsets) {
  Partition* part = nullptr;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (!OwnedLocked(group)) return kErrNotCoordinator;
    auto git = groups_.find(group);
    if (git == groups_.end()) return kErrUnknownMember;
    Group& g = git->second;
    auto mit = g.members.find(member);
    if (mit == g.members.end()) return kErrUnknownMember;
    if (g.state == State::kRebalancing) return kErrRebalanceInProgress;
    if (generation != g.generation) return kErrIllegalGeneration;
    part = owned_[PartitionOf(group)];
  }
  // Durably record the commit in the replicated __offsets partition with
  // acks=all, *then* update the in-memory table.
  std::vector<std::string> keys, vals;
  std::vector<std::pair<std::string_view, std::string_view>> records;
  keys.reserve(offsets.size());
  vals.reserve(offsets.size());
  for (const auto& [topic, p, off] : offsets) {
    keys.push_back(EncodeKey(group, topic, p));
    std::string v;
    PutU64(&v, static_cast<uint64_t>(off));
    vals.push_back(std::move(v));
  }
  for (size_t i = 0; i < keys.size(); i++) records.emplace_back(keys[i], vals[i]);
  AppendResult res = part->AppendAsLeader(-1, 0, records, /*acks=*/-1);
  if (res.err == Ec::kNotLeader) return kErrNotCoordinator;
  if (res.err == Ec::kNotEnoughReplicas) return kErrNotEnoughReplicas;
  if (res.err != Ec::kNone) return kErrInvalid;
  Ec w = part->WaitCommitted(res.last_offset, cfg_.commit_timeout_ms);
  if (w == Ec::kNotLeader) return kErrNotCoordinator;
  if (w != Ec::kNone) return kErrTimedOut;
  {
    std::lock_guard<std::mutex> lk(mu_);
    auto git = groups_.find(group);
    if (git != groups_.end())
      for (const auto& [topic, p, off] : offsets) git->second.offsets[{topic, p}] = off;
  }
  return kErrNone;
}

int Coordinator::FetchOffsets(const std::string& group,
                              const std::vector<std::pair<std::string, int>>& tps,
                              std::vector<int64_t>* out) {
  std::lock_guard<std::mutex> lk(mu_);
  if (!OwnedLocked(group)) return kErrNotCoordinator;
  out->clear();
  auto git = groups_.find(group);
  for (const auto& tp : tps) {
    int64_t v = -1;
    if (git != groups_.end()) {
      auto it = git->second.offsets.find(tp);
      if (it != git->second.offsets.end()) v = it->second;
    }
    out->push_back(v);
  }
  return kErrNone;
}

void Coordinator::Tick(int64_t now_ms) {
  std::lock_guard<std::mutex> lk(mu_);
  for (auto& [name, g] : groups_) {
    if (!OwnedLocked(name)) continue;
    bool evicted = false;
    for (auto it = g.members.begin(); it != g.members.end();) {
      if (now_ms - it->second.last_hb > it->second.session_ms) {
        LOGF("coordinator: group %s member %s session timed out", name.c_str(),
             it->first.c_str());
        it = g.members.erase(it);
        evicted = true;
      } else {
        ++it;
      }
    }
    if (evicted && g.state == State::kStable) StartRebalanceLocked(&g, now_ms);
    // A rebalance with no live joiner still terminates.
    if (g.state == State::kRebalancing && now_ms >= g.hard_deadline) FinalizeLocked(&g);
    if (evicted) cv_.notify_all();
  }
}

}  // namespace minikafka
