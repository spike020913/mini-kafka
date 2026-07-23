#include "partition.h"

#include <unistd.h>

#include <algorithm>
#include <cinttypes>
#include <cstdio>

#include "record.h"

namespace minikafka {
namespace {
bool Contains(const std::vector<int>& v, int x) {
  return std::find(v.begin(), v.end(), x) != v.end();
}
}  // namespace

bool Partition::Open(const std::string& dir, const PartitionConfig& cfg, std::string* err) {
  std::lock_guard<std::mutex> lk(mu_);
  cfg_ = cfg;
  dir_ = dir;
  log_.segment_bytes = cfg.segment_bytes;
  // Rebuild producer-dedup state while recovering the log (Kafka snapshots
  // this; a full replay keeps the code small and is exact).
  auto hook = [this](const ScanRecord& r) {
    if (r.producer_id >= 0) {
      auto& st = producers_[r.producer_id];
      st.last_seq = static_cast<int64_t>(r.seq);
      st.last_base_seq = static_cast<int64_t>(r.seq);
      st.last_base_offset = r.offset;
      st.last_count = 1;
    }
  };
  if (!log_.Open(dir, hook, err)) return false;
  // HW floor from the checkpoint: never expose more than we knew was
  // committed before the restart (prevents phantom reads after failover).
  hw_ = std::min(ReadHwCheckpoint(), log_.next_offset());
  return true;
}

// ---------------- leader path ----------------

AppendResult Partition::AppendAsLeader(
    int64_t pid, int64_t base_seq,
    const std::vector<std::pair<std::string_view, std::string_view>>& records, int acks) {
  std::lock_guard<std::mutex> lk(mu_);
  if (!is_leader_) return {Ec::kNotLeader, -1, -1};
  const int n = static_cast<int>(records.size());
  if (n == 0) return {Ec::kInvalidRequest, -1, -1};

  // Idempotence: accept exactly last_seq+1; ack duplicates without appending.
  if (pid >= 0) {
    auto it = producers_.find(pid);
    if (it != producers_.end()) {
      const ProducerState& st = it->second;
      if (base_seq + n - 1 <= st.last_seq) {
        if (base_seq == st.last_base_seq && n == st.last_count)
          return {Ec::kNone, st.last_base_offset, st.last_base_offset + n - 1};
        // Duplicate of an older batch: acked, offsets unknown (-1). last_offset
        // covers everything this producer wrote so an acks=all waiter still
        // waits for real commitment before acking.
        return {Ec::kNone, -1, st.last_base_offset + st.last_count - 1};
      }
      if (base_seq != st.last_seq + 1) return {Ec::kOutOfOrderSequence, -1, -1};
    }
  }

  // Effective min.insync is capped by the replication factor so rf=1 topics
  // remain usable with acks=all.
  const int min_isr =
      std::min<int>(cfg_.min_insync, std::max<int>(1, static_cast<int>(replicas_.size())));
  if (acks == -1 && static_cast<int>(isr_.size()) < min_isr)
    return {Ec::kNotEnoughReplicas, -1, -1};
  // Backpressure: cap bytes sitting between HW and LEO.
  if (unreplicated_bytes_ > cfg_.max_unreplicated_bytes) return {Ec::kBusy, -1, -1};

  const int64_t base = log_.next_offset();
  const int64_t ts = WallMs();
  std::string frames;
  frames.reserve(records.size() * 64);
  for (int i = 0; i < n; i++)
    EncodeRecord(&frames, base + i, pid, static_cast<uint32_t>(base_seq + i), ts,
                 records[i].first, records[i].second);

  std::string err;
  if (!log_.Append(frames.data(), frames.size(), base, n, &err)) {
    LOGF("partition %s: append failed: %s", dir_.c_str(), err.c_str());
    return {Ec::kInvalidRequest, -1, -1};
  }
  if (cfg_.flush_each_append) log_.Flush();

  if (pid >= 0) {
    ProducerState& st = producers_[pid];
    st.last_seq = base_seq + n - 1;
    st.last_base_seq = base_seq;
    st.last_base_offset = base;
    st.last_count = n;
  }
  pending_bytes_.emplace_back(base + n - 1, static_cast<int64_t>(frames.size()));
  unreplicated_bytes_ += static_cast<int64_t>(frames.size());

  MaybeAdvanceHwLocked();  // covers ISR == {leader}
  cv_.notify_all();        // wake long-polling replica fetches
  return {Ec::kNone, base, base + n - 1};
}

Ec Partition::WaitCommitted(int64_t offset, int timeout_ms) {
  std::unique_lock<std::mutex> lk(mu_);
  const int e0 = epoch_;
  cv_.wait_for(lk, std::chrono::milliseconds(timeout_ms),
               [&] { return hw_ > offset || epoch_ != e0 || !is_leader_; });
  if (hw_ > offset) return Ec::kNone;
  if (epoch_ != e0 || !is_leader_) return Ec::kNotLeader;
  return Ec::kRequestTimedOut;
}

FetchResult Partition::FetchFrom(int64_t offset, size_t max_bytes, int replica_id,
                                 int req_epoch) {
  std::lock_guard<std::mutex> lk(mu_);
  FetchResult res;
  res.hw = hw_;
  res.leo = log_.next_offset();
  res.epoch = epoch_;
  if (!is_leader_) {
    res.err = Ec::kNotLeader;
    return res;
  }

  if (replica_id >= 0) {  // ---- follower replication fetch ----
    if (req_epoch != epoch_) {
      res.err = Ec::kFencedLeaderEpoch;
      return res;
    }
    if (offset > res.leo) {  // follower log is longer than ours: it must truncate
      res.err = Ec::kOffsetOutOfRange;
      return res;
    }
    Follower& f = followers_[replica_id];
    f.leo = std::max(f.leo, offset);  // fetch at N acknowledges [0, N)
    if (offset >= res.leo) f.last_caught_up_ms = NowMs();
    MaybeAdvanceHwLocked();
    res.hw = hw_;
    std::string err;
    if (!log_.Read(offset, max_bytes, &res.frames, &err)) {
      res.err = Ec::kOffsetOutOfRange;
      return res;
    }
    return res;
  }

  // ---- consumer fetch: never expose offsets at/above HW ----
  if (offset > res.leo) {
    res.err = Ec::kOffsetOutOfRange;
    return res;
  }
  if (offset >= hw_) return res;  // nothing committed yet: empty fetch
  std::string err;
  if (!log_.Read(offset, max_bytes, &res.frames, &err)) {
    res.err = Ec::kOffsetOutOfRange;
    return res;
  }
  size_t good = 0;  // trim any frame at/above HW
  while (good + kFrameHeader <= res.frames.size()) {
    const size_t fsz = kFrameHeader + GetU32(res.frames.data() + good);
    const int64_t off =
        static_cast<int64_t>(GetU64(res.frames.data() + good + kFrameHeader));
    if (off >= hw_ || good + fsz > res.frames.size()) break;
    good += fsz;
  }
  res.frames.resize(good);
  return res;
}

void Partition::AwaitData(int64_t offset, bool replica, int max_wait_ms) {
  std::unique_lock<std::mutex> lk(mu_);
  const int e0 = epoch_;
  const bool l0 = is_leader_;
  cv_.wait_for(lk, std::chrono::milliseconds(max_wait_ms), [&] {
    const int64_t limit = replica ? log_.next_offset() : hw_;
    return offset < limit || epoch_ != e0 || is_leader_ != l0;
  });
}

// ---------------- follower path ----------------

Ec Partition::AppendAsFollower(const std::string& frames, int64_t leader_hw, int req_epoch) {
  std::lock_guard<std::mutex> lk(mu_);
  if (is_leader_) return Ec::kNotLeader;
  if (req_epoch != epoch_) return Ec::kFencedLeaderEpoch;

  if (!frames.empty()) {
    // Validate CRCs and offset continuity before touching the log.
    int64_t expect = log_.next_offset();
    const int64_t base = expect;
    int count = 0;
    size_t pos = 0;
    std::vector<ScanRecord> recs;
    while (pos < frames.size()) {
      RecordView v;
      if (ParseRecord(frames.data() + pos, frames.size() - pos, &v) != ParseStatus::kOk)
        return Ec::kInvalidRequest;
      if (v.offset != expect) return Ec::kInvalidRequest;
      recs.push_back({v.offset, v.producer_id, v.seq, v.key, v.value});
      expect++;
      count++;
      pos += v.frame_size;
    }
    std::string err;
    if (!log_.Append(frames.data(), frames.size(), base, count, &err)) {
      LOGF("partition %s: follower append failed: %s", dir_.c_str(), err.c_str());
      return Ec::kInvalidRequest;
    }
    if (cfg_.flush_each_append) log_.Flush();
    // Keep dedup state in lockstep with the log so a promoted follower keeps
    // fencing duplicates.
    for (const auto& r : recs) {
      if (r.producer_id >= 0) {
        ProducerState& st = producers_[r.producer_id];
        st.last_seq = static_cast<int64_t>(r.seq);
        st.last_base_seq = static_cast<int64_t>(r.seq);
        st.last_base_offset = r.offset;
        st.last_count = 1;
      }
    }
  }
  const int64_t new_hw = std::min(leader_hw, log_.next_offset());
  if (new_hw > hw_) {
    hw_ = new_hw;
    hw_dirty_ = true;
  }
  cv_.notify_all();
  return Ec::kNone;
}

Ec Partition::TruncateAndReset(int64_t to_offset) {
  std::lock_guard<std::mutex> lk(mu_);
  if (is_leader_) return Ec::kNotLeader;
  std::string err;
  if (!log_.TruncateTo(to_offset, &err)) {
    LOGF("partition %s: truncate to %" PRId64 " failed: %s", dir_.c_str(), to_offset,
         err.c_str());
    return Ec::kInvalidRequest;
  }
  hw_ = std::min(hw_, log_.next_offset());
  // Dedup state may now certify sequences for records we just dropped; rebuild
  // it from what actually remains in the log.
  producers_.clear();
  log_.Scan(
      [this](const ScanRecord& r) {
        if (r.producer_id >= 0) {
          ProducerState& st = producers_[r.producer_id];
          st.last_seq = static_cast<int64_t>(r.seq);
          st.last_base_seq = static_cast<int64_t>(r.seq);
          st.last_base_offset = r.offset;
          st.last_count = 1;
        }
      },
      &err);
  LOGF("partition %s: truncated to %" PRId64, dir_.c_str(), to_offset);
  return Ec::kNone;
}

// ---------------- role transitions ----------------

void Partition::BecomeLeader(int epoch, const std::vector<int>& replicas,
                             const std::vector<int>& isr) {
  std::lock_guard<std::mutex> lk(mu_);
  if (epoch < epoch_) return;  // stale metadata
  const bool already = is_leader_ && epoch_ == epoch;
  epoch_ = epoch;
  is_leader_ = true;
  replicas_ = replicas;
  isr_ = isr;
  if (!already) {
    InitFollowersLocked();
    pending_bytes_.clear();
    unreplicated_bytes_ = 0;
  }
  MaybeAdvanceHwLocked();
  cv_.notify_all();
}

void Partition::BecomeFollower(int epoch) {
  std::lock_guard<std::mutex> lk(mu_);
  if (epoch < epoch_) return;
  epoch_ = epoch;
  is_leader_ = false;
  followers_.clear();
  pending_bytes_.clear();
  unreplicated_bytes_ = 0;
  cv_.notify_all();  // fail acks=all waiters with NOT_LEADER
}

void Partition::ApplyIsr(int epoch, const std::vector<int>& isr) {
  std::lock_guard<std::mutex> lk(mu_);
  if (epoch != epoch_ || !is_leader_) return;
  isr_ = isr;
  MaybeAdvanceHwLocked();
  cv_.notify_all();
}

Partition::IsrChange Partition::CheckIsr(int64_t now_ms, int64_t lag_ms) {
  std::lock_guard<std::mutex> lk(mu_);
  IsrChange out;
  if (!is_leader_) return out;
  const int64_t cur_leo = log_.next_offset();
  std::vector<int> next = {cfg_.broker_id};
  for (int b : replicas_) {
    if (b == cfg_.broker_id) continue;
    auto it = followers_.find(b);
    const bool in_isr = Contains(isr_, b);
    if (it == followers_.end()) {
      if (in_isr) continue;  // no progress ever recorded: drop
      continue;
    }
    const Follower& f = it->second;
    const bool caught_now = f.leo >= cur_leo;
    const bool fresh = now_ms - f.last_caught_up_ms <= lag_ms;
    if (in_isr ? (caught_now || fresh) : caught_now) next.push_back(b);
  }
  std::sort(next.begin(), next.end());
  std::vector<int> cur = isr_;
  std::sort(cur.begin(), cur.end());
  if (next != cur) {
    out.want = true;
    out.isr = next;
    out.epoch = epoch_;
  }
  return out;
}

// ---------------- internals ----------------

void Partition::InitFollowersLocked() {
  followers_.clear();
  const int64_t now = NowMs();
  for (int b : replicas_)
    if (b != cfg_.broker_id) followers_[b] = Follower{-1, now};  // grace period
}

void Partition::MaybeAdvanceHwLocked() {
  if (!is_leader_) return;
  int64_t candidate = log_.next_offset();
  for (int b : isr_) {
    if (b == cfg_.broker_id) continue;
    auto it = followers_.find(b);
    if (it == followers_.end() || it->second.leo < 0) return;  // unknown: no advance
    candidate = std::min(candidate, it->second.leo);
  }
  if (candidate > hw_) {
    hw_ = candidate;
    hw_dirty_ = true;
    ReleaseBudgetLocked();
    cv_.notify_all();  // wake acks=all waiters and consumer long-polls
  }
}

void Partition::ReleaseBudgetLocked() {
  while (!pending_bytes_.empty() && pending_bytes_.front().first < hw_) {
    unreplicated_bytes_ -= pending_bytes_.front().second;
    pending_bytes_.pop_front();
  }
}

// ---------------- misc ----------------

int64_t Partition::hw() const { std::lock_guard<std::mutex> lk(mu_); return hw_; }
int64_t Partition::leo() const { std::lock_guard<std::mutex> lk(mu_); return log_.next_offset(); }
int Partition::epoch() const { std::lock_guard<std::mutex> lk(mu_); return epoch_; }
bool Partition::is_leader() const { std::lock_guard<std::mutex> lk(mu_); return is_leader_; }
std::vector<int> Partition::isr() const { std::lock_guard<std::mutex> lk(mu_); return isr_; }

void Partition::Flush() {
  std::lock_guard<std::mutex> lk(mu_);
  log_.Flush();
  WriteHwCheckpointLocked();
}

void Partition::MaybeCheckpointHw() {
  std::lock_guard<std::mutex> lk(mu_);
  if (!hw_dirty_) return;
  WriteHwCheckpointLocked();
  hw_dirty_ = false;
}

bool Partition::ScanAll(const ScanFn& fn, std::string* err) {
  std::lock_guard<std::mutex> lk(mu_);
  return log_.Scan(fn, err);
}

void Partition::WriteHwCheckpointLocked() {
  const std::string tmp = dir_ + "/hw.chk.tmp";
  if (FILE* f = fopen(tmp.c_str(), "w")) {
    fprintf(f, "%" PRId64 "\n", hw_);
    fclose(f);
    rename(tmp.c_str(), (dir_ + "/hw.chk").c_str());
  }
}

int64_t Partition::ReadHwCheckpoint() {
  int64_t v = 0;
  if (FILE* f = fopen((dir_ + "/hw.chk").c_str(), "r")) {
    if (fscanf(f, "%" SCNd64, &v) != 1) v = 0;
    fclose(f);
  }
  return v;
}

}  // namespace minikafka
