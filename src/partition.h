// One replica of one topic-partition. Holds the commit log plus all
// replication state, and enforces the core invariants:
//
//   * HW (high watermark) = first uncommitted offset. Committed = replicated
//     to every ISR member. Consumers may only read below HW; acks=all waits
//     until the batch is below HW.
//   * HW <= min(LEO of every ISR member) at all times, and elections pick an
//     ISR member, so an acked write survives any clean leader failover.
//   * Idempotence: per (producer_id) the leader accepts only last_seq+1;
//     retries of already-appended batches are acked without re-appending.
//   * Backpressure: bytes between HW and LEO (appended but not fully
//     replicated) are capped; producers get BUSY beyond the budget.
//
// Thread-safe; every public method locks the partition mutex.
#pragma once

#include <condition_variable>
#include <deque>
#include <map>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "commit_log.h"
#include "common.h"

namespace minikafka {

struct PartitionConfig {
  int broker_id = 0;
  int min_insync = 2;                              // for acks=all
  int64_t max_unreplicated_bytes = 64 << 20;       // BUSY beyond this
  bool flush_each_append = false;                  // fdatasync per append
  int64_t segment_bytes = 128 << 20;
};

struct AppendResult {
  Ec err = Ec::kNone;
  int64_t base_offset = -1;
  int64_t last_offset = -1;
};

struct FetchResult {
  Ec err = Ec::kNone;
  std::string frames;
  int64_t hw = 0;
  int64_t leo = 0;
  int epoch = 0;
};

class Partition {
 public:
  bool Open(const std::string& dir, const PartitionConfig& cfg, std::string* err);

  // ---- leader path ----
  AppendResult AppendAsLeader(
      int64_t pid, int64_t base_seq,
      const std::vector<std::pair<std::string_view, std::string_view>>& records, int acks);
  // Blocks until `offset` is committed (hw > offset), leadership is lost, or timeout.
  Ec WaitCommitted(int64_t offset, int timeout_ms);
  // Serves consumers (replica_id = -1, bounded by HW) and follower replication
  // (replica_id >= 0, bounded by LEO; also advances follower progress -> HW).
  FetchResult FetchFrom(int64_t offset, size_t max_bytes, int replica_id, int req_epoch);
  // Long-poll support: waits until data is visible past `offset`, a role/epoch
  // change occurs, or the timeout expires.
  void AwaitData(int64_t offset, bool replica, int max_wait_ms);

  // ---- follower path ----
  Ec AppendAsFollower(const std::string& frames, int64_t leader_hw, int req_epoch);
  // On divergence (leader returned OFFSET_OUT_OF_RANGE): truncate the tail and
  // rebuild producer-dedup state from the log so it can never certify a
  // sequence for a record that was truncated away.
  Ec TruncateAndReset(int64_t to_offset);

  // ---- role transitions (driven by cluster metadata) ----
  void BecomeLeader(int epoch, const std::vector<int>& replicas, const std::vector<int>& isr);
  void BecomeFollower(int epoch);
  void ApplyIsr(int epoch, const std::vector<int>& isr);

  // ---- ISR management (polled by a broker background thread) ----
  struct IsrChange {
    bool want = false;
    std::vector<int> isr;
    int epoch = 0;
  };
  // Proposes shrinking (followers that stopped fetching / lag too long) or
  // expanding (a follower caught back up to LEO) the ISR. The broker sends the
  // proposal to the controller via AlterIsr; the epoch fences zombie leaders.
  IsrChange CheckIsr(int64_t now_ms, int64_t lag_ms);

  // ---- misc ----
  int64_t hw() const;
  int64_t leo() const;
  int epoch() const;
  bool is_leader() const;
  std::vector<int> isr() const;
  void Flush();
  void MaybeCheckpointHw();               // persists HW if it moved (crash safety)
  bool ScanAll(const ScanFn& fn, std::string* err);  // offsets-topic replay

 private:
  struct Follower {
    int64_t leo = -1;               // unknown until its first fetch
    int64_t last_caught_up_ms = 0;  // last moment it was at leader LEO
  };

  void MaybeAdvanceHwLocked();
  void ReleaseBudgetLocked();
  void InitFollowersLocked();
  void WriteHwCheckpointLocked();
  int64_t ReadHwCheckpoint();

  mutable std::mutex mu_;
  std::condition_variable cv_;  // notified on append / HW advance / role change
  CommitLog log_;
  PartitionConfig cfg_;
  std::string dir_;

  int64_t hw_ = 0;
  bool hw_dirty_ = false;
  int epoch_ = 0;
  bool is_leader_ = false;
  std::vector<int> replicas_;
  std::vector<int> isr_;
  std::map<int, Follower> followers_;  // leader-side view, keyed by broker id

  struct ProducerState {
    int64_t last_seq = -1;
    int64_t last_base_seq = -1;
    int64_t last_base_offset = -1;
    int last_count = 0;
  };
  std::unordered_map<int64_t, ProducerState> producers_;

  // (last_offset, bytes) of appended-but-not-yet-committed batches.
  std::deque<std::pair<int64_t, int64_t>> pending_bytes_;
  int64_t unreplicated_bytes_ = 0;
};

}  // namespace minikafka
