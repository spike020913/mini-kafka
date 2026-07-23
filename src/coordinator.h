// Consumer-group coordinator. The coordinator for group G is the leader of
// __offsets partition (fnv1a(G) % N) — exactly Kafka's design — so coordinator
// failover rides on partition leader failover for free:
//
//   * Committed offsets are records in the replicated __offsets partition
//     (key = group/topic/partition, value = offset), written with acks=all.
//     A new coordinator rebuilds the offset table by replaying that partition.
//   * Group membership is in-memory only: after coordinator failover members
//     are fenced (UNKNOWN_MEMBER) and rejoin, then resume from committed
//     offsets. (Kafka also persists membership metadata; we document the
//     simplification — the delivery guarantee is unchanged.)
//   * Rebalancing is eager and server-driven: any membership change bumps the
//     generation; commits and heartbeats carrying a stale generation are
//     rejected, which fences zombie consumers from overwriting offsets after
//     their partitions were reassigned.
//
// Error codes returned as ints matching the proto Err enum (kept dep-free for
// unit tests).
#pragma once

#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <tuple>
#include <vector>

#include "assignment.h"
#include "cluster_logic.h"
#include "partition.h"

namespace minikafka {

// proto Err values used here (dep-free mirror)
enum : int {
  kErrNone = 0,
  kErrNotEnoughReplicas = 5,
  kErrTimedOut = 6,
  kErrNotCoordinator = 8,
  kErrRebalanceInProgress = 9,
  kErrIllegalGeneration = 10,
  kErrUnknownMember = 11,
  kErrInvalid = 15,
};

class Coordinator {
 public:
  struct Config {
    int broker_id = 0;
    int offsets_partitions = 4;
    int rebalance_settle_ms = 500;   // batch joins arriving close together
    int rebalance_max_ms = 10000;    // give-up deadline for stragglers
    int commit_timeout_ms = 5000;
  };
  // Resolves partition counts for subscribed topics (reads the metadata cache;
  // must not re-enter the coordinator).
  using PartitionCountsFn =
      std::function<std::map<std::string, int>(const std::set<std::string>&)>;

  void Init(const Config& cfg, PartitionCountsFn counts_fn);

  int PartitionOf(const std::string& group) const {
    return static_cast<int>(Fnv1a(group) % static_cast<uint32_t>(cfg_.offsets_partitions));
  }

  // Metadata application hook: this broker gained/lost leadership of an
  // __offsets partition. Gaining triggers an offset-table replay.
  void OnOffsetsPartition(int idx, Partition* p, bool leader);

  struct JoinResult {
    int err = kErrNone;
    std::string member_id;
    int generation = 0;
    std::vector<std::pair<std::string, int>> assignment;
  };
  JoinResult Join(const std::string& group, std::string member_id,
                  const std::set<std::string>& topics, int session_ms);
  int Heartbeat(const std::string& group, const std::string& member, int generation);
  int Leave(const std::string& group, const std::string& member);
  int Commit(const std::string& group, const std::string& member, int generation,
             const std::vector<std::tuple<std::string, int, int64_t>>& offsets);
  int FetchOffsets(const std::string& group,
                   const std::vector<std::pair<std::string, int>>& tps,
                   std::vector<int64_t>* out);

  void Tick(int64_t now_ms);  // evict dead members, finalize stuck rebalances

 private:
  struct Member {
    std::set<std::string> topics;
    int session_ms = 10000;
    int64_t last_hb = 0;
    bool joined_round = false;
    std::vector<std::pair<std::string, int>> assignment;
  };
  enum class State { kEmpty, kStable, kRebalancing };
  struct Group {
    State state = State::kEmpty;
    int generation = 0;
    std::map<std::string, Member> members;
    std::map<std::pair<std::string, int>, int64_t> offsets;
    int64_t settle_at = 0;
    int64_t hard_deadline = 0;
  };

  bool OwnedLocked(const std::string& group) const;
  void StartRebalanceLocked(Group* g, int64_t now);
  void FinalizeLocked(Group* g);
  void DropGroupsOfLocked(int idx);

  static std::string EncodeKey(const std::string& group, const std::string& topic,
                               int part);
  static bool DecodeKey(std::string_view key, std::string* group, std::string* topic,
                        int* part);

  Config cfg_;
  PartitionCountsFn counts_fn_;
  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::map<int, Partition*> owned_;  // __offsets partition -> local leader replica
  std::set<int> loading_;            // replay in progress: reject with NOT_COORDINATOR
  std::map<std::string, Group> groups_;
};

}  // namespace minikafka
