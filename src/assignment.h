// Pure partition-assignment logic for consumer groups (unit-testable without
// a cluster). Subscription-aware round-robin: walk all (topic, partition)
// pairs in sorted order and hand each to the subscribed member that currently
// holds the fewest partitions (ties broken by member id) — balanced and
// deterministic.
#pragma once

#include <algorithm>
#include <map>
#include <set>
#include <string>
#include <vector>

namespace minikafka {

struct MemberSub {
  std::string id;
  std::set<std::string> topics;
};

inline std::map<std::string, std::vector<std::pair<std::string, int>>> AssignPartitions(
    std::vector<MemberSub> members, const std::map<std::string, int>& partition_counts) {
  std::map<std::string, std::vector<std::pair<std::string, int>>> out;
  std::sort(members.begin(), members.end(),
            [](const MemberSub& a, const MemberSub& b) { return a.id < b.id; });
  for (const auto& m : members) out[m.id];  // every member appears, even if empty
  for (const auto& [topic, count] : partition_counts) {
    for (int p = 0; p < count; p++) {
      const MemberSub* best = nullptr;
      for (const auto& m : members) {
        if (!m.topics.count(topic)) continue;
        if (!best || out[m.id].size() < out[best->id].size()) best = &m;
      }
      if (best) out[best->id].emplace_back(topic, p);
    }
  }
  return out;
}

}  // namespace minikafka
