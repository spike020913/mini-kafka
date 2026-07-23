// Pure controller decision logic (no protobuf/Redis dependencies so the unit
// tests can cover elections and assignment without a cluster).
#pragma once

#include <algorithm>
#include <set>
#include <string>
#include <vector>

namespace minikafka {

struct PartState {
  int leader = -1;
  int epoch = 0;
  std::vector<int> replicas;
  std::vector<int> isr;
};

// Round-robin replica placement: partition p gets brokers[(p+i) % n].
inline std::vector<std::vector<int>> AssignReplicas(std::vector<int> brokers,
                                                    int partitions, int rf) {
  std::sort(brokers.begin(), brokers.end());
  std::vector<std::vector<int>> out;
  const int n = static_cast<int>(brokers.size());
  for (int p = 0; p < partitions; p++) {
    std::vector<int> r;
    for (int i = 0; i < rf && i < n; i++) r.push_back(brokers[(p + i) % n]);
    out.push_back(std::move(r));
  }
  return out;
}

// Re-elects a leader when the current one is dead/offline. Clean election only
// considers ISR members: since HW <= min(LEO of ISR), any ISR member holds
// every committed record, so acked writes survive. With `unclean` set, a
// non-ISR replica may be chosen as a last resort (may lose acked data — off by
// default). Returns true if the state changed.
inline bool ReconcilePartition(PartState* p, const std::set<int>& alive, bool unclean) {
  if (p->leader >= 0 && alive.count(p->leader)) return false;  // healthy
  // Surviving ISR members, in ISR order.
  std::vector<int> live_isr;
  for (int b : p->isr)
    if (alive.count(b)) live_isr.push_back(b);
  if (!live_isr.empty()) {
    p->leader = live_isr[0];
    p->isr = live_isr;  // drop dead members on election (leader re-expands later)
    p->epoch++;
    return true;
  }
  if (unclean) {
    for (int b : p->replicas) {
      if (alive.count(b)) {
        p->leader = b;
        p->isr = {b};
        p->epoch++;
        return true;
      }
    }
  }
  if (p->leader != -1) {  // no candidate: partition goes offline
    p->leader = -1;
    p->epoch++;
    return true;
  }
  return false;
}

// FNV-1a; used to map a consumer group to an __offsets partition. Keep in sync
// with nothing: clients never compute this (they ask any broker for the
// coordinator via GetMetadata).
inline uint32_t Fnv1a(const std::string& s) {
  uint32_t h = 2166136261u;
  for (unsigned char c : s) {
    h ^= c;
    h *= 16777619u;
  }
  return h;
}

}  // namespace minikafka
