// Shared small utilities. Keep this header dependency-free (no gRPC/Redis).
#pragma once

#include <chrono>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <string>

namespace minikafka {

inline int64_t NowMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

inline int64_t WallMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

// Error codes shared by the dependency-free core (mirrors proto enum Err so the
// core modules stay compilable/testable without generated protobuf code).
enum class Ec : int {
  kNone = 0,
  kUnknownTopicOrPartition = 1,
  kNotLeader = 2,
  kOffsetOutOfRange = 3,
  kOutOfOrderSequence = 4,
  kNotEnoughReplicas = 5,
  kRequestTimedOut = 6,
  kBusy = 7,
  kFencedLeaderEpoch = 13,
  kInvalidRequest = 15,
};

#define LOGF(fmt, ...)                                                       \
  do {                                                                       \
    std::fprintf(stderr, "[%lld] " fmt "\n", (long long)minikafka::WallMs(), \
                 ##__VA_ARGS__);                                             \
    std::fflush(stderr);                                                     \
  } while (0)

}  // namespace minikafka
