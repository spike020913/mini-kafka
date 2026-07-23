// Log frame codec. The same byte layout is used on disk, in fetch responses,
// and in follower replication ("byte-identical log shipping"): a follower
// appends the leader's frames verbatim after CRC/offset validation, so the
// replica log is bit-for-bit the leader log.
//
// Frame layout (little-endian):
//   u32 body_len            bytes after the crc field (== 36 + klen + vlen)
//   u32 crc                 CRC-32 over the body
//   body:
//     u64 offset            assigned by the partition leader
//     i64 producer_id       -1 if idempotence disabled
//     u32 seq               producer sequence number (per producer,partition)
//     u64 timestamp_ms      leader wall clock (LogAppendTime semantics)
//     u32 klen, key bytes
//     u32 vlen, value bytes
#pragma once

#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

#include "crc32.h"

namespace minikafka {

constexpr size_t kFrameHeader = 8;                  // body_len + crc
constexpr size_t kBodyFixed = 8 + 8 + 4 + 8 + 4 + 4;  // 36
constexpr size_t kMaxFrameBody = 8u << 20;          // 8 MiB sanity bound

inline void PutU32(std::string* out, uint32_t v) { out->append(reinterpret_cast<const char*>(&v), 4); }
inline void PutU64(std::string* out, uint64_t v) { out->append(reinterpret_cast<const char*>(&v), 8); }
inline uint32_t GetU32(const char* p) { uint32_t v; std::memcpy(&v, p, 4); return v; }
inline uint64_t GetU64(const char* p) { uint64_t v; std::memcpy(&v, p, 8); return v; }

struct RecordView {
  int64_t offset;
  int64_t producer_id;
  uint32_t seq;
  int64_t timestamp_ms;
  std::string_view key;
  std::string_view value;
  size_t frame_size;  // total bytes consumed from the buffer
};

inline size_t FrameSize(size_t klen, size_t vlen) { return kFrameHeader + kBodyFixed + klen + vlen; }

inline void EncodeRecord(std::string* out, int64_t offset, int64_t pid, uint32_t seq,
                         int64_t ts_ms, std::string_view key, std::string_view value) {
  const uint32_t body_len = static_cast<uint32_t>(kBodyFixed + key.size() + value.size());
  PutU32(out, body_len);
  const size_t crc_pos = out->size();
  PutU32(out, 0);  // crc placeholder
  const size_t body_pos = out->size();
  PutU64(out, static_cast<uint64_t>(offset));
  PutU64(out, static_cast<uint64_t>(pid));
  PutU32(out, seq);
  PutU64(out, static_cast<uint64_t>(ts_ms));
  PutU32(out, static_cast<uint32_t>(key.size()));
  out->append(key.data(), key.size());
  PutU32(out, static_cast<uint32_t>(value.size()));
  out->append(value.data(), value.size());
  const uint32_t crc = Crc32(out->data() + body_pos, body_len);
  std::memcpy(&(*out)[crc_pos], &crc, 4);
}

enum class ParseStatus { kOk, kIncomplete, kCorrupt };

// Parses one frame at buf[0..len). kIncomplete = truncated tail (normal after a
// crash mid-write); kCorrupt = CRC/bounds mismatch. Both cause log truncation
// during recovery; kCorrupt is fatal when seen in a fetch response.
inline ParseStatus ParseRecord(const char* buf, size_t len, RecordView* out) {
  if (len < kFrameHeader) return ParseStatus::kIncomplete;
  const uint32_t body_len = GetU32(buf);
  if (body_len < kBodyFixed || body_len > kMaxFrameBody) return ParseStatus::kCorrupt;
  if (len < kFrameHeader + body_len) return ParseStatus::kIncomplete;
  const uint32_t crc = GetU32(buf + 4);
  const char* body = buf + kFrameHeader;
  if (Crc32(body, body_len) != crc) return ParseStatus::kCorrupt;
  RecordView v;
  v.offset = static_cast<int64_t>(GetU64(body));
  v.producer_id = static_cast<int64_t>(GetU64(body + 8));
  v.seq = GetU32(body + 16);
  v.timestamp_ms = static_cast<int64_t>(GetU64(body + 20));
  const uint32_t klen = GetU32(body + 28);
  if (kBodyFixed + klen > body_len) return ParseStatus::kCorrupt;
  v.key = std::string_view(body + 32, klen);
  const uint32_t vlen = GetU32(body + 32 + klen);
  if (kBodyFixed + klen + vlen != body_len) return ParseStatus::kCorrupt;
  v.value = std::string_view(body + 32 + klen + 4, vlen);
  v.frame_size = kFrameHeader + body_len;
  *out = v;
  return ParseStatus::kOk;
}

}  // namespace minikafka
