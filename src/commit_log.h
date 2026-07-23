// Segmented append-only commit log, one instance per partition replica.
//
// * Segments are files named <base_offset>.log; the last one is active.
// * A sparse in-memory index (offset -> file position, one entry per ~4 KiB)
//   is rebuilt on open. (Kafka persists .index files; we trade startup scan
//   time for simplicity.)
// * Recovery: sequentially validate CRC + offset continuity; the log is
//   truncated at the first torn/corrupt frame.
// * Durability: writes go to the OS page cache. A SIGKILLed broker loses
//   nothing (the page cache survives process death); surviving whole-machine
//   power loss requires --flush=always (fdatasync per append) or replication,
//   exactly the trade-off Kafka makes.
//
// Not thread-safe; Partition serializes access under its own mutex.
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace minikafka {

struct ScanRecord {
  int64_t offset;
  int64_t producer_id;
  uint32_t seq;
  std::string_view key;    // valid only during the callback
  std::string_view value;  // valid only during the callback
};
using ScanFn = std::function<void(const ScanRecord&)>;

class CommitLog {
 public:
  CommitLog() = default;
  ~CommitLog();
  CommitLog(const CommitLog&) = delete;
  CommitLog& operator=(const CommitLog&) = delete;

  // Opens (creating if needed) the log in `dir`, recovers, and replays every
  // valid record through `on_record` (used to rebuild producer-dedup state).
  bool Open(const std::string& dir, const ScanFn& on_record, std::string* err);

  // Appends pre-encoded frames whose offsets must start at next_offset().
  bool Append(const char* frames, size_t len, int64_t base_offset, int count,
              std::string* err);

  // Reads whole frames starting exactly at `offset` (< next_offset), up to
  // ~max_bytes but always at least one frame. offset == next_offset yields an
  // empty read. Returns false only on I/O or bounds errors.
  bool Read(int64_t offset, size_t max_bytes, std::string* out, std::string* err);

  // Drops all records with offset >= `offset`.
  bool TruncateTo(int64_t offset, std::string* err);

  // Replays [start_offset, next_offset) through `fn`.
  bool Scan(const ScanFn& fn, std::string* err) const;

  void Flush();  // fdatasync the active segment

  int64_t next_offset() const { return next_offset_; }
  int64_t start_offset() const { return 0; }  // no retention/compaction

  int64_t segment_bytes = 128 << 20;  // roll threshold (small in tests)

 private:
  struct Segment {
    int64_t base = 0;
    int64_t end = 0;    // next offset after the last record in this segment
    int fd = -1;
    int64_t size = 0;   // valid bytes
    // sparse index: (offset, file position); always contains (base, 0)
    std::vector<std::pair<int64_t, int64_t>> index;
  };

  bool OpenSegment(const std::string& path, int64_t base, const ScanFn& on_record,
                   std::string* err);
  bool RollSegment(std::string* err);
  Segment* FindSegment(int64_t offset);
  // Locates the exact file position of `offset` inside `seg` via the sparse
  // index plus a short forward scan of frame headers.
  bool Locate(Segment* seg, int64_t offset, int64_t* pos, std::string* err);

  std::string dir_;
  std::vector<std::unique_ptr<Segment>> segments_;
  int64_t next_offset_ = 0;
  static constexpr int64_t kIndexIntervalBytes = 4096;
};

}  // namespace minikafka
