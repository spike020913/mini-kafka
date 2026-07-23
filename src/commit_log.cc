#include "commit_log.h"

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cinttypes>
#include <cstring>

#include "common.h"
#include "record.h"

#ifdef __APPLE__
#define fdatasync fsync  // macOS has no fdatasync
#endif

namespace minikafka {
namespace {

bool MkDirs(const std::string& dir) {
  std::string path;
  for (size_t i = 0; i <= dir.size(); i++) {
    if (i == dir.size() || dir[i] == '/') {
      if (!path.empty() && mkdir(path.c_str(), 0755) != 0 && errno != EEXIST) return false;
    }
    if (i < dir.size()) path += dir[i];
  }
  return true;
}

std::string SegmentPath(const std::string& dir, int64_t base) {
  char buf[64];
  snprintf(buf, sizeof(buf), "/%020" PRId64 ".log", base);
  return dir + buf;
}

// Positional write: segment fds have no meaningful file position (recovery
// scans use pread), so every write targets an explicit offset.
bool PWriteFull(int fd, const char* p, size_t n, int64_t off) {
  while (n > 0) {
    ssize_t w = pwrite(fd, p, n, off);
    if (w < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    p += w;
    off += w;
    n -= static_cast<size_t>(w);
  }
  return true;
}

// Iterates whole frames in fd over [0, size). Stops at the first torn or
// corrupt frame, or when cb returns false. Returns the byte length of the
// valid, consumed prefix.
int64_t ScanFrames(int fd, int64_t size,
                   const std::function<bool(int64_t pos, const RecordView&)>& cb) {
  static constexpr size_t kChunk = 512 * 1024;
  std::string buf;
  int64_t file_pos = 0;   // file offset corresponding to buf[0]
  size_t parse_pos = 0;   // next unparsed byte within buf
  int64_t consumed = 0;   // valid prefix length
  while (true) {
    // Drain all complete frames currently buffered.
    while (true) {
      RecordView v;
      ParseStatus st = ParseRecord(buf.data() + parse_pos, buf.size() - parse_pos, &v);
      if (st == ParseStatus::kOk) {
        if (!cb(file_pos + static_cast<int64_t>(parse_pos), v)) return consumed;
        parse_pos += v.frame_size;
        consumed = file_pos + static_cast<int64_t>(parse_pos);
      } else if (st == ParseStatus::kCorrupt) {
        return consumed;
      } else {
        break;  // incomplete: need more bytes
      }
    }
    // Compact and refill.
    buf.erase(0, parse_pos);
    file_pos += static_cast<int64_t>(parse_pos);
    parse_pos = 0;
    int64_t remaining = size - file_pos - static_cast<int64_t>(buf.size());
    if (remaining <= 0) return consumed;  // torn tail (partial frame at EOF)
    size_t want = static_cast<size_t>(std::min<int64_t>(remaining, kChunk));
    if (buf.size() >= 4) {  // grow enough for one oversized frame if needed
      size_t need = kFrameHeader + GetU32(buf.data());
      if (need > buf.size())
        want = static_cast<size_t>(
            std::min<int64_t>(remaining, std::max<int64_t>(want, need - buf.size())));
    }
    size_t old = buf.size();
    buf.resize(old + want);
    ssize_t r = pread(fd, &buf[old], want, file_pos + static_cast<int64_t>(old));
    if (r <= 0) {
      buf.resize(old);
      return consumed;
    }
    buf.resize(old + static_cast<size_t>(r));
  }
}

}  // namespace

CommitLog::~CommitLog() {
  for (auto& s : segments_)
    if (s->fd >= 0) close(s->fd);
}

bool CommitLog::Open(const std::string& dir, const ScanFn& on_record, std::string* err) {
  dir_ = dir;
  if (!MkDirs(dir)) {
    *err = "mkdir failed: " + dir;
    return false;
  }
  std::vector<int64_t> bases;
  if (DIR* d = opendir(dir.c_str())) {
    while (dirent* e = readdir(d)) {
      std::string name = e->d_name;
      if (name.size() == 24 && name.substr(20) == ".log")
        bases.push_back(strtoll(name.c_str(), nullptr, 10));
    }
    closedir(d);
  }
  std::sort(bases.begin(), bases.end());
  if (bases.empty()) bases.push_back(0);

  next_offset_ = bases[0];
  for (size_t i = 0; i < bases.size(); i++) {
    if (bases[i] != next_offset_) {  // crash during roll may leave an empty next segment
      LOGF("commitlog %s: dropping segment(s) after offset gap at %" PRId64, dir.c_str(), bases[i]);
      for (size_t j = i; j < bases.size(); j++) unlink(SegmentPath(dir, bases[j]).c_str());
      break;
    }
    if (!OpenSegment(SegmentPath(dir, bases[i]), bases[i], on_record, err)) return false;
    next_offset_ = segments_.back()->end;
  }
  return true;
}

bool CommitLog::OpenSegment(const std::string& path, int64_t base, const ScanFn& on_record,
                            std::string* err) {
  int fd = open(path.c_str(), O_RDWR | O_CREAT, 0644);
  if (fd < 0) {
    *err = "open failed: " + path;
    return false;
  }
  struct stat st;
  fstat(fd, &st);
  auto seg = std::make_unique<Segment>();
  seg->base = base;
  seg->end = base;
  seg->fd = fd;
  seg->index.emplace_back(base, 0);

  int64_t expect = base;
  int64_t last_indexed_pos = 0;
  Segment* s = seg.get();
  int64_t valid = ScanFrames(fd, st.st_size, [&](int64_t pos, const RecordView& v) {
    if (v.offset != expect) return false;  // continuity break: treat as corruption
    if (pos - last_indexed_pos >= kIndexIntervalBytes) {
      s->index.emplace_back(v.offset, pos);
      last_indexed_pos = pos;
    }
    if (on_record) {
      ScanRecord r{v.offset, v.producer_id, v.seq, v.key, v.value};
      on_record(r);
    }
    expect++;
    return true;
  });
  if (valid < st.st_size) {
    LOGF("commitlog %s: truncating torn/corrupt tail at byte %" PRId64 " (file size %" PRId64 ")",
         path.c_str(), valid, (int64_t)st.st_size);
    if (ftruncate(fd, valid) != 0) {
      *err = "ftruncate failed: " + path;
      return false;
    }
  }
  seg->size = valid;
  seg->end = expect;
  segments_.push_back(std::move(seg));
  return true;
}

bool CommitLog::RollSegment(std::string* err) {
  auto seg = std::make_unique<Segment>();
  std::string path = SegmentPath(dir_, next_offset_);
  seg->fd = open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
  if (seg->fd < 0) {
    *err = "open failed: " + path;
    return false;
  }
  seg->base = seg->end = next_offset_;
  seg->index.emplace_back(next_offset_, 0);
  segments_.push_back(std::move(seg));
  return true;
}

bool CommitLog::Append(const char* frames, size_t len, int64_t base_offset, int count,
                       std::string* err) {
  if (base_offset != next_offset_) {
    *err = "append offset mismatch";
    return false;
  }
  if (segments_.empty() || segments_.back()->size >= segment_bytes) {
    if (!RollSegment(err)) return false;
  }
  Segment* seg = segments_.back().get();
  if (!PWriteFull(seg->fd, frames, len, seg->size)) {
    *err = std::string("write failed: ") + strerror(errno);
    return false;
  }
  // Extend the sparse index by walking frame headers (no CRC work needed).
  int64_t pos = seg->size;
  int64_t off = base_offset;
  size_t p = 0;
  int64_t last_indexed_pos = seg->index.back().second;
  while (p + kFrameHeader <= len) {
    if (pos - last_indexed_pos >= kIndexIntervalBytes) {
      seg->index.emplace_back(off, pos);
      last_indexed_pos = pos;
    }
    size_t frame = kFrameHeader + GetU32(frames + p);
    p += frame;
    pos += static_cast<int64_t>(frame);
    off++;
  }
  seg->size += static_cast<int64_t>(len);
  seg->end += count;
  next_offset_ += count;
  return true;
}

CommitLog::Segment* CommitLog::FindSegment(int64_t offset) {
  for (auto it = segments_.rbegin(); it != segments_.rend(); ++it)
    if ((*it)->base <= offset) return it->get();
  return nullptr;
}

bool CommitLog::Locate(Segment* seg, int64_t offset, int64_t* pos_out, std::string* err) {
  // Sparse index: greatest entry <= offset, then hop frame headers forward.
  auto it = std::upper_bound(seg->index.begin(), seg->index.end(),
                             std::make_pair(offset, INT64_MAX));
  --it;  // index always holds (base, 0), so it is valid
  int64_t off = it->first;
  int64_t pos = it->second;
  while (off < offset) {
    char hdr[4];
    if (pread(seg->fd, hdr, 4, pos) != 4) {
      *err = "locate: short read";
      return false;
    }
    pos += static_cast<int64_t>(kFrameHeader + GetU32(hdr));
    off++;
    if (pos > seg->size) {
      *err = "locate: ran past segment end";
      return false;
    }
  }
  *pos_out = pos;
  return true;
}

bool CommitLog::Read(int64_t offset, size_t max_bytes, std::string* out, std::string* err) {
  out->clear();
  if (offset == next_offset_) return true;
  if (offset < start_offset() || offset > next_offset_) {
    *err = "offset out of range";
    return false;
  }
  Segment* seg = FindSegment(offset);
  if (!seg || offset >= seg->end) {  // offset sits at a segment boundary
    seg = nullptr;
    for (auto& s : segments_)
      if (offset >= s->base && offset < s->end) seg = s.get();
    if (!seg) return true;  // empty tail segment
  }
  int64_t pos;
  if (!Locate(seg, offset, &pos, err)) return false;
  // Always read at least a frame header so the at-least-one-frame guarantee
  // below can size an oversized first frame.
  size_t want = std::min<int64_t>(
      static_cast<int64_t>(std::max(max_bytes, kFrameHeader)), seg->size - pos);
  out->resize(want);
  ssize_t r = pread(seg->fd, &(*out)[0], want, pos);
  if (r < 0) {
    *err = "read failed";
    return false;
  }
  out->resize(static_cast<size_t>(r));
  // Trim to whole frames; always return at least the first frame.
  size_t good = 0;
  while (good + kFrameHeader <= out->size()) {
    size_t frame = kFrameHeader + GetU32(out->data() + good);
    if (good + frame > out->size()) break;
    good += frame;
  }
  if (good == 0 && !out->empty()) {
    // First frame exceeds max_bytes: fetch it whole.
    if (out->size() < kFrameHeader) {
      *err = "short frame header";
      return false;
    }
    size_t frame = kFrameHeader + GetU32(out->data());
    out->resize(frame);
    r = pread(seg->fd, &(*out)[0], frame, pos);
    if (r != static_cast<ssize_t>(frame)) {
      *err = "read failed (oversize frame)";
      return false;
    }
    good = frame;
  }
  out->resize(good);
  return true;
}

bool CommitLog::TruncateTo(int64_t offset, std::string* err) {
  if (offset >= next_offset_) return true;
  if (offset < start_offset()) {
    *err = "cannot truncate below log start";
    return false;
  }
  while (segments_.size() > 1 && segments_.back()->base >= offset) {
    Segment* s = segments_.back().get();
    close(s->fd);
    unlink(SegmentPath(dir_, s->base).c_str());
    segments_.pop_back();
  }
  Segment* seg = segments_.back().get();
  int64_t pos;
  if (offset <= seg->base) {
    pos = 0;
  } else if (!Locate(seg, offset, &pos, err)) {
    return false;
  }
  if (ftruncate(seg->fd, pos) != 0) {
    *err = "ftruncate failed";
    return false;
  }
  seg->size = pos;
  seg->end = std::max(seg->base, offset);
  while (seg->index.size() > 1 && seg->index.back().first >= offset) seg->index.pop_back();
  next_offset_ = seg->end;
  return true;
}

bool CommitLog::Scan(const ScanFn& fn, std::string* err) const {
  for (const auto& seg : segments_) {
    int64_t expect = seg->base;
    int64_t valid = ScanFrames(seg->fd, seg->size, [&](int64_t, const RecordView& v) {
      if (v.offset != expect) return false;
      ScanRecord r{v.offset, v.producer_id, v.seq, v.key, v.value};
      fn(r);
      expect++;
      return true;
    });
    if (valid != seg->size || expect != seg->end) {
      *err = "scan: log inconsistent";
      return false;
    }
  }
  return true;
}

void CommitLog::Flush() {
  if (!segments_.empty()) fdatasync(segments_.back()->fd);
}

}  // namespace minikafka
