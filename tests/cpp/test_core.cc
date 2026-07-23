// Unit tests for the dependency-free core: record codec, commit log
// (recovery, truncation, segments), partition (dedup, HW/ISR, follower
// truncation), controller election logic, and group assignment.
// Build: part of CMake (`ctest`), or directly with g++ -std=c++17 -Isrc
// tests/cpp/test_core.cc src/commit_log.cc src/partition.cc -o mk_unit_tests
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include "assignment.h"
#include "cluster_logic.h"
#include "commit_log.h"
#include "common.h"
#include "partition.h"
#include "record.h"

using namespace minikafka;

static int g_checks = 0;
#define CHECK(cond)                                                         \
  do {                                                                      \
    g_checks++;                                                             \
    if (!(cond)) {                                                          \
      std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);  \
      std::exit(1);                                                         \
    }                                                                       \
  } while (0)
#define CHECK_EQ(a, b)                                                        \
  do {                                                                        \
    g_checks++;                                                               \
    auto va = (a);                                                            \
    auto vb = (b);                                                            \
    if (!(va == vb)) {                                                        \
      std::fprintf(stderr, "FAIL %s:%d: %s == %s (%lld vs %lld)\n", __FILE__, \
                   __LINE__, #a, #b, (long long)va, (long long)vb);           \
      std::exit(1);                                                           \
    }                                                                         \
  } while (0)

static std::string g_root;
static std::string TestDir(const std::string& name) { return g_root + "/" + name; }

// ---------------- record codec ----------------

static void TestRecordCodec() {
  std::string buf;
  EncodeRecord(&buf, 5, 42, 7, 1700000000000LL, "k1", "hello");
  EncodeRecord(&buf, 6, -1, 0, 1700000000001LL, "", "world");
  RecordView v;
  CHECK(ParseRecord(buf.data(), buf.size(), &v) == ParseStatus::kOk);
  CHECK_EQ(v.offset, 5);
  CHECK_EQ(v.producer_id, 42);
  CHECK_EQ(v.seq, 7u);
  CHECK(v.key == "k1" && v.value == "hello");
  RecordView v2;
  CHECK(ParseRecord(buf.data() + v.frame_size, buf.size() - v.frame_size, &v2) ==
        ParseStatus::kOk);
  CHECK_EQ(v2.offset, 6);
  CHECK_EQ(v2.producer_id, -1);
  CHECK(v2.key.empty() && v2.value == "world");
  // Torn tail -> kIncomplete; flipped byte -> kCorrupt.
  CHECK(ParseRecord(buf.data(), v.frame_size - 1, &v2) == ParseStatus::kIncomplete);
  std::string bad = buf;
  bad[kFrameHeader + 20] ^= 0x1;
  CHECK(ParseRecord(bad.data(), bad.size(), &v2) == ParseStatus::kCorrupt);

  // Golden bytes for the Python cross-language test (tests/golden.bin).
  const char* golden_path = getenv("MK_WRITE_GOLDEN");
  if (golden_path) {
    FILE* f = fopen(golden_path, "wb");
    CHECK(f);
    fwrite(buf.data(), 1, buf.size(), f);
    fclose(f);
    std::printf("golden written to %s (%zu bytes)\n", golden_path, buf.size());
  }
}

// ---------------- commit log ----------------

static std::string MakeFrames(int64_t base, int n, int64_t pid = -1, int64_t seq0 = 0,
                              const std::string& val = "v") {
  std::string out;
  for (int i = 0; i < n; i++)
    EncodeRecord(&out, base + i, pid, static_cast<uint32_t>(seq0 + i), 123,
                 "k" + std::to_string(base + i), val);
  return out;
}

static int CountFrames(const std::string& buf, int64_t expect_first = -1) {
  int n = 0;
  size_t pos = 0;
  int64_t expect = expect_first;
  while (pos < buf.size()) {
    RecordView v;
    CHECK(ParseRecord(buf.data() + pos, buf.size() - pos, &v) == ParseStatus::kOk);
    if (expect >= 0) CHECK_EQ(v.offset, expect++);
    pos += v.frame_size;
    n++;
  }
  return n;
}

static void TestCommitLogBasic() {
  const std::string dir = TestDir("log_basic");
  {
    CommitLog log;
    std::string err;
    CHECK(log.Open(dir, nullptr, &err));
    CHECK_EQ(log.next_offset(), 0);
    std::string f1 = MakeFrames(0, 10);
    CHECK(log.Append(f1.data(), f1.size(), 0, 10, &err));
    CHECK_EQ(log.next_offset(), 10);
    std::string out;
    CHECK(log.Read(0, 1 << 20, &out, &err));
    CHECK_EQ(CountFrames(out, 0), 10);
    CHECK(log.Read(7, 1 << 20, &out, &err));
    CHECK_EQ(CountFrames(out, 7), 3);
    CHECK(log.Read(10, 1 << 20, &out, &err));  // read at LEO -> empty
    CHECK_EQ((int)out.size(), 0);
    // max_bytes smaller than one frame still returns exactly one frame.
    CHECK(log.Read(3, 1, &out, &err));
    CHECK_EQ(CountFrames(out, 3), 1);
  }
  {  // reopen: state recovered by scan
    CommitLog log;
    std::string err;
    int scanned = 0;
    CHECK(log.Open(dir, [&](const ScanRecord&) { scanned++; }, &err));
    CHECK_EQ(log.next_offset(), 10);
    CHECK_EQ(scanned, 10);
  }
}

static void TestCommitLogRecovery() {
  const std::string dir = TestDir("log_recover");
  std::string err;
  {
    CommitLog log;
    CHECK(log.Open(dir, nullptr, &err));
    std::string f = MakeFrames(0, 5);
    CHECK(log.Append(f.data(), f.size(), 0, 5, &err));
    log.Flush();
  }
  // Simulate a torn write: append half a frame to the segment file.
  {
    std::string path = dir + "/00000000000000000000.log";
    FILE* f = fopen(path.c_str(), "ab");
    CHECK(f);
    std::string torn = MakeFrames(5, 1);
    fwrite(torn.data(), 1, torn.size() / 2, f);
    fclose(f);
  }
  {
    CommitLog log;
    CHECK(log.Open(dir, nullptr, &err));
    CHECK_EQ(log.next_offset(), 5);  // torn tail truncated
    std::string f = MakeFrames(5, 2);
    CHECK(log.Append(f.data(), f.size(), 5, 2, &err));  // appends still work
    CHECK_EQ(log.next_offset(), 7);
  }
  // Corrupt a byte in the middle: recovery keeps the valid prefix only.
  {
    std::string path = dir + "/00000000000000000000.log";
    FILE* f = fopen(path.c_str(), "r+b");
    CHECK(f);
    fseek(f, 60, SEEK_SET);  // inside record 1's body
    fputc(0xFF, f);
    fputc(0xFF, f);
    fclose(f);
  }
  {
    CommitLog log;
    CHECK(log.Open(dir, nullptr, &err));
    CHECK(log.next_offset() >= 1 && log.next_offset() < 7);
  }
}

static void TestCommitLogSegmentsAndTruncate() {
  const std::string dir = TestDir("log_seg");
  std::string err;
  CommitLog log;
  log.segment_bytes = 200;  // force frequent rolls
  CHECK(log.Open(dir, nullptr, &err));
  for (int64_t b = 0; b < 50; b += 5) {
    std::string f = MakeFrames(b, 5);
    CHECK(log.Append(f.data(), f.size(), b, 5, &err));
  }
  CHECK_EQ(log.next_offset(), 50);
  std::string out;
  CHECK(log.Read(23, 1 << 20, &out, &err));
  CHECK(CountFrames(out, 23) >= 1);  // reads bounded by one segment are fine
  // Truncate into an earlier segment; later segments are deleted.
  CHECK(log.TruncateTo(17, &err));
  CHECK_EQ(log.next_offset(), 17);
  CHECK(log.Read(16, 1 << 20, &out, &err));
  CHECK_EQ(CountFrames(out, 16), 1);
  std::string f2 = MakeFrames(17, 3);
  CHECK(log.Append(f2.data(), f2.size(), 17, 3, &err));
  CHECK_EQ(log.next_offset(), 20);
  // Reopen a multi-segment log.
  CommitLog log2;
  CHECK(log2.Open(dir, nullptr, &err));
  CHECK_EQ(log2.next_offset(), 20);
  CHECK(log2.Read(0, 1 << 20, &out, &err));
  CHECK(CountFrames(out, 0) >= 1);
}

// ---------------- partition: leader, dedup, HW/ISR ----------------

static PartitionConfig LeaderCfg(int id = 0, int min_insync = 2) {
  PartitionConfig c;
  c.broker_id = id;
  c.min_insync = min_insync;
  return c;
}

static std::vector<std::pair<std::string_view, std::string_view>> Recs(
    const std::vector<std::pair<std::string, std::string>>& kvs) {
  std::vector<std::pair<std::string_view, std::string_view>> out;
  for (auto& [k, v] : kvs) out.emplace_back(k, v);
  return out;
}

static void TestPartitionDedup() {
  Partition p;
  std::string err;
  CHECK(p.Open(TestDir("part_dedup"), LeaderCfg(), &err));
  p.BecomeLeader(1, {0, 1, 2}, {0, 1, 2});
  const std::vector<std::pair<std::string, std::string>> kv = {
      {"a", "1"}, {"b", "2"}, {"c", "3"}};

  AppendResult r1 = p.AppendAsLeader(7, 0, Recs(kv), 1);
  CHECK(r1.err == Ec::kNone);
  CHECK_EQ(r1.base_offset, 0);
  CHECK_EQ(r1.last_offset, 2);
  // Exact retry of the last batch: acked with the original offsets, no append.
  AppendResult dup = p.AppendAsLeader(7, 0, Recs(kv), 1);
  CHECK(dup.err == Ec::kNone);
  CHECK_EQ(dup.base_offset, 0);
  CHECK_EQ(p.leo(), 3);
  // Sequence gap -> rejected.
  AppendResult gap = p.AppendAsLeader(7, 5, Recs(kv), 1);
  CHECK(gap.err == Ec::kOutOfOrderSequence);
  // Next expected sequence -> accepted.
  AppendResult r2 = p.AppendAsLeader(7, 3, Recs(kv), 1);
  CHECK(r2.err == Ec::kNone);
  CHECK_EQ(r2.base_offset, 3);
  // Duplicate of an *older* batch: acked, offsets unknown (-1).
  AppendResult old_dup = p.AppendAsLeader(7, 0, Recs(kv), 1);
  CHECK(old_dup.err == Ec::kNone);
  CHECK_EQ(old_dup.base_offset, -1);
  CHECK_EQ(old_dup.last_offset, 5);  // covers everything this pid has written
  CHECK_EQ(p.leo(), 6);

  // Dedup state survives restart (rebuilt during log recovery scan).
  Partition q;
  CHECK(q.Open(TestDir("part_dedup"), LeaderCfg(), &err));
  q.BecomeLeader(2, {0, 1, 2}, {0, 1, 2});
  AppendResult dup2 = q.AppendAsLeader(7, 3, Recs(kv), 1);
  CHECK(dup2.err == Ec::kNone);
  CHECK_EQ(q.leo(), 6);  // not re-appended
  AppendResult gap2 = q.AppendAsLeader(7, 9, Recs(kv), 1);
  CHECK(gap2.err == Ec::kOutOfOrderSequence);
}

static void TestPartitionReplicationAndHw() {
  Partition p;
  std::string err;
  CHECK(p.Open(TestDir("part_hw"), LeaderCfg(), &err));
  p.BecomeLeader(1, {0, 1, 2}, {0, 1, 2});
  const auto kv = Recs({{"k", "v"}});

  AppendResult r = p.AppendAsLeader(-1, 0, kv, -1);
  CHECK(r.err == Ec::kNone);
  CHECK_EQ(p.hw(), 0);  // followers unknown: nothing committed
  CHECK(p.WaitCommitted(r.last_offset, 50) == Ec::kRequestTimedOut);

  // Consumer sees nothing below HW.
  FetchResult cf = p.FetchFrom(0, 1 << 20, -1, -1);
  CHECK(cf.err == Ec::kNone);
  CHECK_EQ((int)cf.frames.size(), 0);

  // Follower 1 fetches from 0 (gets the record), then acks by fetching at 1.
  FetchResult f1 = p.FetchFrom(0, 1 << 20, 1, 1);
  CHECK(f1.err == Ec::kNone);
  CHECK_EQ(CountFrames(f1.frames, 0), 1);
  CHECK_EQ(p.hw(), 0);
  FetchResult f1b = p.FetchFrom(1, 1 << 20, 1, 1);
  CHECK(f1b.err == Ec::kNone);
  CHECK_EQ(p.hw(), 0);  // follower 2 still unknown
  FetchResult f2 = p.FetchFrom(1, 1 << 20, 2, 1);
  CHECK(f2.err == Ec::kNone);
  CHECK_EQ(p.hw(), 1);  // min(ISR LEOs) advanced
  CHECK(p.WaitCommitted(r.last_offset, 50) == Ec::kNone);

  // Now consumers see it.
  cf = p.FetchFrom(0, 1 << 20, -1, -1);
  CHECK_EQ(CountFrames(cf.frames, 0), 1);

  // Replica fetch with a stale epoch is fenced.
  CHECK(p.FetchFrom(1, 1 << 20, 1, 0).err == Ec::kFencedLeaderEpoch);
  // Follower claiming an offset beyond our LEO must truncate.
  CHECK(p.FetchFrom(99, 1 << 20, 1, 1).err == Ec::kOffsetOutOfRange);

  // ISR shrink after silence: propose {0}; apply advances HW & fences acks=all.
  AppendResult r2 = p.AppendAsLeader(-1, 0, kv, -1);
  CHECK(r2.err == Ec::kNone);
  Partition::IsrChange ch = p.CheckIsr(NowMs() + 60000, 4000);
  CHECK(ch.want);
  CHECK_EQ((int)ch.isr.size(), 1);
  CHECK_EQ(ch.isr[0], 0);
  p.ApplyIsr(1, ch.isr);
  CHECK_EQ(p.hw(), 2);  // ISR == {leader}: everything local is committed
  AppendResult r3 = p.AppendAsLeader(-1, 0, kv, -1);
  CHECK(r3.err == Ec::kNotEnoughReplicas);  // |ISR| < min.insync
  AppendResult r4 = p.AppendAsLeader(-1, 0, kv, 1);  // acks=1 still fine
  CHECK(r4.err == Ec::kNone);

  // Follower 1 catches up -> expansion proposed.
  FetchResult f3 = p.FetchFrom(p.leo(), 1 << 20, 1, 1);
  CHECK(f3.err == Ec::kNone);
  ch = p.CheckIsr(NowMs(), 4000);
  CHECK(ch.want);
  CHECK_EQ((int)ch.isr.size(), 2);
}

static void TestFollowerAppendAndTruncate() {
  // Leader produces some frames.
  Partition lead;
  std::string err;
  CHECK(lead.Open(TestDir("part_lead"), LeaderCfg(0, 1), &err));
  lead.BecomeLeader(1, {0}, {0});
  for (int i = 0; i < 5; i++)
    CHECK(lead.AppendAsLeader(3, i, Recs({{"k", "v" + std::to_string(i)}}), 1).err ==
          Ec::kNone);
  FetchResult all = lead.FetchFrom(0, 1 << 20, -1, -1);
  CHECK_EQ(CountFrames(all.frames, 0), 5);  // rf=1: hw == leo

  // Follower ingests them (byte-identical log shipping).
  Partition f;
  CHECK(f.Open(TestDir("part_follow"), LeaderCfg(1), &err));
  f.BecomeFollower(1);
  CHECK(f.AppendAsFollower(all.frames, /*leader_hw=*/3, 1) == Ec::kNone);
  CHECK_EQ(f.leo(), 5);
  CHECK_EQ(f.hw(), 3);  // min(leader_hw, leo)
  // Non-contiguous frames rejected.
  CHECK(f.AppendAsFollower(all.frames, 3, 1) == Ec::kInvalidRequest);
  // Stale epoch fenced.
  CHECK(f.AppendAsFollower("", 3, 9) == Ec::kFencedLeaderEpoch);

  // Divergence: new leader has only 3 records -> truncate, dedup rebuilt.
  CHECK(f.TruncateAndReset(3) == Ec::kNone);
  CHECK_EQ(f.leo(), 3);
  CHECK_EQ(f.hw(), 3);
  // Promote and verify the dedup table matches the truncated log: a retry of
  // seq 3 (which we just dropped) must be treated as NEW data, not a duplicate.
  f.BecomeLeader(2, {1}, {1});
  AppendResult rr = f.AppendAsLeader(3, 3, Recs({{"k", "v3"}}), 1);
  CHECK(rr.err == Ec::kNone);
  CHECK_EQ(rr.base_offset, 3);
}

static void TestHwCheckpoint() {
  const std::string dir = TestDir("part_chk");
  std::string err;
  {
    Partition p;
    CHECK(p.Open(dir, LeaderCfg(0, 1), &err));
    p.BecomeLeader(1, {0}, {0});
    for (int i = 0; i < 3; i++)
      CHECK(p.AppendAsLeader(-1, 0, Recs({{"k", "v"}}), -1).err == Ec::kNone);
    CHECK_EQ(p.hw(), 3);
    p.Flush();  // writes hw.chk
  }
  Partition q;
  CHECK(q.Open(dir, LeaderCfg(0, 1), &err));
  CHECK_EQ(q.hw(), 3);  // restored (bounded by LEO)
}

// ---------------- controller logic ----------------

static void TestElections() {
  // Round-robin placement.
  auto a = AssignReplicas({0, 1, 2}, 4, 3);
  CHECK_EQ((int)a.size(), 4);
  CHECK(a[0] == (std::vector<int>{0, 1, 2}));
  CHECK(a[1] == (std::vector<int>{1, 2, 0}));
  CHECK(a[3] == (std::vector<int>{0, 1, 2}));

  // Clean failover: new leader from the ISR, epoch bumped, dead node dropped.
  PartState p{0, 5, {0, 1, 2}, {0, 1, 2}};
  CHECK(!ReconcilePartition(&p, {0, 1, 2}, false));  // healthy: no change
  CHECK(ReconcilePartition(&p, {1, 2}, false));      // 0 died
  CHECK_EQ(p.leader, 1);
  CHECK_EQ(p.epoch, 6);
  CHECK(p.isr == (std::vector<int>{1, 2}));

  // Leader dead and no ISR member alive: offline (clean mode never picks a
  // non-ISR replica, which could lose acked data).
  PartState q{0, 5, {0, 1, 2}, {0}};
  CHECK(ReconcilePartition(&q, {1, 2}, false));
  CHECK_EQ(q.leader, -1);
  CHECK_EQ(q.epoch, 6);
  // The ISR member coming back gets re-elected.
  CHECK(ReconcilePartition(&q, {0, 1, 2}, false));
  CHECK_EQ(q.leader, 0);
  // Unclean mode does pick a live non-ISR replica.
  PartState u{0, 5, {0, 1, 2}, {0}};
  CHECK(ReconcilePartition(&u, {1, 2}, true));
  CHECK_EQ(u.leader, 1);
  CHECK(u.isr == (std::vector<int>{1}));
}

static void TestAssignment() {
  std::map<std::string, int> counts = {{"t1", 4}, {"t2", 2}};
  auto out = AssignPartitions({{"m1", {"t1", "t2"}}, {"m2", {"t1", "t2"}}}, counts);
  CHECK_EQ((int)out["m1"].size(), 3);
  CHECK_EQ((int)out["m2"].size(), 3);
  // Deterministic given identical inputs.
  auto out2 = AssignPartitions({{"m2", {"t1", "t2"}}, {"m1", {"t1", "t2"}}}, counts);
  CHECK(out == out2);
  // Subscription-aware: m2 only subscribes to t2.
  auto out3 = AssignPartitions({{"m1", {"t1"}}, {"m2", {"t2"}}}, counts);
  CHECK_EQ((int)out3["m1"].size(), 4);
  CHECK_EQ((int)out3["m2"].size(), 2);
  // Sole member takes everything; empty group assigns nothing.
  auto out4 = AssignPartitions({{"m1", {"t1", "t2"}}}, counts);
  CHECK_EQ((int)out4["m1"].size(), 6);
}

int main() {
  char tmpl[] = "./mk_ut_XXXXXX";
  CHECK(mkdtemp(tmpl) != nullptr);
  g_root = tmpl;

  TestRecordCodec();
  TestCommitLogBasic();
  TestCommitLogRecovery();
  TestCommitLogSegmentsAndTruncate();
  TestPartitionDedup();
  TestPartitionReplicationAndHw();
  TestFollowerAppendAndTruncate();
  TestHwCheckpoint();
  TestElections();
  TestAssignment();

  std::string cleanup = "rm -rf " + g_root;
  CHECK(system(cleanup.c_str()) == 0);
  std::printf("OK: %d checks passed\n", g_checks);
  return 0;
}
