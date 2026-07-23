// Pipelined producer benchmark. One worker thread per partition, each keeping
// up to --window Produce RPCs in flight over a gRPC CompletionQueue — the
// "bounded in-flight window": the producer never buffers unbounded data, and
// broker slowness (e.g. replication lag) propagates back as send-side blocking
// instead of memory growth. Safe with retries because batches carry fixed
// (producer_id, base_seq) and the broker deduplicates.
//
//   ./mk_bench --brokers 127.0.0.1:9101 --topic bench --partitions 4
//              --msgs 1000000 --size 100 --batch 500 --window 5 --acks all
#include <getopt.h>
#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "minikafka.grpc.pb.h"

using namespace minikafka;

struct Args {
  std::string brokers = "127.0.0.1:9101";
  std::string topic = "bench";
  int partitions = 4;
  int rf = 3;
  long long msgs = 1000000;
  int size = 100;
  int batch = 500;
  int window = 5;
  int acks = -1;  // all
};

static double NowSec() {
  return std::chrono::duration<double>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

static std::vector<std::string> Split(const std::string& s, char d) {
  std::vector<std::string> out;
  size_t start = 0;
  while (start <= s.size()) {
    size_t p = s.find(d, start);
    if (p == std::string::npos) p = s.size();
    if (p > start) out.push_back(s.substr(start, p - start));
    start = p + 1;
  }
  return out;
}

static std::unique_ptr<Broker::Stub> StubFor(const std::string& addr) {
  grpc::ChannelArguments ch_args;
  ch_args.SetMaxReceiveMessageSize(16 << 20);
  return Broker::NewStub(
      grpc::CreateCustomChannel(addr, grpc::InsecureChannelCredentials(), ch_args));
}

// Queries any reachable broker; returns leader addr for (topic, partition).
static std::string LeaderAddr(const std::vector<std::string>& brokers,
                              const std::string& topic, int partition) {
  for (const auto& b : brokers) {
    auto stub = StubFor(b);
    MetadataRequest req;
    MetadataResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
    if (!stub->GetMetadata(&ctx, req, &resp).ok()) continue;
    int leader = -1;
    for (const auto& t : resp.meta().topics())
      if (t.name() == topic)
        for (const auto& pm : t.partitions())
          if (pm.id() == partition) leader = pm.leader();
    for (const auto& bi : resp.brokers())
      if (bi.id() == leader) return bi.addr();
  }
  return "";
}

struct Call {
  grpc::ClientContext ctx;
  ProduceResponse resp;
  grpc::Status status;
  std::unique_ptr<grpc::ClientAsyncResponseReader<ProduceResponse>> rpc;
  long long base_seq = 0;
  double t0 = 0;
};

struct WorkerResult {
  long long acked_msgs = 0;
  long long retries = 0;
  std::vector<double> latencies_ms;
};

static void Worker(const Args& a, const std::vector<std::string>& brokers, int partition,
                   long long pid, long long batches, WorkerResult* out) {
  std::string addr = LeaderAddr(brokers, a.topic, partition);
  std::unique_ptr<Broker::Stub> stub = addr.empty() ? nullptr : StubFor(addr);

  // Template request: only base_seq changes between batches.
  ProduceRequest req;
  req.set_topic(a.topic);
  req.set_partition(partition);
  req.set_producer_id(pid);
  req.set_acks(a.acks);
  req.set_timeout_ms(15000);
  const std::string value(a.size, 'x');
  for (int i = 0; i < a.batch; i++) req.add_records()->set_value(value);

  grpc::CompletionQueue cq;
  long long next_batch = 0;      // next base batch index to send
  long long done = 0;            // acked batches
  int outstanding = 0;
  out->latencies_ms.reserve(batches);

  auto submit = [&](long long batch_idx) {
    Call* c = new Call();
    c->base_seq = batch_idx * a.batch;
    c->t0 = NowSec();
    c->ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(20));
    req.set_base_seq(c->base_seq);
    c->rpc = stub->PrepareAsyncProduce(&c->ctx, req, &cq);
    c->rpc->StartCall();
    c->rpc->Finish(&c->resp, &c->status, c);
    outstanding++;
  };

  while (done < batches) {
    if (!stub) {  // (re)resolve the partition leader
      std::this_thread::sleep_for(std::chrono::milliseconds(200));
      addr = LeaderAddr(brokers, a.topic, partition);
      if (!addr.empty()) stub = StubFor(addr);
      continue;
    }
    while (outstanding < a.window && next_batch < batches) submit(next_batch++);
    void* tag = nullptr;
    bool ok = false;
    if (!cq.Next(&tag, &ok)) break;
    std::unique_ptr<Call> c(static_cast<Call*>(tag));
    outstanding--;
    const bool rpc_ok = ok && c->status.ok();
    const Err err = rpc_ok ? c->resp.error() : REQUEST_TIMED_OUT;
    if (rpc_ok && err == NONE) {
      done++;
      out->acked_msgs += a.batch;
      out->latencies_ms.push_back((NowSec() - c->t0) * 1000.0);
      continue;
    }
    // Retriable failure: resend the same (pid, base_seq) — the broker dedups.
    out->retries++;
    if (err == NOT_LEADER || err == UNKNOWN_TOPIC_OR_PARTITION || !rpc_ok) stub = nullptr;
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    submit(c->base_seq / a.batch);
  }
  cq.Shutdown();
  void* tag;
  bool ok;
  while (cq.Next(&tag, &ok)) delete static_cast<Call*>(tag);
}

int main(int argc, char** argv) {
  Args a;
  static option opts[] = {{"brokers", required_argument, nullptr, 1},
                          {"topic", required_argument, nullptr, 2},
                          {"partitions", required_argument, nullptr, 3},
                          {"rf", required_argument, nullptr, 4},
                          {"msgs", required_argument, nullptr, 5},
                          {"size", required_argument, nullptr, 6},
                          {"batch", required_argument, nullptr, 7},
                          {"window", required_argument, nullptr, 8},
                          {"acks", required_argument, nullptr, 9},
                          {nullptr, 0, nullptr, 0}};
  int c;
  while ((c = getopt_long(argc, argv, "", opts, nullptr)) != -1) {
    switch (c) {
      case 1: a.brokers = optarg; break;
      case 2: a.topic = optarg; break;
      case 3: a.partitions = atoi(optarg); break;
      case 4: a.rf = atoi(optarg); break;
      case 5: a.msgs = atoll(optarg); break;
      case 6: a.size = atoi(optarg); break;
      case 7: a.batch = atoi(optarg); break;
      case 8: a.window = atoi(optarg); break;
      case 9: a.acks = (std::string(optarg) == "1") ? 1 : -1; break;
      default: return 2;
    }
  }
  const auto brokers = Split(a.brokers, ',');

  // Create the topic (idempotent) and wait for leaders.
  {
    auto stub = StubFor(brokers[0]);
    CreateTopicRequest req;
    req.set_name(a.topic);
    req.set_partitions(a.partitions);
    req.set_replication_factor(a.rf);
    CreateTopicResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
    grpc::Status st = stub->CreateTopic(&ctx, req, &resp);
    if (!st.ok() || (resp.error() != NONE && resp.error() != INVALID_REQUEST)) {
      std::fprintf(stderr, "create topic failed (err=%d)\n",
                   st.ok() ? resp.error() : -1);
      return 1;
    }
  }
  for (int p = 0; p < a.partitions; p++) {
    for (int tries = 0; LeaderAddr(brokers, a.topic, p).empty(); tries++) {
      if (tries > 50) {
        std::fprintf(stderr, "no leader for partition %d\n", p);
        return 1;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  }

  long long pid = -1;
  {
    auto stub = StubFor(brokers[0]);
    InitProducerRequest req;
    InitProducerResponse resp;
    grpc::ClientContext ctx;
    if (!stub->InitProducer(&ctx, req, &resp).ok() || resp.error() != NONE) {
      std::fprintf(stderr, "init producer failed\n");
      return 1;
    }
    pid = resp.producer_id();
  }

  const long long batches_per_part =
      std::max(1LL, a.msgs / a.partitions / a.batch);
  std::vector<WorkerResult> results(a.partitions);
  std::vector<std::thread> threads;
  const double t0 = NowSec();
  for (int p = 0; p < a.partitions; p++)
    threads.emplace_back(Worker, std::cref(a), std::cref(brokers), p, pid,
                         batches_per_part, &results[p]);
  for (auto& t : threads) t.join();
  const double secs = NowSec() - t0;

  long long total = 0, retries = 0;
  std::vector<double> lat;
  for (auto& r : results) {
    total += r.acked_msgs;
    retries += r.retries;
    lat.insert(lat.end(), r.latencies_ms.begin(), r.latencies_ms.end());
  }
  std::sort(lat.begin(), lat.end());
  auto pct = [&](double q) {
    return lat.empty() ? 0.0 : lat[std::min(lat.size() - 1, (size_t)(q * lat.size()))];
  };
  std::printf(
      "acks=%s partitions=%d batch=%d window=%d size=%dB\n"
      "%lld msgs in %.2fs -> %.0f msgs/s, %.1f MB/s (batch latency p50=%.2fms "
      "p99=%.2fms, retries=%lld)\n",
      a.acks == -1 ? "all" : "1", a.partitions, a.batch, a.window, a.size, total, secs,
      total / secs, total / secs * a.size / 1e6, pct(0.50), pct(0.99), retries);
  return 0;
}
