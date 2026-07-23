// The broker: gRPC service implementation plus the glue between cluster
// metadata and local partition replicas (role transitions, follower fetcher
// threads, ISR management, HW checkpointing, coordinator ticks).
#pragma once

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "cluster.h"
#include "coordinator.h"
#include "minikafka.grpc.pb.h"
#include "partition.h"

namespace minikafka {

class BrokerService final : public Broker::Service {
 public:
  struct Config {
    int id = 0;
    std::string host = "127.0.0.1";
    int port = 0;
    std::string data_dir;
    std::string redis_host = "127.0.0.1";
    int redis_port = 6379;
    int min_insync = 2;
    int64_t replica_lag_ms = 4000;
    int64_t segment_bytes = 128 << 20;
    int64_t max_unreplicated_bytes = 64 << 20;
    bool flush_always = false;
    int offsets_partitions = 4;
    bool unclean_elections = false;
    std::string advertise() const { return host + ":" + std::to_string(port); }
  };

  bool Start(const Config& cfg, std::string* err);
  void Shutdown();

  // ---- client + inter-broker RPCs ----
  grpc::Status GetMetadata(grpc::ServerContext*, const MetadataRequest*,
                           MetadataResponse*) override;
  grpc::Status CreateTopic(grpc::ServerContext*, const CreateTopicRequest*,
                           CreateTopicResponse*) override;
  grpc::Status InitProducer(grpc::ServerContext*, const InitProducerRequest*,
                            InitProducerResponse*) override;
  grpc::Status Produce(grpc::ServerContext*, const ProduceRequest*,
                       ProduceResponse*) override;
  grpc::Status Fetch(grpc::ServerContext*, const FetchRequest*, FetchResponse*) override;
  grpc::Status AlterIsr(grpc::ServerContext*, const AlterIsrRequest*,
                        AlterIsrResponse*) override;
  grpc::Status JoinGroup(grpc::ServerContext*, const JoinGroupRequest*,
                         JoinGroupResponse*) override;
  grpc::Status Heartbeat(grpc::ServerContext*, const HeartbeatRequest*,
                         HeartbeatResponse*) override;
  grpc::Status LeaveGroup(grpc::ServerContext*, const LeaveGroupRequest*,
                          LeaveGroupResponse*) override;
  grpc::Status CommitOffsets(grpc::ServerContext*, const CommitOffsetsRequest*,
                             CommitOffsetsResponse*) override;
  grpc::Status FetchOffsets(grpc::ServerContext*, const FetchOffsetsRequest*,
                            FetchOffsetsResponse*) override;

 private:
  struct Fetcher {
    std::thread thread;
    std::shared_ptr<std::atomic<bool>> stop;
  };

  Partition* GetPartition(const std::string& topic, int idx, bool create);
  void ApplyMetadata(const ClusterMeta& meta);
  void FetcherLoop(std::string topic, int idx, Partition* p,
                   std::shared_ptr<std::atomic<bool>> stop);
  void StartFetcher(const std::string& topic, int idx, Partition* p);
  void StopFetcher(const std::string& topic, int idx);
  void BackgroundLoop();  // ISR checks, HW checkpoints, coordinator ticks
  Broker::Stub* GetStub(const std::string& addr);
  bool LeaderEpochOf(const std::string& topic, int idx, int* leader, int* epoch);
  std::map<std::string, int> PartitionCounts(const std::set<std::string>& topics);

  Config cfg_;
  Cluster cluster_;
  Coordinator coord_;

  std::mutex parts_mu_;
  std::map<std::pair<std::string, int>, std::unique_ptr<Partition>> parts_;

  std::mutex meta_mu_;
  ClusterMeta meta_cache_;

  std::mutex apply_mu_;  // serializes metadata application
  int64_t applied_version_ = 0;

  std::mutex fetchers_mu_;
  std::map<std::pair<std::string, int>, Fetcher> fetchers_;

  std::mutex stubs_mu_;
  std::map<std::string, std::unique_ptr<Broker::Stub>> stubs_;

  std::atomic<bool> stop_{false};
  std::thread bg_thread_;
};

}  // namespace minikafka
