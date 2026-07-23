// Cluster coordination via Redis (playing the role ZooKeeper/KRaft plays for
// Kafka). Redis holds *coordination state only* — never message data:
//
//   mk:broker:<id>   liveness key (PX 3000, refreshed every 1s) -> "host:port"
//   mk:controller    controller lease (SET NX PX 3000, refreshed while held)
//   mk:meta          serialized ClusterMeta protobuf; controller is sole writer
//   mk:pid           idempotent-producer id counter (INCR)
//   mk:events        Pub/Sub channel; "meta" published on every metadata change
//
// The controller (whichever broker holds the lease) watches liveness keys,
// elects partition leaders from the ISR, applies AlterIsr requests, and
// publishes metadata. All metadata writes go through a fenced Lua script that
// verifies the lease is still held, so a deposed controller cannot write.
#pragma once

#include <atomic>
#include <functional>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "minikafka.grpc.pb.h"
#include "redis_client.h"

namespace minikafka {

constexpr const char* kOffsetsTopic = "__offsets";

class Cluster {
 public:
  struct Config {
    int id = 0;
    std::string advertise;  // "host:port" other nodes use to reach this broker
    std::string redis_host = "127.0.0.1";
    int redis_port = 6379;
    int offsets_partitions = 4;
    bool unclean_elections = false;
    int lease_ms = 3000;
    int tick_ms = 500;
  };
  using ApplyFn = std::function<void(const ClusterMeta&)>;

  bool Start(const Config& cfg, ApplyFn apply, std::string* err);
  void Stop();

  ClusterMeta meta() const;
  std::map<int, std::string> alive() const;
  std::string AddrOf(int id) const;  // "" if unknown/dead
  bool IsController() const;
  int ControllerId() const;
  std::string ControllerAddr() const;

  int64_t NextProducerId();  // -1 on failure

  // Controller-only operations (the gRPC service routes these here after
  // confirming this broker holds the lease).
  Err CreateTopic(const std::string& name, int partitions, int rf);
  Err AlterIsr(const std::string& topic, int partition, int leader_id, int leader_epoch,
               const std::vector<int>& new_isr);

  // Forces a metadata reload (fallback when a Pub/Sub notification is missed).
  void Refresh();

 private:
  void HeartbeatLoop();   // register liveness + periodic metadata poll
  void ControllerLoop();  // lease acquisition + reconciliation
  bool LoadMeta();        // pull mk:meta into the cache; apply on version bump
  bool StoreMetaLocked(ClusterMeta* m);  // fenced write + publish (must hold lease)
  void ReconcileLocked(const std::set<int>& alive_ids);

  Config cfg_;
  ApplyFn apply_;
  mutable RedisClient redis_;  // command connection (heartbeat/controller threads)
  RedisClient sub_redis_;      // dedicated pub/sub connection

  mutable std::mutex mu_;
  ClusterMeta meta_;
  std::map<int, std::string> alive_;
  bool is_controller_ = false;

  std::atomic<bool> stop_{false};
  std::thread hb_thread_, ctl_thread_;
};

}  // namespace minikafka
