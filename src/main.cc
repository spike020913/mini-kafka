#include <getopt.h>
#include <grpcpp/grpcpp.h>

#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <thread>

#include "common.h"
#include "service.h"

using minikafka::BrokerService;

static void Usage(const char* argv0) {
  std::fprintf(stderr,
               "usage: %s --id N --port P [options]\n"
               "  --id N                 broker id (required)\n"
               "  --port P               listen port (required)\n"
               "  --host H               advertised host (default 127.0.0.1)\n"
               "  --data DIR             data directory (default ./data/broker-N)\n"
               "  --redis HOST:PORT      redis for coordination (default 127.0.0.1:6379)\n"
               "  --min-insync N         min ISR size for acks=all (default 2)\n"
               "  --replica-lag-ms MS    ISR shrink threshold (default 4000)\n"
               "  --segment-mb MB        log segment roll size (default 128)\n"
               "  --flush none|always    fdatasync policy (default none; see README)\n"
               "  --offsets-partitions N __offsets partition count (default 4)\n"
               "  --unclean              allow unclean leader election (may lose data)\n",
               argv0);
}

int main(int argc, char** argv) {
  BrokerService::Config cfg;
  cfg.id = -1;
  static option opts[] = {{"id", required_argument, nullptr, 1},
                          {"port", required_argument, nullptr, 2},
                          {"host", required_argument, nullptr, 3},
                          {"data", required_argument, nullptr, 4},
                          {"redis", required_argument, nullptr, 5},
                          {"min-insync", required_argument, nullptr, 6},
                          {"replica-lag-ms", required_argument, nullptr, 7},
                          {"segment-mb", required_argument, nullptr, 8},
                          {"flush", required_argument, nullptr, 9},
                          {"offsets-partitions", required_argument, nullptr, 10},
                          {"unclean", no_argument, nullptr, 11},
                          {nullptr, 0, nullptr, 0}};
  int c;
  while ((c = getopt_long(argc, argv, "", opts, nullptr)) != -1) {
    switch (c) {
      case 1: cfg.id = atoi(optarg); break;
      case 2: cfg.port = atoi(optarg); break;
      case 3: cfg.host = optarg; break;
      case 4: cfg.data_dir = optarg; break;
      case 5: {
        std::string s = optarg;
        auto pos = s.find(':');
        cfg.redis_host = s.substr(0, pos);
        if (pos != std::string::npos) cfg.redis_port = atoi(s.c_str() + pos + 1);
        break;
      }
      case 6: cfg.min_insync = atoi(optarg); break;
      case 7: cfg.replica_lag_ms = atoll(optarg); break;
      case 8: cfg.segment_bytes = atoll(optarg) << 20; break;
      case 9: cfg.flush_always = (std::string(optarg) == "always"); break;
      case 10: cfg.offsets_partitions = atoi(optarg); break;
      case 11: cfg.unclean_elections = true; break;
      default: Usage(argv[0]); return 2;
    }
  }
  if (cfg.id < 0 || cfg.port <= 0) {
    Usage(argv[0]);
    return 2;
  }
  if (cfg.data_dir.empty()) cfg.data_dir = "./data/broker-" + std::to_string(cfg.id);

  // Handle signals on a dedicated thread so acks=all waiters shut down cleanly.
  sigset_t sigs;
  sigemptyset(&sigs);
  sigaddset(&sigs, SIGINT);
  sigaddset(&sigs, SIGTERM);
  sigaddset(&sigs, SIGPIPE);
  pthread_sigmask(SIG_BLOCK, &sigs, nullptr);

  BrokerService svc;
  std::string err;
  if (!svc.Start(cfg, &err)) {
    LOGF("fatal: %s", err.c_str());
    return 1;
  }

  grpc::ServerBuilder builder;
  builder.AddListeningPort("0.0.0.0:" + std::to_string(cfg.port),
                           grpc::InsecureServerCredentials());
  builder.SetMaxReceiveMessageSize(16 << 20);
  builder.SetMaxSendMessageSize(16 << 20);
  builder.RegisterService(&svc);
  std::unique_ptr<grpc::Server> server = builder.BuildAndStart();
  if (!server) {
    LOGF("fatal: failed to bind port %d", cfg.port);
    return 1;
  }

  std::thread sig_thread([&] {
    int sig = 0;
    do {
      sigwait(&sigs, &sig);
    } while (sig == SIGPIPE);
    LOGF("broker %d: signal %d, shutting down", cfg.id, sig);
    server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(2));
  });

  server->Wait();
  svc.Shutdown();
  sig_thread.join();
  return 0;
}
