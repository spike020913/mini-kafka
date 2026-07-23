// Thin thread-safe hiredis wrapper. Everything goes through argv-style
// commands (no printf-format pitfalls) with one automatic reconnect+retry.
// Pub/sub runs on a dedicated connection and thread, using poll() so the
// subscriber can shut down cleanly and survive Redis restarts.
#pragma once

#include <atomic>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

struct redisContext;  // from hiredis

namespace minikafka {

struct RedisReply {
  enum Type { kNil, kString, kStatus, kInt, kArray, kError } type = kNil;
  std::string str;
  long long ival = 0;
  std::vector<RedisReply> arr;

  bool ok() const { return type != kError; }
};

class RedisClient {
 public:
  RedisClient() = default;
  ~RedisClient();

  bool Connect(const std::string& host, int port, std::string* err);

  // Executes one command; reconnects and retries once on connection errors.
  bool Cmd(const std::vector<std::string>& argv, RedisReply* out);

  // Convenience helpers built on Cmd().
  bool Set(const std::string& key, const std::string& val, int px_ms, bool nx,
           bool* set_ok);
  bool Get(const std::string& key, std::string* val, bool* found);
  bool Del(const std::string& key);
  bool PExpire(const std::string& key, int px_ms, bool* ok);
  bool Incr(const std::string& key, long long* val);
  bool ScanKeys(const std::string& pattern, std::vector<std::string>* keys);
  bool Publish(const std::string& channel, const std::string& msg);
  // if GET(fence_key) == fence_val: SET key = val; PUBLISH channel msg (atomic Lua)
  bool FencedSetAndPublish(const std::string& fence_key, const std::string& fence_val,
                           const std::string& key, const std::string& val,
                           const std::string& channel, const std::string& msg,
                           bool* applied);

  // Starts a background thread delivering every message on `channel` to cb.
  bool Subscribe(const std::string& host, int port, const std::string& channel,
                 std::function<void(const std::string&)> cb, std::string* err);
  void Stop();

 private:
  bool ConnectLocked(std::string* err);
  void SubLoop();

  std::mutex mu_;
  std::string host_;
  int port_ = 0;
  redisContext* ctx_ = nullptr;

  std::thread sub_thread_;
  std::atomic<bool> stop_{false};
  std::string sub_channel_;
  std::function<void(const std::string&)> sub_cb_;
};

}  // namespace minikafka
