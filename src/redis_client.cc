#include "redis_client.h"

#include <hiredis/hiredis.h>
#include <poll.h>

#include <cstring>

#include "common.h"

namespace minikafka {
namespace {

RedisReply Convert(const redisReply* r) {
  RedisReply out;
  if (!r) {
    out.type = RedisReply::kError;
    out.str = "null reply";
    return out;
  }
  switch (r->type) {
    case REDIS_REPLY_NIL:
      out.type = RedisReply::kNil;
      break;
    case REDIS_REPLY_STRING:
      out.type = RedisReply::kString;
      out.str.assign(r->str, r->len);
      break;
    case REDIS_REPLY_STATUS:
      out.type = RedisReply::kStatus;
      out.str.assign(r->str, r->len);
      break;
    case REDIS_REPLY_INTEGER:
      out.type = RedisReply::kInt;
      out.ival = r->integer;
      break;
    case REDIS_REPLY_ARRAY:
      out.type = RedisReply::kArray;
      for (size_t i = 0; i < r->elements; i++) out.arr.push_back(Convert(r->element[i]));
      break;
    case REDIS_REPLY_ERROR:
    default:
      out.type = RedisReply::kError;
      if (r->str) out.str.assign(r->str, r->len);
      break;
  }
  return out;
}

redisReply* RunArgv(redisContext* ctx, const std::vector<std::string>& argv) {
  std::vector<const char*> args;
  std::vector<size_t> lens;
  for (const auto& a : argv) {
    args.push_back(a.data());
    lens.push_back(a.size());
  }
  return static_cast<redisReply*>(
      redisCommandArgv(ctx, static_cast<int>(argv.size()), args.data(), lens.data()));
}

}  // namespace

RedisClient::~RedisClient() {
  Stop();
  std::lock_guard<std::mutex> lk(mu_);
  if (ctx_) redisFree(ctx_);
}

bool RedisClient::Connect(const std::string& host, int port, std::string* err) {
  std::lock_guard<std::mutex> lk(mu_);
  host_ = host;
  port_ = port;
  return ConnectLocked(err);
}

bool RedisClient::ConnectLocked(std::string* err) {
  if (ctx_) {
    redisFree(ctx_);
    ctx_ = nullptr;
  }
  timeval tv{2, 0};
  ctx_ = redisConnectWithTimeout(host_.c_str(), port_, tv);
  if (!ctx_ || ctx_->err) {
    if (err) *err = ctx_ ? ctx_->errstr : "redis alloc failed";
    if (ctx_) {
      redisFree(ctx_);
      ctx_ = nullptr;
    }
    return false;
  }
  redisSetTimeout(ctx_, tv);
  return true;
}

bool RedisClient::Cmd(const std::vector<std::string>& argv, RedisReply* out) {
  std::lock_guard<std::mutex> lk(mu_);
  for (int attempt = 0; attempt < 2; attempt++) {
    if (!ctx_) {
      std::string err;
      if (!ConnectLocked(&err)) continue;
    }
    redisReply* r = RunArgv(ctx_, argv);
    if (r) {
      if (out) *out = Convert(r);
      freeReplyObject(r);
      return true;
    }
    // connection-level failure: reconnect and retry once
    redisFree(ctx_);
    ctx_ = nullptr;
  }
  if (out) {
    out->type = RedisReply::kError;
    out->str = "redis unreachable";
  }
  return false;
}

bool RedisClient::Set(const std::string& key, const std::string& val, int px_ms, bool nx,
                      bool* set_ok) {
  std::vector<std::string> argv = {"SET", key, val};
  if (px_ms > 0) {
    argv.push_back("PX");
    argv.push_back(std::to_string(px_ms));
  }
  if (nx) argv.push_back("NX");
  RedisReply r;
  if (!Cmd(argv, &r)) return false;
  if (set_ok) *set_ok = (r.type == RedisReply::kStatus);  // nil when NX failed
  return r.type != RedisReply::kError;
}

bool RedisClient::Get(const std::string& key, std::string* val, bool* found) {
  RedisReply r;
  if (!Cmd({"GET", key}, &r) || r.type == RedisReply::kError) return false;
  if (found) *found = (r.type == RedisReply::kString);
  if (r.type == RedisReply::kString && val) *val = r.str;
  return true;
}

bool RedisClient::Del(const std::string& key) {
  RedisReply r;
  return Cmd({"DEL", key}, &r) && r.ok();
}

bool RedisClient::PExpire(const std::string& key, int px_ms, bool* ok) {
  RedisReply r;
  if (!Cmd({"PEXPIRE", key, std::to_string(px_ms)}, &r) || !r.ok()) return false;
  if (ok) *ok = (r.type == RedisReply::kInt && r.ival == 1);
  return true;
}

bool RedisClient::Incr(const std::string& key, long long* val) {
  RedisReply r;
  if (!Cmd({"INCR", key}, &r) || r.type != RedisReply::kInt) return false;
  if (val) *val = r.ival;
  return true;
}

bool RedisClient::ScanKeys(const std::string& pattern, std::vector<std::string>* keys) {
  keys->clear();
  std::string cursor = "0";
  do {
    RedisReply r;
    if (!Cmd({"SCAN", cursor, "MATCH", pattern, "COUNT", "100"}, &r) ||
        r.type != RedisReply::kArray || r.arr.size() != 2)
      return false;
    cursor = r.arr[0].str;
    for (const auto& k : r.arr[1].arr) keys->push_back(k.str);
  } while (cursor != "0");
  return true;
}

bool RedisClient::Publish(const std::string& channel, const std::string& msg) {
  RedisReply r;
  return Cmd({"PUBLISH", channel, msg}, &r) && r.ok();
}

bool RedisClient::FencedSetAndPublish(const std::string& fence_key,
                                      const std::string& fence_val, const std::string& key,
                                      const std::string& val, const std::string& channel,
                                      const std::string& msg, bool* applied) {
  // Atomic in Redis: the write happens only while the fence (controller lease)
  // is still held, so a deposed controller can never clobber metadata.
  static const char* kScript =
      "if redis.call('GET', KEYS[1]) == ARGV[1] then "
      "  redis.call('SET', KEYS[2], ARGV[2]) "
      "  redis.call('PUBLISH', ARGV[3], ARGV[4]) "
      "  return 1 "
      "else return 0 end";
  RedisReply r;
  if (!Cmd({"EVAL", kScript, "2", fence_key, key, fence_val, val, channel, msg}, &r) ||
      r.type == RedisReply::kError)
    return false;
  if (applied) *applied = (r.type == RedisReply::kInt && r.ival == 1);
  return true;
}

bool RedisClient::Subscribe(const std::string& host, int port, const std::string& channel,
                            std::function<void(const std::string&)> cb, std::string* err) {
  host_ = host;
  port_ = port;
  sub_channel_ = channel;
  sub_cb_ = std::move(cb);
  sub_thread_ = std::thread([this] { SubLoop(); });
  (void)err;
  return true;
}

void RedisClient::SubLoop() {
  redisContext* sc = nullptr;
  while (!stop_.load()) {
    if (!sc) {
      timeval tv{2, 0};
      sc = redisConnectWithTimeout(host_.c_str(), port_, tv);
      if (!sc || sc->err) {
        if (sc) redisFree(sc);
        sc = nullptr;
        for (int i = 0; i < 10 && !stop_.load(); i++)
          std::this_thread::sleep_for(std::chrono::milliseconds(100));
        continue;
      }
      redisReply* r = static_cast<redisReply*>(
          redisCommand(sc, "SUBSCRIBE %s", sub_channel_.c_str()));
      if (r) freeReplyObject(r);
    }
    // poll() so we can observe stop_ and detect dead connections without
    // corrupting hiredis state via read timeouts.
    pollfd pfd{sc->fd, POLLIN, 0};
    int pr = poll(&pfd, 1, 200);
    if (pr < 0 || (pfd.revents & (POLLERR | POLLHUP))) {
      redisFree(sc);
      sc = nullptr;
      continue;
    }
    if (pr == 0) continue;
    if (redisBufferRead(sc) != REDIS_OK) {
      redisFree(sc);
      sc = nullptr;
      continue;
    }
    while (true) {
      void* reply = nullptr;
      if (redisGetReplyFromReader(sc, &reply) != REDIS_OK) {
        redisFree(sc);
        sc = nullptr;
        break;
      }
      if (!reply) break;
      redisReply* rr = static_cast<redisReply*>(reply);
      // message frame: ["message", channel, payload]
      if (rr->type == REDIS_REPLY_ARRAY && rr->elements == 3 &&
          rr->element[2]->type == REDIS_REPLY_STRING && sub_cb_)
        sub_cb_(std::string(rr->element[2]->str, rr->element[2]->len));
      freeReplyObject(rr);
    }
  }
  if (sc) redisFree(sc);
}

void RedisClient::Stop() {
  stop_.store(true);
  if (sub_thread_.joinable()) sub_thread_.join();
}

}  // namespace minikafka
