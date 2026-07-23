#!/usr/bin/env bash
# Starts a local cluster: one Redis (coordination) + N brokers.
#   scripts/start_cluster.sh [N]        # default 3 brokers; keeps existing data
#   scripts/start_cluster.sh --fresh 3  # wipe data dirs + redis state first
# Env overrides: REDIS_PORT (6390), BROKER_BASE_PORT (9101), MK_FLAGS (extra broker flags)
set -euo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)"

FRESH=0
if [[ "${1:-}" == "--fresh" ]]; then FRESH=1; shift; fi
N="${1:-3}"
REDIS_PORT="${REDIS_PORT:-6390}"
BROKER_BASE_PORT="${BROKER_BASE_PORT:-9101}"
RUN=_cluster
BIN=build/minikafka_broker
[[ -x "$BIN" ]] || { echo "broker not built — run scripts/build.sh first" >&2; exit 1; }
mkdir -p "$RUN"

if [[ $FRESH == 1 ]]; then
  scripts/stop_cluster.sh >/dev/null 2>&1 || true
  rm -rf "$RUN"
  mkdir -p "$RUN"
fi

if ! redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1; then
  redis-server --port "$REDIS_PORT" --save '' --appendonly no --daemonize yes \
    --dir "$RUN" --logfile redis.log --pidfile redis.pid
  for _ in $(seq 50); do redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1 && break; sleep 0.1; done
fi
[[ $FRESH == 1 ]] && redis-cli -p "$REDIS_PORT" flushall >/dev/null

for i in $(seq 0 $((N - 1))); do
  port=$((BROKER_BASE_PORT + i))
  if [[ -f "$RUN/broker-$i.pid" ]] && kill -0 "$(cat "$RUN/broker-$i.pid")" 2>/dev/null; then
    echo "broker $i already running (pid $(cat "$RUN/broker-$i.pid"))"
    continue
  fi
  nohup "$BIN" --id "$i" --port "$port" --data "$RUN/broker-$i" \
    --redis "127.0.0.1:$REDIS_PORT" ${MK_FLAGS:-} >>"$RUN/broker-$i.log" 2>&1 &
  echo $! >"$RUN/broker-$i.pid"
  echo "broker $i -> 127.0.0.1:$port (log: $RUN/broker-$i.log)"
done
echo "bootstrap: 127.0.0.1:$BROKER_BASE_PORT  redis: 127.0.0.1:$REDIS_PORT"
