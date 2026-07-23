#!/usr/bin/env bash
# Stops brokers (SIGTERM -> clean deregistration) and the cluster Redis.
set -uo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)"
RUN=_cluster
REDIS_PORT="${REDIS_PORT:-6390}"

for pidfile in "$RUN"/broker-*.pid; do
  [[ -f "$pidfile" ]] || continue
  pid=$(cat "$pidfile")
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" && echo "stopped $(basename "$pidfile" .pid) (pid $pid)"
  fi
  rm -f "$pidfile"
done
redis-cli -p "$REDIS_PORT" shutdown nosave >/dev/null 2>&1 || true
exit 0
