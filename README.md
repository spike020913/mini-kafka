# mini-kafka

A partitioned, replicated commit-log message broker in C++ — a working
miniature of Kafka's core design. gRPC carries all client and inter-broker
traffic; Redis (Pub/Sub + keys) plays the coordination role ZooKeeper/KRaft
plays for Kafka; a Python client library drives the integration and
fault-injection test suites.

* **Partitioned, replicated commit log** — segmented append-only log with CRC
  validation and crash recovery; leader/follower replication with ISR
  (in-sync replica) tracking, high-watermark commit semantics, and automatic
  leader failover.
* **Consumer groups** — server-side partition assignment, offset tracking in a
  replicated internal `__offsets` topic, automatic rebalancing on member
  join/leave/crash, generation fencing of zombie consumers.
* **Idempotent producers, at-least-once delivery** — broker-assigned producer
  ids + per-partition sequence numbers make blind retries safe: acked writes
  appear in the log exactly once, and are never lost on `acks=all`.
* **Backpressure via bounded in-flight windows** — producers cap unacked
  batches per partition; brokers cap unreplicated bytes; fetches long-poll.
* **Fault-injection tested** — broker kills (`SIGKILL`) and partition-like
  hangs (`SIGSTOP` past the liveness TTL) under continuous `acks=all` load,
  then a full log audit: zero acked-write loss, zero duplicates.

```
                                 ┌─────────────────────────────┐
   Python / C++ clients          │ Redis (coordination only)   │
   produce · fetch · groups      │  mk:broker:<id>  liveness   │
        │        ▲               │  mk:controller   lease      │
        │ gRPC   │               │  mk:meta         metadata   │
        ▼        │               │  mk:events       pub/sub    │
  ┌──────────────┴──┐            └──────▲───────▲───────▲──────┘
  │ broker 0        │  replica fetch    │       │       │
  │  (controller)   │◄─────────────┐    │       │       │
  │ topic-a/p0 (L)  │              │    ▼       ▼       ▼
  │ topic-a/p1 (F)  │◄───────┐  ┌──┴──────┐ ┌──────────┐
  │ __offsets/2 (L) │        └──┤ broker 1 │ │ broker 2 │  ... N
  └─────────────────┘           └──────────┘ └──────────┘
   L = partition leader, F = follower. Every arrow between brokers is the
   same gRPC Fetch RPC consumers use (replica_id >= 0) — replication is
   byte-identical log shipping.
```

## Getting started

Dependencies: a C++17 compiler, CMake, gRPC/protobuf, hiredis, redis-server,
Python 3.9+.

```bash
# macOS
brew install cmake grpc protobuf hiredis redis pkg-config
# Debian/Ubuntu
sudo apt install cmake g++ pkg-config libgrpc++-dev protobuf-compiler-grpc \
                 libprotobuf-dev libhiredis-dev redis-server

pip install -r requirements.txt        # grpcio, grpcio-tools, pytest

scripts/build.sh                       # -> build/{minikafka_broker,mk_bench,mk_unit_tests}
scripts/gen_python.sh                  # python gRPC stubs
scripts/start_cluster.sh --fresh 3     # redis :6390 + brokers :9101-9103
```

Produce and consume:

```python
import sys; sys.path.insert(0, "clients/python")
from minikafka import MiniKafkaProducer, MiniKafkaConsumer, create_topic

bootstrap = ["127.0.0.1:9101", "127.0.0.2:9102"]
create_topic(bootstrap, "events", partitions=4, replication_factor=3)

p = MiniKafkaProducer(bootstrap, acks="all")
futures = [p.send("events", f"payload-{i}", key=f"user-{i % 10}") for i in range(1000)]
p.flush()
print(futures[0].get())                # ('events', <partition>, <offset>)
p.close()

c = MiniKafkaConsumer(bootstrap, group="analytics", topics=["events"])
while batch := c.poll(timeout_ms=1000):
    for r in batch:
        print(r.partition, r.offset, r.key, r.value)
    c.commit()                         # or rely on auto-commit
c.close()
```

Kill a leader mid-produce and watch failover (or just run the test suite):

```bash
kill -9 $(cat _cluster/broker-0.pid)   # controller re-elects within ~3s
scripts/stop_cluster.sh
```

Tests:

```bash
./build/mk_unit_tests                  # C++ core: log, dedup, HW/ISR, elections
python3 -m pytest tests/ -x -q         # E2E vs a live cluster (spawned per module)
python3 tests/fault_injection.py --duration 60 --mode mix   # chaos + audit
```

## Design

### Commit log

Each partition replica is a directory of segment files (`<base_offset>.log`,
rolled at 128 MB). A record frame is:

```
u32 body_len | u32 crc32(body) | u64 offset | i64 producer_id | u32 seq
             | u64 timestamp_ms | u32 klen | key | u32 vlen | value
```

A sparse in-memory index (offset → file position every ~4 KB) is rebuilt on
open by sequentially validating CRCs and offset continuity; the log is
truncated at the first torn or corrupt frame, which makes crash-mid-write
recovery automatic. Fetches serve raw frame ranges straight from the log, and
followers append those bytes verbatim after re-validating CRCs — the replica
log is bit-for-bit identical to the leader's, so one codec serves disk,
replication, and consumers.

**Durability model.** Appends go to the OS page cache; `fdatasync` is not on
the hot path (configurable with `--flush always`). A `kill -9` therefore loses
nothing — the page cache belongs to the kernel, not the process — and
machine-level power loss is survived by replication to other machines. This is
exactly Kafka's stance: durability comes from replication, not per-write
fsync. The fault-injection suite validates the first claim; the second is an
architectural argument (and `--flush always` exists for the paranoid).

### Replication, ISR, and the high watermark

Every partition has a leader and followers (replication factor at topic
creation). Followers pull with the same `Fetch` RPC consumers use, long-polling
the leader; a fetch at offset `N` doubles as an ack that the follower durably
has `[0, N)`. The leader tracks:

* **LEO** (log end offset) per replica, and
* **HW** (high watermark) = min(LEO of all ISR members) — the first
  *uncommitted* offset.

`acks=all` produces complete only when the batch drops below HW (i.e. every
in-sync replica has it), and consumers can only read below HW — so nothing a
consumer sees can ever be un-happened by a failover. HW is checkpointed to
disk and restored bounded by the local LEO.

**Why acked writes survive clean failover** (the core invariant):

1. HW ≤ min(LEO over ISR) at all times, by construction.
2. Elections only pick ISR members (unclean election is off by default).
3. Therefore the new leader's log contains every offset below HW — every
   acked write. Followers with longer (unacked) tails truncate down to the new
   leader's LEO and re-fetch.

**ISR membership** is managed by the partition leader: a follower that hasn't
caught up to LEO within `--replica-lag-ms` (4 s) is proposed out; one that
catches back up is proposed in. Proposals go to the controller via `AlterIsr`
carrying the leader epoch. That epoch check is what fences a *zombie leader*: a
deposed leader's `AlterIsr` is rejected, so it can never shrink the ISR to
itself and start acking `acks=all` writes alone. With `min.insync.replicas=2`
(default), a fenced leader that has lost its followers simply cannot commit
anything.

### Coordination via Redis (the ZooKeeper role)

Redis stores *coordination state only* — never message data:

| key / channel      | purpose                                            |
|--------------------|----------------------------------------------------|
| `mk:broker:<id>`   | liveness: `host:port`, TTL 3 s, refreshed every 1 s |
| `mk:controller`    | controller lease (`SET NX PX`, refreshed while held) |
| `mk:meta`          | serialized `ClusterMeta` protobuf, single writer    |
| `mk:pid`           | producer-id allocator (`INCR`)                      |
| `mk:events`        | Pub/Sub: `"meta"` published on every metadata change |

Whichever broker holds the lease acts as **controller**: it watches liveness
keys, elects partition leaders from the ISR (bumping the leader epoch), applies
`AlterIsr`, and publishes metadata. Every metadata write goes through a Lua
script that atomically re-checks the lease, so a controller that lost its
lease mid-operation (e.g. it was `SIGSTOP`ped) has its writes rejected — the
same fencing pattern as ZooKeeper's zxid-conditioned writes. Brokers learn of
changes via Pub/Sub and fall back to polling every 2 s in case a notification
is dropped (Redis Pub/Sub is fire-and-forget).

Failover timeline for a killed leader: liveness key expires (≤3 s) →
controller elects a new leader from the ISR, epoch++ → publish → followers
re-target their fetchers, producers retry against the new leader. Typically
3–4 s end to end; a `SIGTERM`ed broker deregisters explicitly so clean
restarts fail over in milliseconds.

### Consumer groups and offsets

The coordinator for group *G* is the leader of `__offsets` partition
`fnv1a(G) % 4` — Kafka's exact design, which makes coordinator failover ride
on partition leader failover for free. Clients find it via
`GetMetadata(group=G)`.

* **Offset commits** are records appended to that replicated partition
  (`key = group/topic/partition`, `value = offset`) with `acks=all`; the
  in-memory offset table is just a materialized view, rebuilt by replaying the
  partition when a new coordinator takes over.
* **Rebalancing** is eager and server-driven: any join/leave/session-expiry
  bumps the generation and recomputes a subscription-aware round-robin
  assignment. Joins settle for 500 ms to batch concurrent arrivals; members
  that miss a rebalance (bounded at 10 s) are dropped and rejoin.
* **Fencing:** heartbeats and commits carry `(member_id, generation)`; stale
  ones get `ILLEGAL_GENERATION`/`UNKNOWN_MEMBER`, so a paused-and-resumed
  consumer cannot overwrite offsets for partitions it no longer owns.
* Group *membership* is deliberately in-memory only: after coordinator
  failover, members are fenced and rejoin, then resume from durable committed
  offsets. Delivery semantics are unchanged (at-least-once); Kafka also
  persists membership metadata, which we skip for size.

### Idempotent producer

`InitProducer` allocates a cluster-unique PID (`INCR mk:pid`). Each batch
carries `(pid, base_seq)` with sequences consecutive per (producer, partition).
The leader accepts only `last_seq + 1`:

* retransmit of the last batch → acked with the *original* offsets, not
  re-appended;
* older duplicate → acked (offsets unknown), never re-appended;
* a gap → `OUT_OF_ORDER_SEQUENCE`, the producer retries the missing batch
  first (this is what makes a >1 in-flight window safe).

Sequences live inside every log frame, so dedup state is recovered exactly —
rebuilt by log replay on restart, propagated to followers via replication, and
*rebuilt after truncation* so a promoted follower can never certify a sequence
for a record that was truncated away. PIDs are session-scoped (a restarted
producer gets a new one), same as Kafka's idempotent (non-transactional)
producer.

### Backpressure: bounded in-flight windows

* **Producer:** at most `window` (default 5) unacked batches per partition;
  the sender never runs ahead of the broker, and a slow or failing-over
  partition surfaces as slower future completion, not memory growth.
* **Broker:** bytes sitting between HW and LEO (appended, not yet fully
  replicated) are capped (64 MB default) — beyond that producers get `BUSY`
  and back off, so replication lag propagates back to senders instead of
  filling the leader.
* **Consumers/followers** long-poll (`max_wait_ms`) with `max_bytes` caps, so
  an idle cluster burns no CPU and a busy one moves data in big batches.

### Delivery guarantees

| configuration              | guarantee                                        |
|----------------------------|--------------------------------------------------|
| `acks=all` + idempotence   | acked ⇒ survives any clean failover; exactly-once *in the log*; at-least-once to consumers |
| `acks=1`                   | acked ⇒ on the leader; a failover in the (typically <1 s) replication window can drop it — Kafka-identical caveat |
| consumer + committed offsets | at-least-once (commit after processing); duplicates possible across rebalances/crashes |
| unclean elections (`--unclean`) | availability over consistency; may lose acked data — off by default |

## Benchmarking

`mk_bench` is a pipelined async producer (one thread + completion queue per
partition, `--window` outstanding batches each) that reports throughput and
batch-latency percentiles:

```bash
scripts/start_cluster.sh --fresh 3
./build/mk_bench --brokers 127.0.0.1:9101 --topic bench --partitions 4 \
                 --msgs 2000000 --size 100 --batch 500 --window 5 --acks all
# acks=all partitions=4 batch=500 window=5 size=100B
# 2000000 msgs in ~Xs -> ... msgs/s, ... MB/s (batch latency p50=... p99=...)
```

Sizing intuition for the 100 K+ msgs/s figure: at batch=500, 100 K msgs/s is
only ~200 RPCs/s across 4 partitions, and each `acks=all` batch needs ~1 gRPC
round trip plus one long-polled replica fetch per follower (~1–3 ms on
loopback). 3 brokers × rf=3 on one machine writes every byte three times
(~30 MB/s at 100 K × 100 B) — well inside page-cache bandwidth. Run it on your
own hardware and record the numbers; `--acks 1` and `--partitions/--window`
sweeps show the replication and pipelining costs directly.

## Known simplifications vs Apache Kafka

Deliberate scope cuts, in roughly the order an interviewer asks about them:

* **No transactions / exactly-once consumption** — idempotence covers the
  produce path only; there is no transactional producer, no `read_committed`.
* **HW-based follower truncation, not leader-epoch history (KIP-101).** A
  rejoining follower truncates to the new leader's LEO. With clean elections
  and `min.insync.replicas=2` this never drops committed data (see the
  invariant above); Kafka's epoch-history protocol exists to close rarer
  multi-failover divergence cases, especially around unclean elections.
* **No retention, compaction, or transactions in `__offsets`** — logs grow
  forever; the offsets partition is replayed in full on coordinator failover
  (Kafka compacts it and snapshots producer state).
* **Sparse index is in-memory only** — rebuilt by a full scan on boot (Kafka
  persists `.index` files). Same asymptotics after startup.
* **Metadata store is a single Redis** — the coordination service is not
  itself replicated (neither is a single ZooKeeper). Redis down ⇒ no
  elections/joins, but the data plane (produce/fetch on existing leaders)
  keeps working until a failover is needed.
* **Eager (stop-the-world) rebalancing** — no incremental/cooperative
  protocol, no static membership.
* **Sync gRPC server threads** — an `acks=all` produce parks a thread on a
  condition variable until HW advances; fine at test scale, an async server
  would be the production move.
* Single fetcher thread per (follower, partition); Kafka multiplexes per
  broker pair. No rack awareness, quotas, TLS/SASL, or admin deletions.

## Repository layout

```
proto/minikafka.proto      wire protocol: one service for clients + inter-broker
src/
  record.h crc32.h         frame codec (shared by disk, replication, fetch)
  commit_log.{h,cc}        segments, sparse index, recovery, truncation
  partition.{h,cc}         leader/follower state, dedup, HW/ISR, backpressure
  cluster_logic.h          pure election/assignment logic (unit-testable)
  redis_client.{h,cc}      hiredis wrapper: argv commands, pub/sub, fenced Lua
  cluster.{h,cc}           liveness, controller lease, metadata store/publish
  assignment.h             consumer-group partition assignment (pure)
  coordinator.{h,cc}       groups, generations, __offsets commit/replay
  service.{h,cc}           gRPC handlers, replica fetchers, ISR/HW loops
  main.cc                  flags, signal handling, server lifecycle
clients/python/minikafka/  producer, consumer, admin, metadata, codec
bench/bench_producer.cc    pipelined benchmark (bounded in-flight window)
tests/
  cpp/test_core.cc         213 checks: codec/log/partition/election/assignment
  test_*.py                E2E: roundtrip, idempotence, groups, failover
  fault_injection.py       chaos harness: kills + partitions + log audit
scripts/                   build, stub-gen, start/stop local cluster
```

## FAQ

**Why is a fetch at offset N an ack for [0, N)?** The follower only advances
its fetch offset after durably appending the previous response — so the
request itself is proof of replication, saving an explicit ack round trip.
This is exactly how Kafka's replica fetcher works.

**What stops a consumer from reading a record that later disappears?**
Consumers read only below HW; HW only covers records on every ISR member; new
leaders come from the ISR. All three together mean reads are never rolled back.

**What happens to in-flight `acks=all` requests when the leader is deposed?**
The wait predicate watches the leader epoch: on `BecomeFollower` the waiter
wakes with `NOT_LEADER`, the producer retries at the new leader, and sequence
dedup makes the retry safe whether or not the original append survived.

**Why does killing the Redis not kill the cluster?** Brokers cache metadata
and keep serving; producers/consumers talk to brokers, never Redis. Only
membership *changes* (elections, new topics, ISR updates, PID allocation)
stall until Redis returns.

**Where does the `__offsets` name come from?** Kafka's `__consumer_offsets`.
Same trick: make offset storage just another replicated log and coordinator
recovery becomes log replay.

## License

MIT
