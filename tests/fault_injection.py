#!/usr/bin/env python3
"""Fault-injection harness: continuous acks=all producing while the cluster is
tortured, followed by a full log audit.

Failure modes injected (one victim at a time, cluster heals in between):
  * kill  — SIGKILL a broker (often a partition leader; also hits whichever
            broker holds the controller lease), restart it ~1s later.
  * pause — SIGSTOP a broker for longer than the liveness TTL, then SIGCONT.
            To the rest of the cluster this is indistinguishable from a
            network partition: heartbeats stop while TCP connections hang.
            The resumed broker acts as a zombie (stale lease/epochs) and must
            be fenced everywhere.

The audit asserts the two claims that matter:
  1. ZERO ACKED LOSS  — every value whose acks=all future resolved is present
     in the final log.
  2. ZERO DUPLICATES  — despite blind retries throughout, idempotent sequence
     numbers keep every value exactly once.

Usage:
    python3 tests/fault_injection.py --duration 45 --mode mix
Spins up its own disposable 3-broker cluster in a temp dir.
"""
from __future__ import annotations

import argparse
import pathlib
import random
import sys
import tempfile
import threading
import time
from collections import Counter, deque

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "clients" / "python"))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from cluster_util import LocalCluster  # noqa: E402

TOPIC = "chaos"
PARTITIONS = 3
RF = 3


class ChaosRun:
    def __init__(self, cluster: LocalCluster, duration: float, mode: str,
                 interval: float = 4.0):
        self.c = cluster
        self.duration = duration
        self.mode = mode
        self.interval = interval
        self.acked: dict[bytes, tuple[int, int | None]] = {}
        self.unresolved = 0
        self.failed: list[tuple[bytes, str]] = []
        self.injections: list[str] = []
        self.sent = 0
        self._stop_producing = threading.Event()
        self._stop_chaos = threading.Event()

    # ---------------- producer ----------------

    def produce_loop(self):
        from minikafka import MiniKafkaProducer
        prod = MiniKafkaProducer(self.c.bootstrap, acks="all", linger_ms=5,
                                 batch_records=200, window=4,
                                 request_timeout_ms=8000)
        outstanding: deque = deque()

        def drain(block: bool):
            while outstanding:
                v, fut = outstanding[0]
                if not block and not fut.done():
                    return
                try:
                    meta = fut.get(timeout=90 if block else None)
                    self.acked[v] = (meta[1], meta[2])
                except TimeoutError:
                    self.unresolved += 1  # ambiguous: excluded from guarantees
                except Exception as e:  # non-retriable broker error
                    self.failed.append((v, repr(e)))
                outstanding.popleft()

        while not self._stop_producing.is_set():
            if len(outstanding) < 5000:
                v = f"m-{self.sent:08d}".encode()
                outstanding.append((v, prod.send(TOPIC, v, key=v)))
                self.sent += 1
            else:
                time.sleep(0.005)
            if self.sent % 500 == 0:
                drain(block=False)
        drain(block=True)
        prod.close()

    # ---------------- chaos ----------------

    def chaos_loop(self):
        rng = random.Random(0xC0FFEE)
        modes = {"kill": ["kill"], "pause": ["pause"], "mix": ["kill", "pause"]}[self.mode]
        i = 0
        while not self._stop_chaos.is_set():
            self._stop_chaos.wait(self.interval)
            if self._stop_chaos.is_set():
                return
            action = modes[i % len(modes)]
            i += 1
            # Prefer a broker that currently leads something (usually all do).
            victim = rng.randrange(self.c.n)
            try:
                leaders = {l for (l, _e, _r, _i) in self.c.topology(TOPIC).values()}
                if leaders:
                    victim = rng.choice(sorted(leaders))
            except Exception:
                pass
            if action == "kill":
                self.injections.append(f"kill -9 broker {victim}")
                print(f"[chaos] SIGKILL broker {victim}", flush=True)
                self.c.kill(victim)
                time.sleep(1.0)
                self.c.start_broker(victim)
            else:
                self.injections.append(f"pause broker {victim} (partition)")
                print(f"[chaos] SIGSTOP broker {victim} for 6s (partition)", flush=True)
                self.c.pause(victim)
                time.sleep(6.0)
                self.c.resume(victim)

    # ---------------- audit ----------------

    def audit(self) -> bool:
        from minikafka.errors import NONE
        from minikafka.gen import pb
        from minikafka.records import iter_frames

        print("[audit] waiting for full ISR recovery...", flush=True)
        self.c.wait_full_isr(TOPIC, RF, timeout=120)
        meta = self.c.client()
        found: Counter = Counter()
        by_value: dict[bytes, tuple[int, int]] = {}
        for p in range(PARTITIONS):
            pos = 0
            deadline = time.time() + 60
            while time.time() < deadline:
                addr = meta.leader_addr(TOPIC, p)
                if not addr:
                    meta.invalidate()
                    time.sleep(0.2)
                    continue
                try:
                    resp = meta.stub(addr).Fetch(
                        pb.FetchRequest(topic=TOPIC, partition=p, offset=pos,
                                        max_bytes=1 << 20, max_wait_ms=0,
                                        replica_id=-1, leader_epoch=-1), timeout=5)
                except Exception:
                    meta.invalidate()
                    time.sleep(0.2)
                    continue
                if resp.error != NONE:
                    meta.invalidate()
                    time.sleep(0.2)
                    continue
                frames = list(iter_frames(resp.frames))
                for fr in frames:
                    found[fr.value] += 1
                    by_value.setdefault(fr.value, (p, fr.offset))
                if frames:
                    pos = frames[-1].offset + 1
                elif pos >= resp.high_watermark:
                    break

        lost = [v for v in self.acked if found[v] == 0]
        dups = {v: c for v, c in found.items() if c > 1}
        offset_bad = [v for v, (part, off) in self.acked.items()
                      if off is not None and v in by_value and by_value[v] != (part, off)]
        extras = len(found) - (len(self.acked) - len(lost))

        print("\n================ fault injection summary ================")
        print(f"injections           : {len(self.injections)} ({self.mode})")
        print(f"sent                 : {self.sent}")
        print(f"acked (acks=all)     : {len(self.acked)}")
        print(f"ambiguous (timeout)  : {self.unresolved}")
        print(f"failed (fatal)       : {len(self.failed)}")
        print(f"in final log         : {sum(found.values())} across {PARTITIONS} partitions")
        print(f"unacked-but-present  : {extras} (allowed: ack lost in crash)")
        print(f"ACKED LOST           : {len(lost)}   <- must be 0")
        print(f"DUPLICATES IN LOG    : {len(dups)}   <- must be 0")
        print(f"acked offset mismatch: {len(offset_bad)} <- must be 0")
        print("==========================================================\n")
        if lost[:5]:
            print("sample lost:", lost[:5])
        if list(dups)[:5]:
            print("sample dups:", list(dups)[:5])
        return not lost and not dups and not offset_bad and not self.failed

    # ---------------- orchestration ----------------

    def run(self) -> bool:
        from minikafka import create_topic
        self.c.wait_ready()
        create_topic(self.c.bootstrap, TOPIC, partitions=PARTITIONS,
                     replication_factor=RF)
        prod_t = threading.Thread(target=self.produce_loop, name="producer")
        chaos_t = threading.Thread(target=self.chaos_loop, name="chaos")
        prod_t.start()
        chaos_t.start()
        time.sleep(self.duration)
        self._stop_chaos.set()
        chaos_t.join()
        # Heal everything before draining so the last acks can complete.
        for i in range(self.c.n):
            self.c.resume(i)
            if not self.c.alive(i):
                self.c.start_broker(i)
        self._stop_producing.set()
        prod_t.join()
        return self.audit()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--duration", type=float, default=45)
    ap.add_argument("--mode", choices=["kill", "pause", "mix"], default="mix")
    ap.add_argument("--interval", type=float, default=4.0)
    args = ap.parse_args()
    with tempfile.TemporaryDirectory(prefix="mk_chaos_") as tmp:
        cluster = LocalCluster(tmp, n=3)
        try:
            ok = ChaosRun(cluster, args.duration, args.mode, args.interval).run()
        finally:
            cluster.stop()
    print("RESULT:", "PASS — zero acked-write loss, zero duplicates" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
