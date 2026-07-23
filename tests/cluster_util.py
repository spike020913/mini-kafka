"""Local test cluster: one Redis + N broker processes with kill/pause/restart
controls (used by pytest fixtures and the fault-injection harness)."""
from __future__ import annotations

import os
import pathlib
import signal
import socket
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "clients" / "python"))

BROKER_BIN = pathlib.Path(os.environ.get("MK_BROKER_BIN", ROOT / "build" / "minikafka_broker"))


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def redis_ping(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.5) as s:
            s.sendall(b"*1\r\n$4\r\nPING\r\n")
            return s.recv(16).startswith(b"+PONG")
    except OSError:
        return False


class LocalCluster:
    def __init__(self, workdir, n=3, broker_flags=(), redis_bin="redis-server"):
        self.workdir = pathlib.Path(workdir)
        self.workdir.mkdir(parents=True, exist_ok=True)
        self.n = n
        self.broker_flags = list(broker_flags)
        self.redis_port = free_port()
        self.ports = [free_port() for _ in range(n)]
        self.procs: dict[int, subprocess.Popen] = {}
        self.bootstrap = [f"127.0.0.1:{p}" for p in self.ports]

        self._redis_log = open(self.workdir / "redis.log", "ab")
        self.redis = subprocess.Popen(
            [redis_bin, "--port", str(self.redis_port), "--save", "", "--appendonly",
             "no", "--dir", str(self.workdir)],
            stdout=self._redis_log, stderr=subprocess.STDOUT)
        deadline = time.time() + 10
        while not redis_ping(self.redis_port):
            if time.time() > deadline:
                raise RuntimeError("redis did not start")
            time.sleep(0.05)
        for i in range(n):
            self.start_broker(i)

    # ---- broker process control ----

    def start_broker(self, i: int):
        log = open(self.workdir / f"broker-{i}.log", "ab")
        self.procs[i] = subprocess.Popen(
            [str(BROKER_BIN), "--id", str(i), "--port", str(self.ports[i]),
             "--data", str(self.workdir / f"broker-{i}"),
             "--redis", f"127.0.0.1:{self.redis_port}", *self.broker_flags],
            stdout=log, stderr=subprocess.STDOUT)

    def kill(self, i: int, sig=signal.SIGKILL):
        p = self.procs.get(i)
        if p and p.poll() is None:
            p.send_signal(sig)
            if sig in (signal.SIGKILL, signal.SIGTERM):
                p.wait(timeout=10)

    def pause(self, i: int):
        """SIGSTOP: the broker becomes unresponsive while keeping its sockets —
        from the rest of the cluster this looks like a network partition (its
        liveness key expires, RPCs to it hang until deadlines fire)."""
        self.kill(i, signal.SIGSTOP)

    def resume(self, i: int):
        self.kill(i, signal.SIGCONT)

    def alive(self, i: int) -> bool:
        p = self.procs.get(i)
        return p is not None and p.poll() is None

    # ---- cluster introspection (imports deferred: grpc only where needed) ----

    def client(self):
        from minikafka import ClusterClient
        return ClusterClient(self.bootstrap)

    def wait_ready(self, timeout=20.0):
        self.client().wait_ready(self.n, timeout)

    def topology(self, topic: str) -> dict[int, tuple[int, int, list, list]]:
        """{partition: (leader, epoch, replicas, isr)}"""
        from minikafka import describe
        d = describe(self.bootstrap)
        return {p: (l, e, r, i) for (p, l, e, r, i) in d["topics"].get(topic, [])}

    def leader_of(self, topic: str, partition: int) -> int:
        return self.topology(topic).get(partition, (-1,))[0]

    def wait_full_isr(self, topic: str, rf: int, timeout=60.0):
        """Waits until every partition of `topic` has all `rf` replicas in the
        ISR — i.e. failed replicas caught back up."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                topo = self.topology(topic)
                if topo and all(len(isr) == rf and l >= 0
                                for (l, _e, _r, isr) in topo.values()):
                    return
            except Exception:
                pass
            time.sleep(0.3)
        raise TimeoutError(f"ISR of {topic} did not fully recover")

    def stop(self):
        for i in list(self.procs):
            try:
                self.kill(i, signal.SIGCONT)  # in case it was paused
            except Exception:
                pass
            try:
                self.kill(i, signal.SIGTERM)
            except Exception:
                pass
        if self.redis.poll() is None:
            self.redis.kill()
            self.redis.wait()
        self._redis_log.close()
