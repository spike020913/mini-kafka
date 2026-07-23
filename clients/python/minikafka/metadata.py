"""Cluster metadata client: bootstrap, cached topology, leader/coordinator
resolution, channel management. All lookups go through the cached view; call
invalidate() + refresh() after NOT_LEADER-style errors."""
from __future__ import annotations

import random
import threading
import time

import grpc

from .gen import pb, rpc


class MetadataUnavailable(Exception):
    pass


class ClusterClient:
    def __init__(self, bootstrap, rpc_timeout=5.0):
        if isinstance(bootstrap, str):
            bootstrap = [a for a in bootstrap.split(",") if a]
        self._bootstrap = list(bootstrap)
        self._timeout = rpc_timeout
        self._lock = threading.Lock()
        self._channels = {}      # addr -> (channel, stub)
        self._meta = None        # pb.ClusterMeta
        self._brokers = {}       # id -> addr (alive)

    # ---- channels ----

    def stub(self, addr: str) -> "rpc.BrokerStub":
        with self._lock:
            entry = self._channels.get(addr)
            if entry is None:
                ch = grpc.insecure_channel(
                    addr, options=[("grpc.max_receive_message_length", 16 << 20)])
                entry = (ch, rpc.BrokerStub(ch))
                self._channels[addr] = entry
            return entry[1]

    def _candidate_addrs(self):
        with self._lock:
            known = list(self._brokers.values())
        addrs = list(dict.fromkeys(known + self._bootstrap))
        random.shuffle(addrs)
        return addrs

    # ---- metadata ----

    def refresh(self, group: str | None = None):
        """Fetches metadata from any reachable broker; returns the response."""
        last = None
        for addr in self._candidate_addrs():
            try:
                req = pb.MetadataRequest(group=group or "")
                resp = self.stub(addr).GetMetadata(req, timeout=self._timeout)
                with self._lock:
                    self._meta = resp.meta
                    self._brokers = {b.id: b.addr for b in resp.brokers}
                return resp
            except grpc.RpcError as e:  # try the next broker
                last = e
        raise MetadataUnavailable(f"no broker reachable: {last}")

    def invalidate(self):
        with self._lock:
            self._meta = None

    def _meta_cached(self):
        with self._lock:
            return self._meta

    def partition_count(self, topic: str) -> int:
        for _ in range(2):
            meta = self._meta_cached()
            if meta is not None:
                for t in meta.topics:
                    if t.name == topic:
                        return len(t.partitions)
            self.refresh()
        return 0

    def leader_addr(self, topic: str, partition: int) -> str | None:
        meta = self._meta_cached()
        if meta is None:
            self.refresh()
            meta = self._meta_cached()
        if meta is None:
            return None
        for t in meta.topics:
            if t.name != topic:
                continue
            for p in t.partitions:
                if p.id == partition and p.leader >= 0:
                    with self._lock:
                        return self._brokers.get(p.leader)
        return None

    def coordinator_addr(self, group: str) -> str | None:
        resp = self.refresh(group=group)
        if resp.coordinator.id >= 0 and resp.coordinator.addr:
            return resp.coordinator.addr
        return None

    def any_stub(self):
        for addr in self._candidate_addrs():
            return self.stub(addr)
        raise MetadataUnavailable("no bootstrap brokers configured")

    def wait_ready(self, brokers: int, timeout: float = 15.0):
        """Waits until `brokers` are alive and metadata exists (for tests)."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                resp = self.refresh()
                if len(resp.brokers) >= brokers and resp.meta.version > 0:
                    return
            except MetadataUnavailable:
                pass
            time.sleep(0.2)
        raise MetadataUnavailable(f"cluster not ready after {timeout}s")

    def close(self):
        with self._lock:
            for ch, _ in self._channels.values():
                ch.close()
            self._channels.clear()
