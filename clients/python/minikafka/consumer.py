"""Consumer with group membership, offset tracking, and at-least-once delivery.

Flow: locate the coordinator (leader of the group's __offsets partition) ->
JoinGroup (server assigns partitions) -> restore positions from committed
offsets -> fetch from partition leaders below the high watermark. A heartbeat
thread keeps the session alive; REBALANCE_IN_PROGRESS / UNKNOWN_MEMBER /
NOT_COORDINATOR trigger a rejoin on the next poll().

Offsets are committed *after* records are returned from poll() (auto-commit
happens at the start of the next poll), so a crash between poll and commit
redelivers — at-least-once. Commits carry (member, generation) and the broker
rejects stale ones, so a zombie consumer cannot clobber offsets after its
partitions moved.
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass

import grpc

from . import errors
from .gen import pb
from .metadata import ClusterClient
from .records import iter_frames


@dataclass(frozen=True)
class ConsumerRecord:
    topic: str
    partition: int
    offset: int
    key: bytes
    value: bytes
    timestamp_ms: int


class MiniKafkaConsumer:
    def __init__(self, bootstrap, group: str, topics, auto_commit=True,
                 auto_commit_interval_ms=2000, session_timeout_ms=10000,
                 heartbeat_interval_ms=3000, fetch_max_bytes=1 << 20,
                 rpc_timeout=10.0):
        self.meta = ClusterClient(bootstrap)
        self.group = group
        self.topics = list(topics)
        self.auto_commit = auto_commit
        self.auto_commit_interval = auto_commit_interval_ms / 1000
        self.session_timeout_ms = session_timeout_ms
        self.heartbeat_interval = heartbeat_interval_ms / 1000
        self.fetch_max_bytes = fetch_max_bytes
        self.rpc_timeout = rpc_timeout

        self._lock = threading.Lock()
        self._coord_addr: str | None = None
        self.member_id = ""
        self.generation = 0
        self.assignment: list[tuple[str, int]] = []
        self._positions: dict[tuple[str, int], int] = {}
        self._joined = False
        self._need_rejoin = False
        self._closed = False
        self._last_commit = time.time()
        self._rr = 0  # round-robin cursor over assigned partitions

        self._hb = threading.Thread(target=self._heartbeat_loop, daemon=True,
                                    name=f"mk-hb-{group}")
        self._hb.start()

    # ---------------- group membership ----------------

    def _coordinator(self, refind=False):
        with self._lock:
            if self._coord_addr and not refind:
                return self._coord_addr
        addr = self.meta.coordinator_addr(self.group)
        with self._lock:
            self._coord_addr = addr
        return addr

    def _ensure_joined(self):
        if self._joined and not self._need_rejoin:
            return
        deadline = time.time() + 60
        while time.time() < deadline:
            if self._closed:
                raise RuntimeError("consumer closed")
            addr = None
            try:
                addr = self._coordinator(refind=self._need_rejoin)
            except Exception:
                pass
            if not addr:
                time.sleep(0.2)
                continue
            req = pb.JoinGroupRequest(group=self.group, member_id=self.member_id,
                                      topics=self.topics,
                                      session_timeout_ms=self.session_timeout_ms)
            try:
                resp = self.meta.stub(addr).JoinGroup(req, timeout=30)
            except grpc.RpcError:
                self._coordinator(refind=True)
                time.sleep(0.2)
                continue
            if resp.error == errors.NONE:
                with self._lock:
                    self.member_id = resp.member_id
                    self.generation = resp.generation
                    self.assignment = [(tp.topic, tp.partition) for tp in resp.assignment]
                    self._joined = True
                    self._need_rejoin = False
                self._restore_positions(addr)
                return
            if resp.error == errors.NOT_COORDINATOR:
                self._coordinator(refind=True)
            elif resp.error == errors.UNKNOWN_MEMBER:
                self.member_id = ""
            time.sleep(0.2)
        raise TimeoutError("JoinGroup did not succeed within 60s")

    def _restore_positions(self, coord_addr: str):
        req = pb.FetchOffsetsRequest(group=self.group)
        for t, p in self.assignment:
            req.tps.add(topic=t, partition=p)
        resp = self.meta.stub(coord_addr).FetchOffsets(req, timeout=self.rpc_timeout)
        positions = {}
        if resp.error == errors.NONE:
            for e in resp.offsets:
                tp = (e.tp.topic, e.tp.partition)
                positions[tp] = e.offset if e.offset >= 0 else 0  # earliest
        with self._lock:
            self._positions = {tp: positions.get(tp, 0) for tp in self.assignment}

    def _heartbeat_loop(self):
        while not self._closed:
            time.sleep(self.heartbeat_interval)
            with self._lock:
                joined = self._joined
                addr = self._coord_addr
                member, gen = self.member_id, self.generation
            if not joined or not addr:
                continue
            try:
                resp = self.meta.stub(addr).Heartbeat(
                    pb.HeartbeatRequest(group=self.group, member_id=member,
                                        generation=gen), timeout=5)
                code = resp.error
            except grpc.RpcError:
                code = errors.NOT_COORDINATOR
            if code == errors.NONE:
                continue
            with self._lock:
                self._need_rejoin = True
                if code == errors.UNKNOWN_MEMBER:
                    self.member_id = ""
                if code == errors.NOT_COORDINATOR:
                    self._coord_addr = None

    # ---------------- fetching ----------------

    def poll(self, timeout_ms=1000, max_records=500) -> list[ConsumerRecord]:
        self._ensure_joined()
        if self.auto_commit and time.time() - self._last_commit >= self.auto_commit_interval:
            self._commit(best_effort=True)
        out: list[ConsumerRecord] = []
        deadline = time.time() + timeout_ms / 1000
        while not out:
            assignment = list(self.assignment)
            if not assignment:
                time.sleep(min(0.2, max(0, deadline - time.time())))
            for i in range(len(assignment)):
                tp = assignment[(self._rr + i) % len(assignment)]
                self._fetch_one(tp, out, max_records)
                if len(out) >= max_records:
                    break
            self._rr += 1
            if out or time.time() >= deadline or self._need_rejoin:
                break
            # nothing anywhere: long-poll on one partition for the remainder
            if assignment:
                wait_ms = int(max(0, deadline - time.time()) * 1000)
                self._fetch_one(assignment[self._rr % len(assignment)], out,
                                max_records, max_wait_ms=min(wait_ms, 500))
                if not out and time.time() < deadline:
                    continue
            break
        return out

    def _fetch_one(self, tp, out, max_records, max_wait_ms=0):
        topic, part = tp
        pos = self._positions.get(tp)
        if pos is None:
            return
        try:
            addr = self.meta.leader_addr(topic, part)
        except Exception:  # cluster momentarily unreachable
            addr = None
        if addr is None:
            self.meta.invalidate()
            return
        req = pb.FetchRequest(topic=topic, partition=part, offset=pos,
                              max_bytes=self.fetch_max_bytes, max_wait_ms=max_wait_ms,
                              replica_id=-1, leader_epoch=-1)
        try:
            resp = self.meta.stub(addr).Fetch(req, timeout=self.rpc_timeout)
        except grpc.RpcError:
            self.meta.invalidate()
            return
        if resp.error == errors.NOT_LEADER:
            self.meta.invalidate()
            return
        if resp.error == errors.OFFSET_OUT_OF_RANGE:
            # Position fell outside the log (shouldn't happen without
            # retention); clamp to the valid range.
            self._positions[tp] = max(0, min(pos, resp.log_end_offset))
            return
        if resp.error != errors.NONE:
            return
        for fr in iter_frames(resp.frames):
            out.append(ConsumerRecord(topic, part, fr.offset, fr.key, fr.value,
                                      fr.timestamp_ms))
            self._positions[tp] = fr.offset + 1
            if len(out) >= max_records:
                break

    # ---------------- offsets ----------------

    def commit(self):
        """Synchronous commit of current positions; raises CommitFailed if
        fenced (another rebalance happened): rejoin and reprocess."""
        self._commit(best_effort=False)

    def _commit(self, best_effort: bool):
        with self._lock:
            if not self._joined or not self._positions:
                return
            addr = self._coord_addr
            member, gen = self.member_id, self.generation
            positions = dict(self._positions)
        if not addr:
            return
        req = pb.CommitOffsetsRequest(group=self.group, member_id=member,
                                      generation=gen)
        for (t, p), off in positions.items():
            req.offsets.add(tp=pb.TopicPartition(topic=t, partition=p), offset=off)
        try:
            resp = self.meta.stub(addr).CommitOffsets(req, timeout=self.rpc_timeout)
            code = resp.error
        except grpc.RpcError:
            code = errors.NOT_COORDINATOR
        self._last_commit = time.time()
        if code == errors.NONE:
            return
        with self._lock:
            self._need_rejoin = True
            if code == errors.NOT_COORDINATOR:
                self._coord_addr = None
            if code == errors.UNKNOWN_MEMBER:
                self.member_id = ""
        if not best_effort:
            raise errors.CommitFailed(errors.NAMES.get(code, code))

    # ---------------- lifecycle ----------------

    def close(self):
        if self._closed:
            return
        try:
            if self.auto_commit:
                self._commit(best_effort=True)
            with self._lock:
                addr, member = self._coord_addr, self.member_id
            if addr and member:
                self.meta.stub(addr).LeaveGroup(
                    pb.LeaveGroupRequest(group=self.group, member_id=member), timeout=5)
        except Exception:
            pass
        finally:
            self._closed = True
            self.meta.close()
