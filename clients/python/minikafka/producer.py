"""Idempotent, batching, pipelined producer.

Delivery machinery (mirrors the resume bullet points):
  * Batching: records accumulate per partition until batch_records/batch_bytes
    or linger_ms, then ship as one Produce RPC.
  * Bounded in-flight window: at most `window` unacknowledged batches per
    partition. send() never buffers unboundedly beyond that — backpressure
    from a slow/recovering broker surfaces as slower future completion.
  * Idempotence: the broker assigns this producer a PID; every batch carries a
    fixed (pid, base_seq). Retries (timeouts, leader failover, BUSY) resend
    the *same* sequence numbers and the broker deduplicates, so retries can
    never duplicate records ("exactly-once produce, at-least-once delivery").
  * acks='all' waits for the high watermark (every ISR replica has the batch);
    acks=1 returns after the leader append.
"""
from __future__ import annotations

import queue
import threading
import time
import zlib
from collections import deque

import grpc

from . import errors
from .gen import pb
from .metadata import ClusterClient


class FutureRecordMetadata:
    """Resolves to (topic, partition, offset); offset may be None when the
    broker acked a duplicate of an old batch without offset information."""

    def __init__(self):
        self._ev = threading.Event()
        self._val = None
        self._exc = None

    def done(self):
        return self._ev.is_set()

    def get(self, timeout=None):
        if not self._ev.wait(timeout):
            raise TimeoutError("record not acknowledged in time")
        if self._exc:
            raise self._exc
        return self._val

    def _resolve(self, val):
        self._val = val
        self._ev.set()

    def _fail(self, exc):
        self._exc = exc
        self._ev.set()


class _Batch:
    __slots__ = ("records", "futures", "base_seq", "bytes", "created", "attempts")

    def __init__(self):
        self.records = []
        self.futures = []
        self.base_seq = None
        self.bytes = 0
        self.created = time.time()
        self.attempts = 0


class _PartitionSender(threading.Thread):
    def __init__(self, p: "MiniKafkaProducer", topic: str, partition: int):
        super().__init__(daemon=True, name=f"mk-sender-{topic}-{partition}")
        self.p = p
        self.topic = topic
        self.partition = partition
        self.lock = threading.Lock()
        self.open: _Batch | None = None
        self.pending: deque[_Batch] = deque()  # sealed, sorted by base_seq
        self.inflight: dict[int, _Batch] = {}
        self.completions: queue.Queue = queue.Queue()
        self.seq = 0
        self.backoff_until = 0.0
        self.stopping = False
        self.start()

    # ---- user thread ----

    def append(self, key: bytes, value: bytes) -> FutureRecordMetadata:
        fut = FutureRecordMetadata()
        with self.lock:
            if self.open is None:
                self.open = _Batch()
            b = self.open
            b.records.append(pb.Record(key=key, value=value))
            b.futures.append(fut)
            b.bytes += len(key) + len(value)
            if len(b.records) >= self.p.batch_records or b.bytes >= self.p.batch_bytes:
                self._seal_locked()
        return fut

    def _seal_locked(self):
        b = self.open
        if b is None or not b.records:
            return
        b.base_seq = self.seq
        self.seq += len(b.records)
        self.pending.append(b)
        self.open = None

    def _requeue(self, b: _Batch):
        with self.lock:  # keep pending ordered by base_seq for in-order retry
            i = 0
            while i < len(self.pending) and self.pending[i].base_seq < b.base_seq:
                i += 1
            self.pending.insert(i, b)

    def idle(self) -> bool:
        with self.lock:
            return self.open is None and not self.pending and not self.inflight

    # ---- sender loop ----

    def _submit(self, b: _Batch):
        try:
            addr = self.p.meta.leader_addr(self.topic, self.partition)
        except Exception:  # whole cluster momentarily unreachable: keep retrying
            addr = None
        if addr is None:
            self._requeue(b)
            self.backoff_until = time.time() + self.p.retry_backoff
            self.p.meta.invalidate()
            return
        req = pb.ProduceRequest(
            topic=self.topic, partition=self.partition, producer_id=self.p.pid,
            base_seq=b.base_seq, acks=self.p.acks, timeout_ms=self.p.request_timeout_ms,
            records=b.records)
        b.attempts += 1
        self.inflight[b.base_seq] = b
        rpc_fut = self.p.meta.stub(addr).Produce.future(
            req, timeout=self.p.request_timeout_ms / 1000 + 5)
        rpc_fut.add_done_callback(lambda f, batch=b: self.completions.put((batch, f)))

    def _complete(self, b: _Batch, f):
        # NB: the batch stays visible (inflight or pending) at every instant so
        # flush()/close() can never miss an in-retry batch.
        exc = f.exception()
        code = None
        if exc is None:
            resp = f.result()
            code = resp.error
            if code == errors.NONE:
                base = resp.base_offset
                for i, fut in enumerate(b.futures):
                    off = base + i if base >= 0 else None
                    fut._resolve((self.topic, self.partition, off))
                self.inflight.pop(b.base_seq, None)
                return
        retriable = exc is not None or code in errors.PRODUCE_RETRIABLE
        if retriable:
            if code in (errors.NOT_LEADER, errors.UNKNOWN_TOPIC_OR_PARTITION,
                        errors.NO_LEADER) or exc is not None:
                self.p.meta.invalidate()
            self.backoff_until = time.time() + self.p.retry_backoff
            self._requeue(b)  # requeue before dropping from inflight
            self.inflight.pop(b.base_seq, None)
            return
        err = errors.BrokerError(code, f"{self.topic}-{self.partition}")
        for fut in b.futures:
            fut._fail(err)
        self.inflight.pop(b.base_seq, None)

    def run(self):
        while True:
            now = time.time()
            with self.lock:
                if self.open is not None and (
                        self.stopping or now - self.open.created >= self.p.linger):
                    self._seal_locked()
                can_submit = (now >= self.backoff_until and
                              len(self.inflight) < self.p.window and self.pending)
                batch = self.pending.popleft() if can_submit else None
            if batch is not None:
                self._submit(batch)
                continue
            if self.stopping and self.idle():
                return
            try:
                b, f = self.completions.get(timeout=0.05)
            except queue.Empty:
                continue
            self._complete(b, f)


class MiniKafkaProducer:
    def __init__(self, bootstrap, acks="all", linger_ms=5, batch_records=500,
                 batch_bytes=1 << 20, window=5, request_timeout_ms=15000,
                 retry_backoff_ms=100):
        self.meta = ClusterClient(bootstrap)
        self.acks = -1 if acks in ("all", -1) else 1
        self.linger = linger_ms / 1000
        self.batch_records = batch_records
        self.batch_bytes = batch_bytes
        self.window = window
        self.request_timeout_ms = request_timeout_ms
        self.retry_backoff = retry_backoff_ms / 1000
        self._senders: dict[tuple[str, int], _PartitionSender] = {}
        self._lock = threading.Lock()
        self._rr = 0
        self.pid = self._init_pid()

    def _init_pid(self) -> int:
        last = None
        for _ in range(20):
            try:
                self.meta.refresh()
                resp = self.meta.any_stub().InitProducer(
                    pb.InitProducerRequest(), timeout=5)
                if resp.error == errors.NONE:
                    return resp.producer_id
                last = errors.BrokerError(resp.error, "InitProducer")
            except grpc.RpcError as e:
                last = e
            time.sleep(0.2)
        raise last if last else RuntimeError("InitProducer failed")

    def _partition_for(self, topic: str, key: bytes | None, partition: int | None):
        if partition is not None:
            return partition
        n = self.meta.partition_count(topic)
        if n <= 0:
            raise errors.BrokerError(errors.UNKNOWN_TOPIC_OR_PARTITION, topic)
        if key:
            return zlib.crc32(key) % n
        self._rr += 1
        return self._rr % n

    def send(self, topic: str, value, key=None, partition=None) -> FutureRecordMetadata:
        if isinstance(value, str):
            value = value.encode()
        if isinstance(key, str):
            key = key.encode()
        part = self._partition_for(topic, key, partition)
        with self._lock:
            sender = self._senders.get((topic, part))
            if sender is None:
                sender = _PartitionSender(self, topic, part)
                self._senders[(topic, part)] = sender
        return sender.append(key or b"", value)

    def flush(self, timeout=30.0):
        deadline = time.time() + timeout
        for s in list(self._senders.values()):
            with s.lock:
                s._seal_locked()
        while time.time() < deadline:
            if all(s.idle() for s in self._senders.values()):
                return
            time.sleep(0.01)
        raise TimeoutError("flush timed out")

    def close(self, timeout=30.0):
        try:
            self.flush(timeout)
        finally:
            for s in self._senders.values():
                s.stopping = True
            for s in self._senders.values():
                s.join(timeout=5)
            self.meta.close()
