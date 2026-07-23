"""Idempotent-producer semantics, exercised at the wire level (raw stubs) so
duplicates and gaps are injected deliberately."""
import time

from minikafka import create_topic
from minikafka.errors import NONE, OUT_OF_ORDER_SEQUENCE
from minikafka.gen import pb
from minikafka.records import iter_frames


def leader_stub(cluster, topic, part):
    meta = cluster.client()
    addr = None
    for _ in range(50):
        addr = meta.leader_addr(topic, part)
        if addr:
            break
        time.sleep(0.1)
    assert addr
    return meta.stub(addr), meta


def produce(stub, topic, pid, base_seq, values, acks=-1):
    req = pb.ProduceRequest(topic=topic, partition=0, producer_id=pid,
                            base_seq=base_seq, acks=acks, timeout_ms=10000,
                            records=[pb.Record(value=v) for v in values])
    return stub.Produce(req, timeout=15)


def fetch_all(stub, topic, part=0):
    out = []
    pos = 0
    while True:
        resp = stub.Fetch(pb.FetchRequest(topic=topic, partition=part, offset=pos,
                                          max_bytes=1 << 20, max_wait_ms=0,
                                          replica_id=-1, leader_epoch=-1), timeout=5)
        assert resp.error == NONE
        frames = list(iter_frames(resp.frames))
        if not frames:
            return out
        out.extend(frames)
        pos = frames[-1].offset + 1


def test_duplicate_and_gap_sequences(cluster):
    topic = "t_idem"
    create_topic(cluster.bootstrap, topic, partitions=1, replication_factor=3)
    stub, meta = leader_stub(cluster, topic, 0)
    pid = meta.any_stub().InitProducer(pb.InitProducerRequest(), timeout=5).producer_id

    r1 = produce(stub, topic, pid, 0, [b"a", b"b", b"c"])
    assert (r1.error, r1.base_offset) == (NONE, 0)

    # Exact retransmit of the last batch: acked at the original offsets, and
    # crucially NOT appended again.
    r2 = produce(stub, topic, pid, 0, [b"a", b"b", b"c"])
    assert (r2.error, r2.base_offset) == (NONE, 0)

    # A sequence gap means lost batches in between: rejected, producer must
    # retry the missing batch first.
    r3 = produce(stub, topic, pid, 10, [b"x"])
    assert r3.error == OUT_OF_ORDER_SEQUENCE

    # Next expected sequence continues normally.
    r4 = produce(stub, topic, pid, 3, [b"d", b"e"])
    assert (r4.error, r4.base_offset) == (NONE, 3)

    frames = fetch_all(stub, topic)
    assert [f.value for f in frames] == [b"a", b"b", b"c", b"d", b"e"]
    assert [f.seq for f in frames] == [0, 1, 2, 3, 4]
    assert all(f.producer_id == pid for f in frames)
