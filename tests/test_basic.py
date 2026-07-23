"""Produce/consume roundtrip, ordering, offset commit semantics."""
import time
from collections import defaultdict

from minikafka import MiniKafkaConsumer, MiniKafkaProducer, create_topic
from minikafka.errors import INVALID_REQUEST
from minikafka.gen import pb


def consume_n(consumer, n, timeout=30):
    out = []
    deadline = time.time() + timeout
    while len(out) < n and time.time() < deadline:
        out.extend(consumer.poll(timeout_ms=1000))
    return out


def test_produce_consume_roundtrip(cluster):
    topic = "t_basic"
    create_topic(cluster.bootstrap, topic, partitions=3, replication_factor=3)

    prod = MiniKafkaProducer(cluster.bootstrap, acks="all", linger_ms=2)
    futs = [prod.send(topic, f"v{i}", key=f"k{i % 7}") for i in range(300)]
    prod.flush()
    metas = [f.get(timeout=20) for f in futs]
    assert all(m[2] is not None for m in metas), "every record acked with an offset"
    prod.close()

    cons = MiniKafkaConsumer(cluster.bootstrap, "g_basic", [topic])
    records = consume_n(cons, 300)
    assert len(records) == 300
    values = [r.value.decode() for r in records]
    assert sorted(values) == sorted(f"v{i}" for i in range(300)), "no loss, no dups"

    # Same key -> same partition, offsets strictly increasing, send order kept.
    by_key = defaultdict(list)
    for r in records:
        by_key[r.key.decode()].append(r)
    for key, rs in by_key.items():
        assert len({r.partition for r in rs}) == 1
        idx = [int(r.value.decode()[1:]) for r in rs]
        offs = [r.offset for r in rs]
        assert idx == sorted(idx), f"per-key send order broken for {key}"
        assert offs == sorted(offs)

    cons.commit()
    cons.close()

    # Committed offsets survive: a new member of the same group sees nothing.
    cons2 = MiniKafkaConsumer(cluster.bootstrap, "g_basic", [topic])
    assert consume_n(cons2, 1, timeout=3) == []
    cons2.close()


def test_acked_offsets_match_log(cluster):
    topic = "t_offsets"
    create_topic(cluster.bootstrap, topic, partitions=1, replication_factor=3)
    prod = MiniKafkaProducer(cluster.bootstrap, acks="all")
    futs = [prod.send(topic, f"x{i}") for i in range(50)]
    prod.flush()
    offs = [f.get(10)[2] for f in futs]
    prod.close()
    assert offs == list(range(50)), "dense, gap-free offsets from a single producer"


def test_internal_topic_rejects_produce(cluster):
    meta = cluster.client()
    meta.refresh()
    req = pb.ProduceRequest(topic="__offsets", partition=0, producer_id=-1,
                            base_seq=0, acks=1, records=[pb.Record(value=b"x")])
    resp = meta.any_stub().Produce(req, timeout=5)
    assert resp.error == INVALID_REQUEST
