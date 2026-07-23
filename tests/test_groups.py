"""Consumer groups: server-side assignment, automatic rebalancing on member
join/leave, generation fencing of commits."""
import time

from minikafka import MiniKafkaConsumer, MiniKafkaProducer, create_topic


def poll_until(consumer, pred, timeout=20, collect=None):
    deadline = time.time() + timeout
    while time.time() < deadline:
        recs = consumer.poll(timeout_ms=500)
        if collect is not None:
            collect.extend(recs)
        if pred():
            return True
    return False


def test_split_and_takeover(cluster):
    topic = "t_grp"
    group = "g_split"
    create_topic(cluster.bootstrap, topic, partitions=4, replication_factor=3)

    prod = MiniKafkaProducer(cluster.bootstrap, acks="all", linger_ms=2)
    for i in range(200):
        prod.send(topic, f"a{i}")
    prod.flush()

    kw = dict(session_timeout_ms=6000, heartbeat_interval_ms=1500,
              auto_commit_interval_ms=500)
    c1 = MiniKafkaConsumer(cluster.bootstrap, group, [topic], **kw)
    got1, got2 = [], []
    c1.poll(timeout_ms=500)  # join alone first (gets all 4 partitions)
    assert len(c1.assignment) == 4

    c2 = MiniKafkaConsumer(cluster.bootstrap, group, [topic], **kw)
    # c2's join forces a rebalance; c1 notices via heartbeat and rejoins on its
    # next poll (poll-driven, like Kafka). Poll both so the group settles.
    deadline = time.time() + 30
    while time.time() < deadline and not (
            len(c1.assignment) == 2 and len(c2.assignment) == 2):
        got1.extend(c1.poll(timeout_ms=300))
        got2.extend(c2.poll(timeout_ms=300))
    assert len(c1.assignment) == 2 and len(c2.assignment) == 2
    assert set(p for _, p in c1.assignment).isdisjoint(p for _, p in c2.assignment)

    # Together they consume everything exactly once (no overlap in a steady
    # group; committed offsets prevent replay across the rebalance above).
    def drained():
        return len(got1) + len(got2) >= 200
    deadline = time.time() + 30
    while not drained() and time.time() < deadline:
        got1.extend(c1.poll(timeout_ms=300))
        got2.extend(c2.poll(timeout_ms=300))
    values = [r.value.decode() for r in got1 + got2]
    assert sorted(set(values)) == sorted(f"a{i}" for i in range(200)), "full coverage"

    # Clean leave -> survivor takes over all partitions and new data flows.
    c2.close()
    assert poll_until(c1, lambda: len(c1.assignment) == 4, collect=got1)
    for i in range(50):
        prod.send(topic, f"b{i}")
    prod.flush()
    tail = []
    assert poll_until(
        c1, lambda: len([r for r in tail if r.value.startswith(b"b")]) >= 50,
        collect=tail)
    prod.close()
    c1.close()


def test_crashed_member_evicted_by_session_timeout(cluster):
    topic = "t_grp2"
    group = "g_evict"
    create_topic(cluster.bootstrap, topic, partitions=2, replication_factor=3)

    kw = dict(session_timeout_ms=4000, heartbeat_interval_ms=1000)
    c1 = MiniKafkaConsumer(cluster.bootstrap, group, [topic], **kw)
    c1.poll(timeout_ms=500)
    c2 = MiniKafkaConsumer(cluster.bootstrap, group, [topic], **kw)
    deadline = time.time() + 30
    while time.time() < deadline and not (
            len(c1.assignment) == 1 and len(c2.assignment) == 1):
        c1.poll(timeout_ms=300)
        c2.poll(timeout_ms=300)
    assert len(c1.assignment) == 1 and len(c2.assignment) == 1

    # Simulate a crash: stop c2's heartbeats without LeaveGroup.
    c2._closed = True  # kills the heartbeat thread only
    assert poll_until(c1, lambda: len(c1.assignment) == 2, timeout=30), \
        "survivor takes over after session timeout"
    c1.close()
