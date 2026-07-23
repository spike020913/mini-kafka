"""Kill -9 the partition leader mid-produce: every acked write must survive
the failover, appear exactly once in the log, and the killed broker must
rejoin the ISR after restarting."""
import time

from minikafka import MiniKafkaProducer, create_topic
from minikafka.errors import NONE
from minikafka.gen import pb
from minikafka.records import iter_frames

TOPIC = "t_failover"
RF = 3


def read_partition(meta, topic, part, timeout=30):
    """Reads [0, HW) of a partition from its current leader."""
    out = []
    pos = 0
    deadline = time.time() + timeout
    while time.time() < deadline:
        addr = meta.leader_addr(topic, part)
        if not addr:
            meta.invalidate()
            time.sleep(0.2)
            continue
        try:
            resp = meta.stub(addr).Fetch(
                pb.FetchRequest(topic=topic, partition=part, offset=pos,
                                max_bytes=1 << 20, max_wait_ms=0, replica_id=-1,
                                leader_epoch=-1), timeout=5)
        except Exception:
            meta.invalidate()
            time.sleep(0.2)
            continue
        if resp.error != NONE:
            meta.invalidate()
            time.sleep(0.2)
            continue
        frames = list(iter_frames(resp.frames))
        out.extend(frames)
        if frames:
            pos = frames[-1].offset + 1
        elif pos >= resp.high_watermark:
            return out
    raise TimeoutError("could not drain partition")


def test_leader_kill_zero_acked_loss(fresh_cluster):
    c = fresh_cluster
    create_topic(c.bootstrap, TOPIC, partitions=2, replication_factor=RF)
    prod = MiniKafkaProducer(c.bootstrap, acks="all", linger_ms=2, window=3,
                             request_timeout_ms=8000)
    acked = {}  # value -> (partition, offset-or-None)

    def send_wave(tag, n, get_timeout=60):
        futs = [(f"{tag}-{i}", prod.send(TOPIC, f"{tag}-{i}")) for i in range(n)]
        prod.flush(timeout=get_timeout)
        for v, f in futs:
            meta = f.get(get_timeout)
            acked[v] = (meta[1], meta[2])

    send_wave("pre", 500)

    victim = c.leader_of(TOPIC, 0)
    old_epoch = c.topology(TOPIC)[0][1]
    assert victim >= 0
    c.kill(victim)  # SIGKILL: no flush, no dereg — the crash case

    # Produce straight through the failover; retries + idempotence do the rest.
    send_wave("mid", 1000)

    topo = c.topology(TOPIC)[0]
    assert topo[0] != victim and topo[0] >= 0, "new leader elected"
    assert topo[1] > old_epoch, "leader epoch bumped"
    assert victim not in topo[3], "dead broker dropped from ISR"

    # Restart the victim: it must truncate/catch up and re-enter the ISR.
    c.start_broker(victim)
    c.wait_full_isr(TOPIC, RF, timeout=90)

    send_wave("post", 300)
    prod.close()

    # Audit the full log: every acked value exactly once, offsets matching.
    meta = c.client()
    seen = {}
    for p in (0, 1):
        for fr in read_partition(meta, TOPIC, p):
            v = fr.value.decode()
            seen.setdefault(v, []).append((p, fr.offset))
    missing = [v for v in acked if v not in seen]
    dups = {v: locs for v, locs in seen.items() if len(locs) > 1}
    assert not missing, f"ACKED WRITES LOST: {missing[:10]} (+{len(missing)} total)"
    assert not dups, f"duplicates in log: {list(dups.items())[:10]}"
    for v, (part, off) in acked.items():
        if off is not None:
            assert seen[v][0] == (part, off), f"offset mismatch for {v}"
