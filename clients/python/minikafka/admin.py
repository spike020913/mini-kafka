"""Admin helpers: topic creation and cluster introspection."""
from __future__ import annotations

import time

import grpc

from . import errors
from .gen import pb
from .metadata import ClusterClient


def create_topic(bootstrap, topic: str, partitions: int = 4,
                 replication_factor: int = 3, timeout: float = 15.0):
    """Creates a topic (idempotent) and waits until every partition has a
    leader. Any broker accepts the request and forwards it to the controller."""
    meta = bootstrap if isinstance(bootstrap, ClusterClient) else ClusterClient(bootstrap)
    deadline = time.time() + timeout
    req = pb.CreateTopicRequest(name=topic, partitions=partitions,
                                replication_factor=replication_factor)
    while True:
        if time.time() > deadline:
            raise TimeoutError(f"create_topic({topic}) timed out")
        try:
            meta.refresh()
            resp = meta.any_stub().CreateTopic(req, timeout=5)
            if resp.error == errors.NONE:
                break
            if resp.error == errors.INVALID_REQUEST:
                raise errors.BrokerError(resp.error, f"create_topic({topic})")
            # NOT_CONTROLLER / NOT_ENOUGH_REPLICAS: cluster still forming
        except grpc.RpcError:
            pass
        time.sleep(0.2)
    while time.time() < deadline:
        resp = meta.refresh()
        for t in resp.meta.topics:
            if t.name == topic and all(p.leader >= 0 for p in t.partitions):
                return
        time.sleep(0.2)
    raise TimeoutError(f"topic {topic} has leaderless partitions")


def describe(bootstrap) -> dict:
    """Returns {topic: [(partition, leader, epoch, replicas, isr), ...]} plus
    alive brokers — handy for debugging and tests."""
    meta = bootstrap if isinstance(bootstrap, ClusterClient) else ClusterClient(bootstrap)
    resp = meta.refresh()
    out = {"brokers": {b.id: b.addr for b in resp.brokers},
           "version": resp.meta.version, "topics": {}}
    for t in resp.meta.topics:
        out["topics"][t.name] = [
            (p.id, p.leader, p.leader_epoch, list(p.replicas), list(p.isr))
            for p in t.partitions]
    return out
