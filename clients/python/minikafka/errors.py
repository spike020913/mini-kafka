"""Error codes (mirror of proto enum Err) and client-side retry policy."""
from __future__ import annotations

NONE = 0
UNKNOWN_TOPIC_OR_PARTITION = 1
NOT_LEADER = 2
OFFSET_OUT_OF_RANGE = 3
OUT_OF_ORDER_SEQUENCE = 4
NOT_ENOUGH_REPLICAS = 5
REQUEST_TIMED_OUT = 6
BUSY = 7
NOT_COORDINATOR = 8
REBALANCE_IN_PROGRESS = 9
ILLEGAL_GENERATION = 10
UNKNOWN_MEMBER = 11
NOT_CONTROLLER = 12
FENCED_LEADER_EPOCH = 13
NO_LEADER = 14
INVALID_REQUEST = 15

NAMES = {
    0: "NONE", 1: "UNKNOWN_TOPIC_OR_PARTITION", 2: "NOT_LEADER",
    3: "OFFSET_OUT_OF_RANGE", 4: "OUT_OF_ORDER_SEQUENCE", 5: "NOT_ENOUGH_REPLICAS",
    6: "REQUEST_TIMED_OUT", 7: "BUSY", 8: "NOT_COORDINATOR",
    9: "REBALANCE_IN_PROGRESS", 10: "ILLEGAL_GENERATION", 11: "UNKNOWN_MEMBER",
    12: "NOT_CONTROLLER", 13: "FENCED_LEADER_EPOCH", 14: "NO_LEADER",
    15: "INVALID_REQUEST",
}

# Safe to retry blindly on the produce path: either transient cluster state
# (failover, metadata propagation) or an ambiguous outcome that idempotent
# sequence numbers make safe to resend.
PRODUCE_RETRIABLE = {
    UNKNOWN_TOPIC_OR_PARTITION, NOT_LEADER, NOT_ENOUGH_REPLICAS,
    REQUEST_TIMED_OUT, BUSY, NO_LEADER, OUT_OF_ORDER_SEQUENCE,
}


class BrokerError(Exception):
    def __init__(self, code: int, where: str = ""):
        self.code = code
        super().__init__(f"{NAMES.get(code, code)}{' @ ' + where if where else ''}")


class CommitFailed(Exception):
    """Offset commit fenced (rebalance/generation): rejoin and reprocess."""
