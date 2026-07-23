"""mini-kafka Python client: idempotent producer, consumer groups, admin.

Imports are lazy (PEP 562) so grpc-free modules (records, errors) stay usable
without grpcio installed — e.g. the cross-language codec tests.
"""
_LAZY = {
    "MiniKafkaProducer": ("minikafka.producer", "MiniKafkaProducer"),
    "MiniKafkaConsumer": ("minikafka.consumer", "MiniKafkaConsumer"),
    "ConsumerRecord": ("minikafka.consumer", "ConsumerRecord"),
    "ClusterClient": ("minikafka.metadata", "ClusterClient"),
    "create_topic": ("minikafka.admin", "create_topic"),
    "describe": ("minikafka.admin", "describe"),
    "BrokerError": ("minikafka.errors", "BrokerError"),
    "CommitFailed": ("minikafka.errors", "CommitFailed"),
}

__all__ = list(_LAZY)


def __getattr__(name):
    if name in _LAZY:
        import importlib
        module, attr = _LAZY[name]
        return getattr(importlib.import_module(module), attr)
    raise AttributeError(f"module 'minikafka' has no attribute {name!r}")
