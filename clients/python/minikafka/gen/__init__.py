# Generated gRPC stubs live in this directory (see scripts/gen_python.sh).
# grpcio-tools emits absolute imports ("import minikafka_pb2"), so the
# directory itself must be importable.
import os
import sys

_here = os.path.dirname(os.path.abspath(__file__))
if _here not in sys.path:
    sys.path.insert(0, _here)

try:
    import minikafka_pb2 as pb          # noqa: E402
    import minikafka_pb2_grpc as rpc    # noqa: E402
except ImportError as e:  # pragma: no cover
    raise ImportError(
        "protobuf stubs missing — run scripts/gen_python.sh first") from e

__all__ = ["pb", "rpc"]
