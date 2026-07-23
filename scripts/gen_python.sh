#!/usr/bin/env bash
# Generates Python gRPC stubs into clients/python/minikafka/gen/.
set -euo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)"
python3 -m grpc_tools.protoc -I proto \
  --python_out=clients/python/minikafka/gen \
  --grpc_python_out=clients/python/minikafka/gen \
  proto/minikafka.proto
echo "generated clients/python/minikafka/gen/minikafka_pb2*.py"
