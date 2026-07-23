#!/usr/bin/env bash
# Builds the broker, bench tool, and C++ unit tests into build/.
set -euo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)"
cmake -B build -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build -j "$(getconf _NPROCESSORS_ONLN)"
echo "binaries: build/minikafka_broker build/mk_bench build/mk_unit_tests"
