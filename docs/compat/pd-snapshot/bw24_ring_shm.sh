#!/usr/bin/env bash
# Usage: bw24_ring_shm.sh /path/to/datasystem > ring.csv
set -euo pipefail
if [[ $# -ne 1 || ! -f "$1/src/datasystem/common/rdma/native_read_pipeline.h" ]]; then
    echo "Usage: $0 /path/to/datasystem" >&2
    exit 2
fi
here=$(cd -- "$(dirname -- "$0")" && pwd)
build=$(mktemp -d "${TMPDIR:-/tmp}/bw24-ring.XXXXXXXX")
trap 'rm -rf -- "$build"' EXIT
"${CXX:-c++}" -I"$1/src" -std=c++17 -O2 -g0 -pthread -Wall -Wextra \
    "$here/bw24_ring_shm.cpp" -o "$build/ring"
"$build/ring"
