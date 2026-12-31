#!/usr/bin/env bash
# Usage: bw24_ring_shm.sh /path/to/datasystem > ring.csv
# Add --pull 4 to compare concurrent static slices and four-chain claims on the same SQ ring.
set -euo pipefail
flags=()
if [[ $# -eq 3 && $2 == --pull && $3 =~ ^([1-9]|[1-5][0-9]|6[0-4])$ ]]; then
    flags+=("-DBW25_RING_PULL=$3")
elif [[ $# -ne 1 ]]; then
    echo "Usage: $0 /path/to/datasystem [--pull 1..64]" >&2
    exit 2
fi
if [[ ! -f "$1/src/datasystem/common/rdma/native_read_pipeline.h" ]]; then
    echo "Unable to find native_read_pipeline.h under $1" >&2
    exit 2
fi
here=$(cd -- "$(dirname -- "$0")" && pwd)
build=$(mktemp -d "${TMPDIR:-/tmp}/bw24-ring.XXXXXXXX")
trap 'rm -rf -- "$build"' EXIT
"${CXX:-c++}" "${flags[@]}" -I"$1/src" -std=c++17 -O2 -g0 -pthread -Wall -Wextra \
    "$here/bw24_ring_shm.cpp" -o "$build/ring"
"$build/ring"
