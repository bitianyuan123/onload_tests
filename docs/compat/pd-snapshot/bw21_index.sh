#!/usr/bin/env bash
set -euo pipefail
ds=${1:?Usage: bw21_index.sh DS_DIR BASE_REV CPU NEW_RESULT_DIR}
rev=${2:?}
core=${3:?}
out=${4:?}
mkdir "$out"
root=$(cd "$(dirname "$0")" && pwd)
headers=datasystem/common/object_cache
mkdir -p "$out/A/$headers"
for f in native_row_plan native_row_index; do
    git -C "$ds" show "$rev:src/$headers/$f.h" >"$out/A/$headers/$f.h"
done
export DS_NATIVE_READ_DENSE_PLAN=1 DS_NATIVE_READ_FAST_ROWS=1 DS_NATIVE_READ_RADIX_SORT=1
export DS_NATIVE_READ_ROW_SORT=1 DS_NATIVE_READ_C4_PLANES=0 DS_NATIVE_READ_ROW_MASK=1
export DS_NATIVE_READ_BOUND_PLAN=1 DS_NATIVE_READ_FUSED_PLAN=1 DS_NATIVE_READ_COMPACT_PLAN=1
export DS_NATIVE_READ_CONCURRENCY=1 DS_NATIVE_READ_PLAN_THREADS=1 DS_NATIVE_READ_LINEAR_PLAN=1 DS_NATIVE_READ_PHYSICAL_INDEX=1
for kind in 656 dual c4; do
    flags=()
    case "$kind" in
        656) flags=(-DBW20_LINEAR_BYTES=656) ;;
        dual) flags=(-DBW20_LINEAR_BYTES=584 -DBW21_DUAL) ;;
    esac
    for mode in A B; do
        "${CXX:-g++}" -std=c++17 -O3 -pthread -Wall -Wextra -Werror -I"$out/$mode" -I"$ds/src" \
            -DBW21_PROFILE "${flags[@]}" "$root/bw19_cpu_bench.cpp" -o "$out/$kind-$mode"
    done
    for group in 0 1 2; do
        leg=0
        for mode in A B B A; do
            taskset -c "$core" "$out/$kind-$mode" >"$out/$kind-$group-$leg.csv"
            leg=$((leg+1))
        done
    done
done
python3 - "$out" <<'PY'
import csv
import sys
from pathlib import Path

out = Path(sys.argv[1])
for kind in ("656", "dual", "c4"):
    with (out/f"{kind}-runs.csv").open("w") as result:
        writer = csv.writer(result, lineterminator="\n")
        for i, mode in enumerate("ABBA"*3):
            with (out/f"{kind}-{i//4}-{i%4}.csv").open() as f:
                header, *rows = csv.reader(f)
            if i == 0:
                writer.writerow(["group","leg","mode",*header])
                reference = [r[:8] for r in rows]
            if len(rows) != 9 or [r[:8] for r in rows] != reference:
                raise SystemExit(f"shape, counters or checksum mismatch in {kind} leg {i}")
            writer.writerows([i//4, i%4, mode, *r] for r in rows)
PY
