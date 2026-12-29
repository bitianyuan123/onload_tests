#!/usr/bin/env bash
# CPU metadata and address planning only. No Worker, URMA or GPU.
set -euo pipefail
ds=${1:?Usage: bw20_cpu.sh DS_CHECKOUT NEW_RESULT_DIR [656|584]}
out=${2:?Use a new result directory}
size=${3:-656}
[[ "$size" = 656 || "$size" = 584 ]] || { echo "expected 584 or 656" >&2; exit 2; }
mkdir "$out"
trap 'rm -f -- "$out/replay"' EXIT
"${CXX:-g++}" -std=c++17 -O3 -g0 -pthread -Wall -Wextra -Werror -I"$ds/src" -DBW20_LINEAR_BYTES="$size" \
    "$(dirname "$0")/bw19_cpu_bench.cpp" -o "$out/replay"
export DS_NATIVE_READ_DENSE_PLAN=1 DS_NATIVE_READ_FAST_ROWS=1 DS_NATIVE_READ_RADIX_SORT=1
export DS_NATIVE_READ_ROW_SORT=1 DS_NATIVE_READ_C4_PLANES=0 DS_NATIVE_READ_ROW_MASK=1
export DS_NATIVE_READ_BOUND_PLAN=1 DS_NATIVE_READ_FUSED_PLAN=1 DS_NATIVE_READ_COMPACT_PLAN=1
export DS_NATIVE_READ_CONCURRENCY=1 DS_NATIVE_READ_PLAN_THREADS=1
pin=()
if [[ -n ${BW20_CPU:-} ]]; then pin=(taskset -c "$BW20_CPU"); fi
for i in 0 1 2 3; do
    on=0
    if (( i == 1 || i == 2 )); then on=1; fi
    DS_NATIVE_READ_LINEAR_PLAN=$on DS_NATIVE_READ_PHYSICAL_INDEX=$on "${pin[@]}" "$out/replay" >"$out/$i.csv"
done
python3 - "$out" "$size" <<'PY'
import csv
import pathlib
import statistics
import sys
directory = pathlib.Path(sys.argv[1])
arms = []
for index in range(4):
    with (directory / f"{index}.csv").open() as f:
        arms.append(list(csv.DictReader(f)))
if any(len(arm) != 6 for arm in arms):
    raise SystemExit("incomplete replay")
writer = csv.writer(sys.stdout, lineterminator="\n")
writer.writerow(["bytes", "batch", "miss", "pages", "working_pages", "checksum", "off_ns", "on_ns", "change_pct"])
for group in zip(*arms):
    fields = ("batch", "miss", "pages", "working_pages", "checksum", "total_keys")
    if len({tuple(row[k] for k in fields) for row in group}) != 1:
        raise SystemExit("inconsistent replay")
    times = [int(row["total_ns"]) for row in group]
    before = statistics.mean([times[0], times[3]])
    after = statistics.mean(times[1:3])
    writer.writerow([sys.argv[2], *(group[0][k] for k in fields[:-1]), before, after, round(100 * (after/before - 1), 2)])
PY
