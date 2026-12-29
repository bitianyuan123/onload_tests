#!/usr/bin/env bash
# Run with a DS source tree and the matching UMDK SDK (contains ub/umdk/urma/urma_types.h).
set -euo pipefail
ds=${1:?Usage: bw21_wr_bench.sh DS_DIR BASE_REV SDK_INCLUDE CPU NEW_RESULT_DIR}
rev=${2:?}
inc=${3:?}
core=${4:?}
out=${5:?}
mkdir "$out"
root=$(cd "$(dirname "$0")" && pwd)
header=datasystem/common/rdma/native_read_wr.h
mkdir -p "$out/base/$(dirname "$header")"
git -C "$ds" show "$rev:src/$header" >"$out/base/$header"
test -r "$inc/ub/umdk/urma/urma_types.h"
for arm in old new; do
    tree=$ds/src
    if [[ $arm == old ]]; then tree=$out/base; fi
    "${CXX:-g++}" -std=c++17 -O3 -Wall -Wextra -Werror -I"$inc" -I"$tree" \
        "$root/bw21_wr_bench.cpp" -o "$out/$arm"
done
for arm in old1 new1 new2 old2; do
    taskset -c "$core" "$out/${arm%?}" >"$out/$arm.csv"
done
python3 - "$out" <<'PY'
import csv
import sys
from pathlib import Path

out = Path(sys.argv[1])
data = []
for arm in ("old1", "new1", "new2", "old2"):
    with (out / (arm + ".csv")).open() as f:
        data.append(list(csv.DictReader(f)))
if any(len(records) != 16 for records in data):
    sys.exit("incomplete WR replay")
report = csv.writer(sys.stdout, lineterminator="\n")
keys = ("shape", "chain", "width", "planes", "posts", "wrs", "checksum", "samples")
report.writerow((*keys, "old_hits", "new_hits", "a1_ns_wr", "b1_ns_wr", "b2_ns_wr", "a2_ns_wr"))
for rows in zip(*data):
    identity = {tuple(row[k] for k in keys) for row in rows}
    if len(identity) != 1:
        sys.exit("mismatched chain workload or checksum")
    report.writerow((*identity.pop(), rows[0]["template_hits"], rows[1]["template_hits"],
                     *(row["p50_ns_per_wr"] for row in rows)))
PY
