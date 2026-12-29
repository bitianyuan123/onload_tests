#!/usr/bin/env bash
# Run inside an idle developer build or in a separate field diagnostic window.
set -euo pipefail
ds=${1:?DataSystem source root}
cpu=${2:?logical CPU}
out=${3:?new directory}
mkdir "$out"
policy=${4:-1}
[[ $policy == 1 || $policy == 2 ]] || exit 2
src=$(cd "$(dirname "$0")" && pwd)
taskset -c "$cpu" "${CXX:-g++}" -I"$ds/src" -std=c++17 -O3 -Wall -Wextra -Werror -pthread \
  "$src/bw19_cpu_bench.cpp" -o "$out/bench"
export DS_NATIVE_READ_DENSE_PLAN=1 DS_NATIVE_READ_FAST_ROWS=1 DS_NATIVE_READ_RADIX_SORT=1
export DS_NATIVE_READ_ROW_SORT=1 DS_NATIVE_READ_C4_PLANES=0
for i in {0..7};do
  on=0
  if (( i%4==1 || i%4==2 ));then on=1;fi
  DS_NATIVE_READ_ROW_MASK=$on DS_NATIVE_READ_BOUND_PLAN=$on DS_NATIVE_READ_FUSED_PLAN=$((on*policy)) \
    taskset -c "$cpu" "$out/bench" >"$out/$i.csv"
done
python3 -B - "$out" "$policy" <<'PY'
from pathlib import Path
import csv,sys
root=Path(sys.argv[1])
runs=[list(csv.DictReader((root/f"{i}.csv").open())) for i in range(8)]
if any(len(rows)!=6 for rows in runs):
    raise ValueError("incomplete CPU replay")
print("batch,miss,pages,working_pages,keys,block,field,off_us,on_us,ratio")
for group in zip(*runs,strict=True):
    names="batch miss pages working_pages total_keys checksum".split()
    if len({tuple(r[k] for k in names) for r in group})!=1:
        raise ValueError("changed workload or transfer/spans checksum")
    shape=tuple(int(group[0][k]) for k in names[:4])
    for i,row in enumerate(group):
        hit=128*int(i%4 in (1,2))
        fused=0 if sys.argv[2]=="2" and shape==(80,64,4096,4096) else hit
        if int(row["fused_hits"])!=fused or int(row["mask_hits"])!=hit*int(shape[0] in (1,4)):
            raise ValueError("unexpected fast path")
    for b in (0,4):
        for k in ("index_ns","bind_ns","plan_ns","total_ns"):
            a,x,y,d=[int(v[k]) for v in group[b:b+4]]
            print(*shape,int(group[0]["total_keys"])/128,b//4,k,(a+d)/2000,(x+y)/2000,(x+y)/(a+d),sep=",")
PY
