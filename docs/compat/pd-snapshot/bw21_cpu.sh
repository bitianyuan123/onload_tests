#!/usr/bin/env bash
# Linux x86_64/aarch64. All compiler and replay invocations are sequential.
set -euo pipefail
b089=$(realpath "${1:?Usage: bw21_cpu.sh B089 MAIN PYBIND_INCLUDE CPU NEW_DIRECTORY}")
main=$(realpath "${2:?}")
inc=$(realpath "${3:?}")
core=${4:?}
mkdir "${5:?}"
out=$(realpath "$5")
cd "$(dirname "$0")"
repo=$(realpath ../../..)
export PYTHONPATH="$repo:$PWD" PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
export HISPARSE_OPS_LIBRARY="$out/libplan.so" HISPARSE_CPU_PLANS=1
"${CXX:-g++}" -std=c++17 -O3 -Wall -Wextra -Werror -fPIC -shared "$repo/hisparse_onload/native/spans.cpp" \
    -o "$HISPARSE_OPS_LIBRARY"
taskset -c "$core" python3 bw21_routes.py --iterations 96 --out "$out/routes.csv" >"$out/pool.log"
for name in b089 main; do
    ds=${!name}
    mkdir "$out/$name"
    python3 - "$ds" "$out/$name" "$inc" <<'PY'
from pathlib import Path
import sys
from measure_rows_cpu import build
build(Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3]), shm=True)
PY
    for batch in 4 64 128; do
        leg=0
        for plan in 0 1 1 0; do
            leg=$((leg+1))
            HISPARSE_CPU_PLANS="$plan" taskset -c "$core" python3 bw21_shm.py "$ds" --binding "$out/$name" \
                --batch "$batch" --steps 64 --output "$out/$name-b$batch-$leg.json" >>"$out/shm.log"
        done
    done
done
python3 bw21_shm.py summarize "$out" --output "$out/shm.csv"
i=0
for batch in 4 128; do
    for stride in 65536 2097152 2097152 65536; do
        i=$((i+1))
        taskset -c "$core" python3 bw21_shm.py "$b089" --binding "$out/b089" --batch "$batch" --stride "$stride" \
            --steps 128 --output "$out/stride$i.json" >>"$out/stride.log"
    done
done
python3 bw21_stride.py "$out"
