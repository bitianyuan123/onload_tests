#!/usr/bin/env bash
# Build just the two in-memory bindings. No Worker, transport or GPU connection.
set -euo pipefail
umask 077
old=$(realpath "${1:?previous indexed SDK checkout}")
new=$(realpath "${2:?current SDK checkout}")
out=$(realpath -m "${3:?new output directory}")
tree=${4:-B}
[[ $tree == B || $tree == M ]] || exit 2
dir=$(cd "$(dirname "$0")" && pwd)
cd "$dir"
mkdir -m 700 "$out"
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 HISPARSE_NATIVE_READ_GROUPS=1 HISPARSE_NATIVE_READ_SHARD_BYTES=0
export PYTHONPATH="$dir:$dir/../../..${PYTHONPATH:+:$PYTHONPATH}"
for sdk in "$old" "$new"; do
    tag=current
    if [[ $sdk == "$old" ]]; then tag=prior; fi
    mkdir "$out/$tag"
    python3 -B - "$sdk" "$out/$tag" <<'PY'
import os
from pathlib import Path
import sys
import measure_rows_cpu
includes = os.environ.get("PYBIND11_INCLUDE_DIR")
if not includes:
    import pybind11
    includes = pybind11.get_include()
measure_rows_cpu.build(Path(sys.argv[1]), sys.argv[2], Path(includes))
PY
done
for arm in old-ab expanded-ab compact-ab compact-ba expanded-ba old-ba; do
    sdk=$new
    tag=current
    export DS_NATIVE_READ_COMPACT_PLAN=0
    case $arm in
        old-*) sdk=$old; tag=prior ;;
        compact-*) export DS_NATIVE_READ_COMPACT_PLAN=1 ;;
    esac
    PYTHONPATH="$out/$tag:$PYTHONPATH" python3 -B measure_compact_cpu.py "$sdk" "$out/$tree-$arm.csv" \
        --cycles "${CYCLES:-512}"
done
python3 -B summarize_compact_cpu.py "$out" "$out/report.csv" --tree "$tree"
