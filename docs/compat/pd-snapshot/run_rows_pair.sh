#!/usr/bin/env bash
# Repeat in reverse order. One directory is one table mode and one transport policy.
set -euo pipefail
umask 077
dir=$(cd "$(dirname "$0")" && pwd)
out=${1:?new directory}
config=${2:?configuration file}
mode=${3:?worker or client}
cycles=${4:?cycles}
shift 4
[[ $mode == worker && $# == 0 || $mode == client && $# == 1 && ${1:-} == --trusted-client ]] || exit 2
mkdir -m 700 "$out"
for order in ab ba; do
    arms=(grouped native_rows)
    if [[ $order == ba ]]; then arms=(native_rows grouped); fi
    for arm in "${arms[@]}"; do
        bash "$dir/run_rows.sh" "$out/$order" "$config" "$mode" "$arm" "$cycles" "$@"
    done
    "${PYTHON:-python}" -B "$dir/row_decode.py" compare "$out/$order" > "$out/$order/compare.json"
done
"${PYTHON:-python}" -B - "$out" <<'PY'
import json
from pathlib import Path
import sys

data = [json.loads((Path(sys.argv[1]) / order / "compare.json").read_text()) for order in ("ab", "ba")]
runs = [r for pair in data for r in pair["runs"].values()]
for key in ("table", "mode", "inputs", "digest", "warmup", "steps", "profile"):
    if len({r[key] for r in runs}) != 1:
        raise RuntimeError(f"mismatched {key}")
for shape in data[0]["by_shape"]:
    for order, result in zip(("ab", "ba"), data):
        row = result["by_shape"][shape]
        for metric in ("wall_ns", "cpu_ns", "wall_plus_release_ns"):
            print(order, shape, metric, "grouped", row["grouped"][metric], "native", row["native_rows"][metric],
                  "delta", row["paired_native_minus_grouped_ns"][metric])
PY
