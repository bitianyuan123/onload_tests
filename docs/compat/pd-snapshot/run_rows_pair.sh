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
pair=${HISPARSE_ROWS_PAIR:-grouped}
case "$pair" in
    grouped) a=grouped; b=native_rows ;;
    indexed)
        [[ ${HISPARSE_ROWS_TABLE:-local} == local ]] || exit 2
        a=native_rows; b=indexed ;;
    *) exit 2 ;;
esac
mkdir -m 700 "$out"
for order in ab ba; do
    arms=("$a" "$b")
    if [[ $order == ba ]]; then arms=("$b" "$a"); fi
    for arm in "${arms[@]}"; do
        bash "$dir/run_rows.sh" "$out/$order" "$config" "$mode" "$arm" "$cycles" "$@"
    done
    "${PYTHON:-python}" -B "$dir/row_decode.py" compare "$out/$order" --pair "$pair" > "$out/$order/compare.json"
done
"${PYTHON:-python}" -B - "$out" <<'PY'
import json
from pathlib import Path
import sys

data = [json.loads((Path(sys.argv[1]) / order / "compare.json").read_text()) for order in ("ab", "ba")]
runs = [r for pair in data for r in pair["runs"].values()]
for key in ("table", "mode", "inputs", "digest", "warmup", "steps", "profile", "pattern"):
    if len({r[key] for r in runs}) != 1:
        raise RuntimeError(f"mismatched {key}")
if len({r["lifecycle"]["input_sha256"] for r in runs}) != 1:
    raise RuntimeError("mismatched canonical C4 prefill")
for key in ("gc_policy", "compact_plan", "check_compact_plan", "layout", "page_bytes", "chain", "depth", "issuer_trace", "planes", "dst_sge", "events", "metrics"):
    if any(r.get(key) != runs[0].get(key) for r in runs):
        raise RuntimeError(f"mismatched {key}")
for order, pair in zip(("ab", "ba"), data):
    for arm, record in pair["runs"].items():
        print(order, arm, "wall+release", record["read_release_sum_ns"], "with setup", record["with_setup_sum_ns"])
for shape in data[0]["by_shape"]:
    for order, result in zip(("ab", "ba"), data):
        row = result["by_shape"][shape]
        for metric in ("wall_ns", "cpu_ns", "wall_plus_release_ns"):
            a, b = result["baseline"], result["candidate"]
            print(order, shape, metric, a, row[a][metric], b, row[b][metric],
                  "delta", row[result["delta_key"]][metric])
PY
