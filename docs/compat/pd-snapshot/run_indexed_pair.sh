#!/usr/bin/env bash
# Compare a single change in four fresh processes. The issuer trace must also be set at A startup.
set -euo pipefail
umask 077
out=${1:?new directory}
cfg=${2:?configuration}
mode=${3:?worker or client}
cycles=${4:?cycles}
axis=${5:?compact or gc}
shift 5
[[ $axis == compact || $axis == gc ]] || exit 2
dir=$(cd "$(dirname "$0")" && pwd)
mkdir -m 700 "$out"
export HISPARSE_ROWS_TABLE=local HISPARSE_CHECK_COMPACT_PLAN=1
export DS_NATIVE_READ_PROFILE=${DS_NATIVE_READ_PROFILE:-0}
trace=()
case ${DS_NATIVE_READ_TRACE:-0} in 1) trace=(--trace);; 0) ;; *) exit 2;; esac
for order in ab ba; do
    for pos in 0 1; do
        arm=${order:pos:1}
        unset HISPARSE_GC_THRESHOLDS
        export DS_NATIVE_READ_COMPACT_PLAN=1
        if [[ $axis == compact && $arm == a ]]; then export DS_NATIVE_READ_COMPACT_PLAN=0; fi
        if [[ $axis == gc && $arm == b ]]; then export HISPARSE_GC_THRESHOLDS=1000000,1000,1000; fi
        printf '%s %s %s %s\n' "$(date -u +%FT%TZ)" "$axis" "$order" "$arm" >> "$out/order.txt"
        bash "$dir/run_rows.sh" "$out/$order/$arm" "$cfg" "$mode" indexed "$cycles" "$@"
    done
done
"${PYTHON:-python}" -B "$dir/diagnose_reads.py" "$axis" "$out" "${trace[@]}" > "$out/summary.jsonl"
