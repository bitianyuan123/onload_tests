#!/usr/bin/env bash
# Each process measures one configuration. Worker chain/depth changes require separate A restarts.
set -euo pipefail
umask 077
out=${1:?new directory}
cfg=${2:?configuration}
mode=${3:?worker or client}
cycles=${4:?cycles}
axis=${5:?compact, gc, layout, planes, chain, depth, events or metrics}
shift 5
[[ $mode == worker && $# == 0 || $mode == client && $# == 1 && ${1:-} == --trusted-client ]] || exit 2
dir=$(cd "$(dirname "$0")" && pwd)
export HISPARSE_ROWS_TABLE=local HISPARSE_CHECK_COMPACT_PLAN=1
export DS_NATIVE_READ_PROFILE=${DS_NATIVE_READ_PROFILE:-0}
trace=()
case ${DS_NATIVE_READ_TRACE:-0} in 1) trace=(--trace);; 0) ;; *) exit 2;; esac
chain=${DS_NATIVE_READ_CHAIN:-16}
depth=${DS_NATIVE_READ_PIPELINE:-4}
events=${DS_NATIVE_READ_EVENTS:-0}
metrics=${DS_NATIVE_READ_WR_METRICS:-1}
case "$axis" in
    compact|gc) ;;
    layout) [[ ${DS_NATIVE_READ_C4_PLANES:-0} == 0 ]] || exit 2 ;;
    planes) export HISPARSE_ROWS_LAYOUT=interleaved DS_NATIVE_READ_DST_SGE=2 ;;
    chain|depth|events|metrics)
        if [[ $mode != client ]]; then
            echo 'Worker tuning requires A restarts. Use run_rows.sh per arm and diagnose_reads.py.' >&2
            exit 2
        fi
        candidate=${HISPARSE_ROWS_CANDIDATE:?set a distinct candidate value}
        if [[ $axis == chain ]]; then
            [[ $candidate =~ ^([1-9]|[12][0-9]|3[0-2])$ && $candidate != "$chain" ]] || exit 2
        elif [[ $axis == depth ]]; then
            [[ $candidate =~ ^[1-4]$ && $candidate != "$depth" ]] || exit 2
        elif [[ $axis == events ]]; then
            [[ $candidate =~ ^[0-2]$ && $candidate != "$events" ]] || exit 2
        else
            [[ $candidate =~ ^[01]$ && $candidate != "$metrics" ]] || exit 2
        fi ;;
    *) exit 2 ;;
esac
mkdir -m 700 "$out"
for order in ab ba; do
    for pos in 0 1; do
        arm=${order:pos:1}
        unset HISPARSE_GC_THRESHOLDS
        export DS_NATIVE_READ_COMPACT_PLAN=1 DS_NATIVE_READ_CHAIN="$chain" DS_NATIVE_READ_PIPELINE="$depth"
        export DS_NATIVE_READ_EVENTS="$events" DS_NATIVE_READ_WR_METRICS="$metrics"
        case "$axis/$arm" in
            compact/a) export DS_NATIVE_READ_COMPACT_PLAN=0 ;;
            gc/b) export HISPARSE_GC_THRESHOLDS=1000000,1000,1000 ;;
            layout/a) export HISPARSE_ROWS_LAYOUT=c4 ;;
            layout/b) export HISPARSE_ROWS_LAYOUT=interleaved ;;
            planes/a) export DS_NATIVE_READ_C4_PLANES=0 ;;
            planes/b) export DS_NATIVE_READ_C4_PLANES=1 ;;
            chain/b) export DS_NATIVE_READ_CHAIN="$candidate" ;;
            depth/b) export DS_NATIVE_READ_PIPELINE="$candidate" ;;
            events/b) export DS_NATIVE_READ_EVENTS="$candidate" ;;
            metrics/b) export DS_NATIVE_READ_WR_METRICS="$candidate" ;;
        esac
        printf '%s %s %s %s\n' "$(date -u +%FT%TZ)" "$axis" "$order" "$arm" >> "$out/order.txt"
        bash "$dir/run_rows.sh" "$out/$order/$arm" "$cfg" "$mode" indexed "$cycles" "$@"
    done
done
"${PYTHON:-python}" -B "$dir/diagnose_reads.py" "$axis" "$out" "${trace[@]}" > "$out/summary.jsonl"
