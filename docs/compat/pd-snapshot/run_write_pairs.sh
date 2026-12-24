#!/usr/bin/env bash
# Usage: run_write_pairs.sh NEW_DIRECTORY CONFIG MAX_LIVE_MIB ROUNDS [extent_decode.py options]
set -euo pipefail
umask 077
out=${1:?new directory}
cfg=${2:?B089 config}
cap=${3:?aggregate live MiB guard}
rounds=${4:?round count}
shift 4
[[ $cap =~ ^[1-9][0-9]*$ && $rounds =~ ^[1-9][0-9]*$ ]] || exit 2
for arg in "$@"; do
    case "$arg" in
        --config*|--max-live-mib*|--output*|--index-format*) exit 2 ;;
    esac
done
dir=$(cd "$(dirname "$0")" && pwd)
mkdir -m 700 "$out"
export HISPARSE_PRIVATE_DATA_RECEIPT=0
for ((i=1; i<=rounds; ++i)); do
    order=(legacy created identity)
    if (( i % 2 == 0 )); then order=(identity created legacy); fi
    printf -v trial '%04d' "$i"
    for name in "${order[@]}"; do
        export HISPARSE_CONFIRM_CREATED=1 HISPARSE_DECODE_IDENTITY=0
        if [[ $name == legacy ]]; then export HISPARSE_CONFIRM_CREATED=0; fi
        if [[ $name == identity ]]; then export HISPARSE_DECODE_IDENTITY=1; fi
        printf '%s %s %s\n' "$(date -u +%FT%TZ)" "$trial" "$name" >> "$out/order.txt"
        python -B "$dir/extent_decode.py" "$@" --config "$cfg" --max-live-mib "$cap" \
            --index-format hsp4 --output "$out/$trial-$name.json"
    done
    python -B "$dir/compare_writes.py" "$out" "$trial" >> "$out/pairs.jsonl"
done
