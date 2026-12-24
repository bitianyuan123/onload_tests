#!/usr/bin/env bash
# Usage: run_extent_pairs.sh OUT_DIR CONFIG MAX_LIVE_MIB ROUNDS [extent_decode.py options]
set -euo pipefail
umask 077
out=${1:?new output directory}
config=${2:?base config}
cap=${3:?aggregate live KV limit in MiB}
rounds=${4:?number of paired rounds}
shift 4
[[ $cap =~ ^[1-9][0-9]*$ && $rounds =~ ^[1-9][0-9]*$ ]] || exit 2
for arg in "$@"; do
    case "$arg" in
        --config*|--max-live-mib*|--output*|--index-format*)
            printf 'Reserved option: %s\n' "$arg" >&2
            exit 2
            ;;
    esac
done
dir=$(cd "$(dirname "$0")" && pwd)
mkdir -m 700 "$out"
for ((i=1; i<=rounds; ++i)); do
    formats=(hsp3 hsp4)
    if (( i % 2 == 0 )); then formats=(hsp4 hsp3); fi
    printf -v trial '%04d' "$i"
    for fmt in "${formats[@]}"; do
        printf '%s %s %s\n' "$(date -u +%FT%TZ)" "$trial" "$fmt" >> "$out/order.txt"
        python -B "$dir/extent_decode.py" "$@" --config "$config" --max-live-mib "$cap" \
            --index-format "$fmt" --output "$out/$trial-$fmt.json"
    done
    python -B "$dir/compare_extents.py" --require-pairs "$out/$trial-hsp3.json" \
        "$out/$trial-hsp4.json" >> "$out/pairs.jsonl"
done
