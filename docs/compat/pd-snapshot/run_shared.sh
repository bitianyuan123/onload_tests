#!/usr/bin/env bash
# OUT CONFIG MODE ROUNDS REQUESTS ROWS LIMIT STEPS [--trusted-client]
set -euo pipefail
umask 077
out=${1:?}
cfg=${2:?}
mode=${3:?}
rounds=${4:?}
requests=${5:?}
rows=${6:?}
limit=${7:?}
steps=${8:?}
shift 8
[[ $rounds =~ ^[1-9][0-9]*$ && $requests =~ ^([2-9]|1[0-6])$ && $rows =~ ^[1-9][0-9]*$ ]]
[[ $limit =~ ^(2|4|8)$ && $steps =~ ^[1-9][0-9]*$ ]]
[[ ($mode == worker && $# == 0) || ($mode == client && $# == 1 && ${1:-} == --trusted-client) ]]
((rows <= 128 && steps <= 2048))
minimum=${SHARD_BYTES:-$((requests * rows * 584 / limit))}
((minimum > 0 && minimum * 2 <= requests * rows * 584))
dir=$(cd "$(dirname "$0")" && pwd)
mkdir -m 700 "$out"
for ((i=1; i<=rounds; ++i)); do
    order=(serial locked threads batch sharded)
    if (( i % 2 == 0 )); then order=(sharded batch threads locked serial); fi
    printf -v trial '%04d' "$i"
    for arm in "${order[@]}"; do
        schedule=$arm
        export DS_NATIVE_READ_CONCURRENCY=$limit HISPARSE_NATIVE_READ_SHARD_BYTES=0
        case $arm in
            serial) export DS_NATIVE_READ_CONCURRENCY=1 ;;
            locked) export DS_NATIVE_READ_CONCURRENCY=1; schedule=threads ;;
            sharded) export HISPARSE_NATIVE_READ_SHARD_BYTES=$minimum ;;
        esac
        printf '%s %s %s\n' "$(date -u +%FT%TZ)" "$trial" "$arm" >> "$out/order.txt"
        python -B "$dir/shared_decode.py" --mode "$mode" "$@" --config "$cfg" --requests "$requests" \
            --rows "$rows" --steps "$steps" --schedule "$schedule" --output "$out/$trial-$arm.json"
    done
    python -B "$dir/compare_shared.py" "$out" "$trial" >>"$out/pairs.jsonl"
done
