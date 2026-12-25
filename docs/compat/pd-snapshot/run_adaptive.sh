#!/usr/bin/env bash
# One arm per process. Worker mode requires the same actual launch policy on A.
set -euo pipefail
umask 077
out=${1:?}
config=${2:?}
mode=${3:?}
arm=${4:?}
cycles=${5:?}
shift 5
[[ ($mode == worker && $# == 0) || ($mode == client && $# == 1 && ${1:-} == --trusted-client) ]]
[[ $cycles =~ ^[1-9][0-9]*$ ]] && ((cycles <= 512)) || exit 2
dir=$(cd "$(dirname "$0")" && pwd)
export DS_NATIVE_READ_CHAIN=16 DS_NATIVE_READ_CONCURRENCY=1 DS_NATIVE_READ_REFILL=1
export DS_NATIVE_READ_GROUP_WAIT=1 DS_NATIVE_READ_STRIPE_BYTES=16384 DS_NATIVE_READ_DST_SGE=1
export DS_NATIVE_READ_PIPELINE=1 DS_NATIVE_READ_AUTO=0
export HISPARSE_NATIVE_READ_SHARD_BYTES=0 HISPARSE_NATIVE_READ_GROUPS=1
case "$arm" in
    legacy) export HISPARSE_NATIVE_READ_GROUPS=0 ;;
    grouped) ;;
    deep) export DS_NATIVE_READ_PIPELINE=4 ;;
    auto) export DS_NATIVE_READ_PIPELINE=4 DS_NATIVE_READ_AUTO=1 ;;
    *) exit 2 ;;
esac
mkdir -p -m 700 "$out"
printf '%s %s %s %s\n' "$(date -u +%FT%TZ)" "$mode" "$arm" "$cycles" >> "$out/order.txt"
python -B "$dir/adaptive_decode.py" run --arm "$arm" --mode "$mode" --config "$config" --cycles "$cycles" \
    --output "$out/$arm.json" "$@"
