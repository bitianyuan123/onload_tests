#!/usr/bin/env bash
# One arm per fresh process. The proxy's policy must be set before the A Worker starts.
set -euo pipefail
umask 077
out=${1:?}
config=${2:?}
mode=${3:?}
arm=${4:?}
cycles=${5:?}
shift 5
[[ ($mode == worker && $# == 0) || ($mode == client && $# == 1 && ${1:-} == --trusted-client) ]] || exit 2
[[ $arm == grouped || $arm == native_rows || $arm == indexed ]] || exit 2
[[ $cycles =~ ^[1-9][0-9]*$ ]] && ((cycles <= 512)) || exit 2
dir=$(cd "$(dirname "$0")" && pwd)
export DS_NATIVE_READ_CHAIN=${DS_NATIVE_READ_CHAIN:-16} DS_NATIVE_READ_CONCURRENCY=1 DS_NATIVE_READ_REFILL=1 DS_NATIVE_READ_AUTO=0
export DS_NATIVE_READ_GROUP_WAIT=1 DS_NATIVE_READ_STRIPE_BYTES=16384 DS_NATIVE_READ_DST_SGE=${DS_NATIVE_READ_DST_SGE:-1} DS_NATIVE_READ_PIPELINE=${DS_NATIVE_READ_PIPELINE:-4}
export DS_NATIVE_READ_EVENTS=${DS_NATIVE_READ_EVENTS:-0} DS_NATIVE_READ_WR_METRICS=${DS_NATIVE_READ_WR_METRICS:-1}
[[ $DS_NATIVE_READ_EVENTS =~ ^[0-3]$ && $DS_NATIVE_READ_WR_METRICS =~ ^[01]$ ]] || exit 2
export HISPARSE_NATIVE_READ_SHARD_BYTES=0 HISPARSE_NATIVE_READ_GROUPS=1 DS_NATIVE_READ_PROFILE=${DS_NATIVE_READ_PROFILE:-1}
export HISPARSE_ROWS_TABLE=${HISPARSE_ROWS_TABLE:-local} HISPARSE_ROWS_LAYOUT=${HISPARSE_ROWS_LAYOUT:-c4}
export HISPARSE_ROWS_PATTERN=${HISPARSE_ROWS_PATTERN:-scatter}
case "$HISPARSE_ROWS_PATTERN" in scatter|contiguous|hot|mixed) ;; *) exit 2 ;; esac
[[ $HISPARSE_ROWS_LAYOUT == c4 || $HISPARSE_ROWS_LAYOUT == interleaved ]] || exit 2
[[ $DS_NATIVE_READ_CHAIN =~ ^([1-9]|[12][0-9]|3[0-2])$ && $DS_NATIVE_READ_PIPELINE =~ ^[1-4]$ ]] || exit 2
[[ $HISPARSE_ROWS_TABLE == local || $HISPARSE_ROWS_TABLE == compact ]] || exit 2
[[ $arm != indexed || $HISPARSE_ROWS_TABLE == local ]] || exit 2
mkdir -p -m 700 "$out"
printf '%s %s %s %s %s %s %s %s %s %s %s %s\n' "$(date -u +%FT%TZ)" "$mode" "$arm" "$cycles" "$DS_NATIVE_READ_PROFILE" "$HISPARSE_ROWS_TABLE" \
    "$HISPARSE_ROWS_LAYOUT" "$DS_NATIVE_READ_CHAIN" "$DS_NATIVE_READ_PIPELINE" "$DS_NATIVE_READ_EVENTS" "$DS_NATIVE_READ_WR_METRICS" "$HISPARSE_ROWS_PATTERN" >> "$out/order.txt"
"${PYTHON:-python}" -B "$dir/row_decode.py" run --arm "$arm" --mode "$mode" --config "$config" --cycles "$cycles" \
    --output "$out/$arm.json" "$@"
