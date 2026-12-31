#!/usr/bin/env bash
set -euo pipefail
umask 077
pd=$(cd "$(dirname "$0")" && pwd)
out=${2:?fresh output directory}
program="$pd/bw26_shape.py"
if [[ $1 == audit ]]; then exec python3 -B "$program" audit "$out"; fi
mkdir "$out"
case "$1" in
    logical)
        trace="$out/logical.npz"
        python3 -B "$program" make "$trace" "${3:?reuse50, reuse75, reuse90 or scatter}" "${4:?batch}" "${5:-2027}" >"$out/input.json"
        ;;
    captured)
        trace=${3:?local Runtime npz}
        python3 -B "$program" captured "$trace" "${4:?original Runtime JSON}" >"$out/input.json"
        ;;
    *) echo "Expected logical, captured or audit" >&2; exit 2 ;;
esac
export DS_NATIVE_READ_DENSE_PLAN=1 DS_NATIVE_READ_COMPACT_PLAN=1 DS_NATIVE_READ_FAST_ROWS=1
export DS_NATIVE_READ_ROW_MASK=1 DS_NATIVE_READ_SPAN_VIEW=1 DS_NATIVE_READ_CLIENT_RANGES=${DS_NATIVE_READ_CLIENT_RANGES:-1}
if [[ -n ${BW26_SHM_BINDING:-} ]]; then
    args=(--ds "${BW26_SHM_DS:?}" --binding "$BW26_SHM_BINDING")
    unset BW24_CPUS
else
    : "${CFG5:?}" "${BW24_CPUS:?}"
    args=(--config "$CFG5")
fi
source "$pd/bw25-env.sh"
case ${BW27_WORKERS:-4} in 2|4|8) ;; *) echo "expected 2, 4 or 8 readers" >&2; exit 2;; esac
export BW20_ARM=t1 BW23_WIDTH=${BW27_WORKERS:-4} BW23_CHUNK=4096 BW20_STRIPE=32 BW23_STAGES=4 BW25_PIPE_DEPTH=4 BW25_RETIRE=3
export BW25_READ=${BW26_SHAPE_READ:-compact+wide+scope+shared+native+balance+defer+tail}
unset BW23_WINDOW_DIR BW23_DIAG_SECONDS BW24_DIAG_IO_ONLY BW23_RECORD_PAIRS BW23_DISABLE
unset DS_NATIVE_READ_TRACE DS_NATIVE_READ_PROFILE DS_NATIVE_READ_QUEUE_STATS DS_NATIVE_READ_LANE_STATS
unset DS_NATIVE_READ_SCOPE DS_NATIVE_READ_PLAN_TRACE DS_URMA_POLL_STATS
order=${BW26_SHAPE_ORDER:-ABBA}
[[ $order == ABBA || $order == BAAB ]]
for i in 0 1 2 3; do
    (
        if [[ ${order:i:1} == A ]]; then
            bw25_profile "$pd" bw23
            export BW26_SHAPE_PROFILE=bw23
        else
            bw25_profile "$pd" read
            export HISPARSE_INDEX_NATIVE_MIN_WINDOWS=${BW26_SHAPE_MIN:-4}
            export BW26_SHAPE_PROFILE="$BW25_READ"
        fi
        python3 -B "$program" run "$trace" --manifest "$out/input.json" --out "$out/$i.json" "${args[@]}"
    )
done
python3 -B "$program" audit "$out" | tee "$out/summary.json"
