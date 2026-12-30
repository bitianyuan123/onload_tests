#!/usr/bin/env bash
# One observer at a time. Run in a fresh, trusted D shell with a validated SDK geometry.
set -euo pipefail
umask 077
ulimit -c 0
pd=$(cd "$(dirname "$0")" && pwd)
source "$pd/bw23-env.sh"
source "$pd/bw24-env.sh"
out=${1:?new observation directory}
profile=${2:?profile}
case_id=${3:?case}
trial=${4:?first trial}
io=${5:?0 for full diagnostic, 1 for prebuilt inputs}
[[ $io == 0 || $io == 1 ]] && [[ $case_id =~ ^[1-9][0-9]*$ && $trial =~ ^[1-9][0-9]*$ ]] || exit 2
bw24_profile "$pd" "$profile"
export BW24_LABEL=$profile BW24_DIAG_IO_ONLY=$io
export BW23_PAUSE_SECONDS=3 BW23_DIAG_SECONDS=${BW24_SECONDS:-15}
mkdir -m 700 "$out"
printf "%s %s\n" "${BW24_LINE_BYTES:-$(getconf LEVEL1_DCACHE_LINESIZE)}" "$(getconf PAGESIZE)" >"$out/geometry.txt"
app=(--config "${CFG5:?}" --batch "${BW24_BATCH:-256}" --context "${BW23_CONTEXT:-131072}"
    --chunk "$BW20_CHUNK" --windows 128 --seed 2027 --memory-mib "${BW20_MEMORY_MIB:?}")
python3 -B "$pd/bw23_system.py" doctor >"$out/doctor.private"
python3 -B "$pd/bw20_linear.py" plan "${app[@]}" --out "$out/plan" >"$out/plan.private"
for kind in threads stat syscalls cpu cache sched ftrace bpf spe ummu; do
    base=$out/$trial
    mkdir -m 700 "$base"
    export BW23_WINDOW_DIR=$base/window
    mkdir -m 700 "$BW23_WINDOW_DIR"
    seconds=2
    if [[ $kind == ftrace ]]; then seconds=${BW24_TRACE_SECONDS:-0.25}; fi
    if [[ $kind == bpf ]]; then seconds=6; fi
    python3 -B "$pd/bw23_system.py" capture --kind "$kind" --case "$case_id" --role D \
        --trial "$trial" --seconds "$seconds" --out "$base/obs" --spe "${BW24_SPE:-arm_spe_0}" \
        --pmus "${BW24_PMUS:-0,1}" --wait "${BW24_WAIT:-600}" >"$base/obs.private" 2>&1 &
    observer=$!
    rc=0
    python3 -B "$pd/bw20_linear.py" run "${app[@]}" --out "$base/linear" >"$base/app.private" 2>&1 || rc=$?
    printf '%d\n' "$rc" >"$base/app.exit"
    if ((rc)); then
        kill -TERM "$observer" 2>/dev/null || true
        wait "$observer" || true
        echo "Application failed at $base. Inspect its journal before retry." >&2
        exit "$rc"
    fi
    wait "$observer" || echo "Missing $kind trial $trial" >&2
    trial=$((trial+1))
done
python3 -B "$pd/bw23_system.py" audit --role D --case "$case_id" --require-window --require-exit \
    "$out"/*/obs/summary.json >"$out/system.json"
read -r line page <"$out/geometry.txt"
python3 -B "$pd/bw24_topdown.py" --system "$out"/*/obs/summary.json --line-bytes "$line" \
    --page-bytes "$page" --out "$out/topdown.private"
