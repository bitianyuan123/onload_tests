#!/usr/bin/env bash
set -euo pipefail
umask 077
pd=$(cd "$(dirname "$0")" && pwd)
source "$pd/bw23-env.sh"
source "$pd/bw24-env.sh"
dir=${1:?new flight directory}
export BW20_ARM=${BW28_ARM:-index} BW23_CHUNK=${BW28_CHUNK:-4096} BW23_WIDTH=${BW28_WIDTH:-4} BW23_DIAG_SECONDS=0
unset BW23_WINDOW_DIR BW24_DIAG_IO_ONLY
profiles=(compact+wide+scope compact+wide+scope+ring)
if (( $# > 1 )); then shift; profiles=("$@"); fi
for ring in "${!profiles[@]}"; do
    (
        trial="$dir/$ring"
        mkdir -p "$dir"
        mkdir "$trial"
        profile=${profiles[$ring]}
        printf '%s\n' "$profile" >"$trial/profile.txt"
        bw24_profile "$pd" "$profile"
        export BW24_LABEL=$profile DS_NATIVE_READ_TRACE=1 DS_NATIVE_READ_QUEUE_STATS=1
        export DS_NATIVE_READ_FLIGHT_EDGES=${BW31_FLIGHT_EDGES:-0}
        export DS_NATIVE_READ_PROFILE=1 DS_NATIVE_READ_SCOPE=1 DS_NATIVE_READ_LANE_STATS=1
        python3 -B "$pd/bw20_linear.py" run --config "${CFG5:?}" --out "$trial" \
            --memory-mib "${BW20_MEMORY_MIB:?}" --batch "${BW28_BATCH:-256}" --context "${BW28_CONTEXT:-131072}" --chunk "$BW23_CHUNK" \
            --windows 128 --seed 2027 >"$trial/output.private" 2>"$trial/stderr.private"
        if grep -q '\[URMA_NATIVE_READ_FLIGHT\]' "$trial/stderr.private"; then
            cp "$trial/stderr.private" "$trial/issuer.log"
        else
            echo "Use the complete per-PID issuer INFO log at $trial/issuer.log"
        fi
    )
done
