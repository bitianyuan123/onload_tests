#!/usr/bin/env bash
# ABBA measured within one site. Re-read every ledger before computing ratios.
set -euo pipefail
umask 077
pd=$(cd "$(dirname "$0")" && pwd)
source "$pd/bw23-env.sh"
action=${1:?plan, run, audit}
group=${2:?sdk, focus, boundary, pressure, knee, batch, mixed or mixed128}
a=${3:?A profile}
b=${4:?B profile}
out=${5:?fresh trial directory}
case "$action" in plan|run|audit) ;; *) exit 2;; esac
case "$group" in sdk|focus|boundary|pressure|knee|batch|mixed|mixed128) ;; *) exit 2;; esac
: "${CFG5:?}" "${BW20_MEMORY_MIB:?}"
mkdir -p "$out"
paths=()
for leg in a1 b1 b2 a2; do
    profile=$a
    [[ $leg != b* ]] || profile=$b
    path=$out/$leg
    if [[ $group != sdk ]]; then path=$path/rt-$group; fi
    paths+=("$path")
    (
        bw23_profile "$pd" "$profile"
        if [[ $group == sdk ]]; then
            read -ra batches <<<"${BW23_BATCHES:-16 64 128 256}"
            python3 -B "$pd/bw20_linear.py" "$action" --config "$CFG5" --out "$path" \
                --memory-mib "$BW20_MEMORY_MIB" --context "${BW23_CONTEXT:-16384}" --chunk "$BW20_CHUNK" \
                --windows "${BW23_WINDOWS:-128}" --seed "${BW23_SEED:-2027}" --batch "${batches[@]}"
        else
            bash "$pd/bw20-campaign.sh" "$action" "$group" "$out/$leg"
        fi
    ) >"$out/$leg.$action.out"
done
if [[ $action != plan ]]; then
    args=(--score)
    if [[ ${BW23_UNSCORED:-0} == 1 ]]; then args=(); fi
    python3 -B "$pd/bw23_review.py" --out "$out/review-$action" "${args[@]}" "${paths[@]}"
fi
