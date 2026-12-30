#!/usr/bin/env bash
# One paired experiment. Plan, run, review, and finally audit all independent rounds.
set -euo pipefail
umask 077
pd=$(cd "$(dirname "$0")" && pwd)
source "$pd/bw23-env.sh"
source "$pd/bw24-env.sh"
action=${1:?plan, run, audit or score}
out=${2:?experiment directory}
a=${3:?reference profile}
b=${4:?candidate profile}
context=${BW23_CONTEXT:-131072}
windows=${BW23_WINDOWS:-128}
read -ra batches <<<"${BW23_BATCHES:-64 256}"
if [[ $action == score ]]; then
    python3 -B "$pd/bw24_accept.py" sdk --profiles "$a" "$b" --context "$context" --windows "$windows" --batch "${batches[@]}" \
        --round "$out/r1"/{a1,b1,b2,a2} --round "$out/r2"/{a1,b1,b2,a2} \
        --round "$out/r3"/{a1,b1,b2,a2} --holdout "$out/hold"/{a1,b1,b2,a2} --out "$out/decision.json"
    exit
fi
case "$action" in plan|run|audit) ;; *) exit 2;; esac
: "${CFG5:?}" "${BW20_MEMORY_MIB:?}"
round=${5:?r1, r2, r3 or hold}
seed=${BW23_SEED:-2027}
case "$round" in r1|r3) ;; r2) a0=$a; a=$b; b=$a0 ;; hold) seed=${BW24_HOLDOUT:-3037} ;; *) exit 2;; esac
dir=$out/$round
mkdir -p "$dir"
for leg in a1 b1 b2 a2; do
    profile=$a
    if [[ $leg == b* ]]; then profile=$b; fi
    (
        bw24_profile "$pd" "$profile"
        export BW24_LABEL=$profile
        path=$dir/$leg
        python3 -B "$pd/bw20_linear.py" "$action" --config "$CFG5" --out "$path" \
            --memory-mib "$BW20_MEMORY_MIB" --context "$context" --chunk "$BW20_CHUNK" \
            --windows "$windows" --seed "$seed" --batch "${batches[@]}"
    ) >"$dir/$leg.$action.out"
done
if [[ $action != plan ]]; then
    python3 -B "$pd/bw23_review.py" --score --out "$dir/review-$action" "$dir"/{a1,b1,b2,a2}
    test -s "$dir/review-$action/phases.jsonl"
fi
