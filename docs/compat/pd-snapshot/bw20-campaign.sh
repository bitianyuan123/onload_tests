#!/usr/bin/env bash
# Run on D after sourcing the site-specific Client configuration.
set -euo pipefail
umask 077
pd=$(cd "$(dirname "$0")" && pwd)
action=${1:?plan, run or audit}
phase=${2:?probe, sdk, smoke, runtime, compare, tune, final, pool, long256 or all}
out=${3:?dedicated campaign directory}
case "$action" in plan|run|audit) ;; *) exit 2;; esac
case "$phase" in probe|sdk|smoke|runtime|compare|tune|final|pool|long256|focus|pressure|boundary|batch|knee|mixed|mixed128|all) ;; *) exit 2;; esac
: "${CFG5:?}" "${BW20_MEMORY_MIB:?}"
mkdir -p "$out"
winner=${BW20_ARM:-full}
set_arm() {
    local assignments
    assignments=$(python3 -B - "$pd" "$1" <<'PY'
import sys
sys.path.insert(0, sys.argv[1])
from bw20_sdk import ARMS
for k,v in ARMS[sys.argv[2]].items():
    print(f"export DS_NATIVE_READ_{k}={v}")
PY
)
    eval "$assignments"
}
sdk20() {
    local group=$1
    python3 -B "$pd/bw20_sdk.py" "$action" "$group" --out "$out/sdk-$group" \
        --memory-mib "$BW20_MEMORY_MIB" --arm "$winner" --windows "${2:-128}" >"$out/sdk-$group.$action.out"
}
linear20() {
    local arm=$1 label=$2
    shift 2
    set_arm "$arm"
    python3 -B "$pd/bw20_linear.py" "$action" --config "$CFG5" --out "$out/linear-$label" \
        --memory-mib "$BW20_MEMORY_MIB" --chunk 8192 --windows 128 "$@" >"$out/linear-$label.$action.out"
}
rt20() {
    local group=$1 label=$2
    shift 2
    python3 -B "$pd/bw20_runtime.py" "$action" "$group" --out "$out/rt-$label" --config "$CFG5" \
        --local-mib "${BW20_LOCAL_MIB:?}" --remote-mib "${BW20_REMOTE_MIB:?}" \
        --gpu-mib "${BW20_GPU_MIB:?}" --host-mib "${BW20_HOST_MIB:?}" \
        --reserve-mib "${BW20_RESERVE_MIB:-3072}" --high 256 --width 656 --sample 0 \
        --export "${BW20_EXPORT:-packed}" "$@" >"$out/rt-$label.$action.out"
}
if [[ $phase == probe || $phase == all ]]; then
    sdk20 check
    sdk20 scan
fi
if [[ $phase == sdk || $phase == all ]]; then
    for group in scale fixed deep; do sdk20 "$group"; done
    linear20 base a1
    linear20 "$winner" b1
    linear20 "$winner" b2
    linear20 base a2
    linear20 base holdout-a1 --seed 3037
    linear20 "$winner" holdout-b1 --seed 3037
    linear20 "$winner" holdout-b2 --seed 3037
    linear20 base holdout-a2 --seed 3037
    if [[ $action != plan ]]; then
        python3 -B "$pd/bw20_review.py" linear "$out" "$winner" --require-holdout >"$out/linear-matched.$action.out"
    fi
    sdk20 holdout 512
fi
if [[ $phase != probe && $phase != sdk ]]; then
    set_arm "$winner"
    export HISPARSE_NATIVE_INDEX=1 HISPARSE_NATIVE_ROWS=1 HISPARSE_NATIVE_ROWS_MIN=1
    export HISPARSE_INDEXED_PAIRS=1 HISPARSE_SCOPED_READS=1 HISPARSE_MERGE_TAILS=1
    export HISPARSE_INDEX_CHUNK=${BW20_CHUNK:-8192} HISPARSE_INDEX_STAGES=${BW20_STAGES:-2}
    export HISPARSE_INDEX_STRIPE=${BW20_STRIPE:-32} HISPARSE_TAIL_BATCH=${BW20_TAIL_BATCH:-1}
    export HISPARSE_PRIVATE_TAIL_BYTES=134217728 HISPARSE_MAX_PINNED_BYTES=536870912
    export HISPARSE_ASYNC_SEAL_DEPTH=${BW20_SEAL:-32} HISPARSE_ASYNC_SEAL_WORKERS=${BW23_SEAL_WORKERS:-2}
    export HISPARSE_DS_MAP_BYTES=268435456 HISPARSE_DS_MAP_REQUIRED=0
    export HISPARSE_PACK_REUSE_BYTES=33554432 HISPARSE_REUSE_EVENTS=1
    export HISPARSE_CPU_PLANS=${HISPARSE_CPU_PLANS:-1} HISPARSE_PACK_SLOTS=${HISPARSE_PACK_SLOTS:-1}
    export HISPARSE_DS_MAP_STRIDE_BYTES=${HISPARSE_DS_MAP_STRIDE_BYTES:-65536}
    case "$phase" in
        tune) rt20 tune tune; exit 0 ;;
        focus|pressure|boundary|batch|knee|mixed|mixed128)
            export HISPARSE_VERIFY_MAPPED=1
            rt20 "$phase" "$phase" --seed "${BW23_SEED:-2027}"; exit 0 ;;
        pool|long256) export HISPARSE_VERIFY_MAPPED=1; rt20 "$phase" "$phase"; exit 0 ;;
        final)
            export HISPARSE_VERIFY_MAPPED=1
            for group in smoke batch long fixedhot working context locality cache mixed mixed128 observer; do
                rt20 "$group" "$group"
            done
            for group in batch long mixed mixed128; do rt20 "$group" "$group-reverse" --reverse; done
            rt20 holdout holdout --seed 3037 --reverse
            if [[ $action != plan ]]; then
                python3 -B "$pd/bw20_review.py" runtime "$out" "$winner" --local-mib "$BW20_LOCAL_MIB" \
                    --export "${BW20_EXPORT:-packed}" >"$out/runtime-matched.$action.out"
                python3 -B "$pd/bw22_final.py" "$out" --local-mib "$BW20_LOCAL_MIB" --export "${BW20_EXPORT:-packed}"
            fi
            exit 0 ;;
    esac
    if [[ $phase == compare ]]; then
        case "${BW21_GROUP:?}" in smoke|batch|mixed|mixed128|pool) ;; *) exit 2;; esac
        export HISPARSE_VERIFY_MAPPED=1
        for leg in a1 b1 b2 a2; do
            assignments=$(python3 -B "$pd/bw21_compare.py" env "${BW21_AXIS:?}" "$leg")
            eval "$assignments"
            rt20 "$BW21_GROUP" "$leg"
        done
        if [[ $action != plan ]]; then
            python3 -B "$pd/bw21_compare.py" audit "$BW21_AXIS" "$BW21_GROUP" "$out" "$BW20_LOCAL_MIB" "${BW20_EXPORT:-packed}"
        fi
        exit 0
    fi
    rt20 smoke smoke
    if [[ $phase != smoke ]]; then
        for group in batch context locality cache tune mixed mixed128; do rt20 "$group" "$group"; done
        for group in batch mixed mixed128; do rt20 "$group" "$group-reverse" --reverse; done
        rt20 holdout holdout --seed 3037 --reverse
        if [[ $action != plan ]]; then
            python3 -B "$pd/bw20_review.py" runtime "$out" "$winner" --local-mib "$BW20_LOCAL_MIB" \
                --export "${BW20_EXPORT:-packed}" >"$out/runtime-matched.$action.out"
        fi
    fi
fi
printf 'BW20 %s %s complete\n' "$phase" "$action"
