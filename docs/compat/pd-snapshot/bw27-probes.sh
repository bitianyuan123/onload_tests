#!/usr/bin/env bash
# Isolate long profilers and retry only probes missing the intended part of the replay.
set -eo pipefail
pd=$(cd "$(dirname "$0")" && pwd)
target=${1:?read, local, pinned or exit}
root=${2:?new directory}
group=${3:?focus, pressure or equalrows}
id=${4:?case index}
profile=${5:-bw23}
export PYTHONPATH="$pd/../../..:$pd:${PYTHONPATH:-}"
export BW27_SPE_PERIOD=${BW27_SPE_PERIOD:-65536} BW27_PERF_MAX_MIB=${BW27_PERF_MAX_MIB:-256}
: "${CASE27:?}" "${PMUS:?}" "${TOOL_CPU:?}" "${D_CPUS:?}"
umask 077
mkdir "$root"
declare -a dirs=()
instrument=none
if [[ $target == exit ]]; then instrument=seal; fi

observe() {
    local name=$1 sensors=$2 trigger=$3 period=$4
    shift 4
    local path="$root/$name"
    if ! bash "$pd/bw27-runtime.sh" sample "$path" "$group" "$id" "$profile" 0 "$instrument" \
         --kinds "$sensors" --start-step "$trigger" --seconds "$period" --decode-timeout 75 \
         --spe "${BW27_SPE:-arm_spe_0}" "$@" >"$path.private" 2>"$path.stderr.private"; then
        if [[ ! -s "$path/compact.json" ]]; then
            echo "Application or collector failed. Inspect $path.stderr.private and $path/stderr.private" >&2
            exit 2
        fi
    fi
    dirs+=("$path")
}
audit_target() {
    local -a detail=()
    if [[ $1 == final ]]; then detail=(--details "$root/threads-and-hotspots.json"); fi
    python3 -B "$pd/bw27_target.py" "${detail[@]}" --out "$root/$1.json" --case "$CASE27" --target "$target" "${dirs[@]}"
}
case $target in
    read)
        observe tasks threads,stat,syscalls,sched,ftrace 4 .28
        observe cpu cpu 6 1 --crop-tail
        observe cache cache 6 1 --crop-tail
        observe futex bpf 3 .25 --bpf-seconds 3
        observe callers syncstack 3 .25 --bpf-seconds 3 --crop-tail
        observe spe spe 6 .2 --crop-tail
        observe ummu ummu 6 .5 ;;
    local|pinned)
        observe tasks threads,stat,ftrace 3 .12
        observe cpu cpu 2 .9 --crop-tail
        observe cache cache 2 .9 --crop-tail ;;
    exit)
        observe close-cpu cpu "${BW27_ARM_STEP:-118}" "${BW27_CPU_SEC:-3}" --crop-tail
        observe close-calls waitstack "${BW27_ARM_STEP:-118}" .25 --bpf-seconds "${BW27_BPF_SEC:-4}" --crop-tail
        observe close-sched ftrace 128 .22 --offset "${BW27_CLOSE_OFFSET:-.48}" ;;
    *) echo "expected read, local, pinned or exit" >&2; exit 2;;
esac
if ! audit_target initial && [[ -s "$root/initial.json" ]]; then
    missing=$(python3 -B -c 'import json,sys;print(" ".join(json.load(open(sys.argv[1]))["missing"]))' "$root/initial.json")
    extra=0
    for kind in $missing; do
        if [[ $kind == last_step_samples ]]; then
            if [[ " $missing " == *" cpu "* ]]; then continue; fi
            kind=cpu
        fi
        case $kind in
            cpu|cache)
                export BW31_CALLGRAPH=${BW31_RETRY_CALLGRAPH:-none}
                if [[ $kind == cpu ]]; then
                    export BW31_CPU_HZ=${BW31_RETRY_CPU_HZ:-997}
                else
                    export BW31_CACHE_HZ=${BW31_RETRY_CACHE_HZ:-997}
                fi
                if [[ $target == exit ]]; then
                    observe "retry-$kind" "$kind" 108 "${BW27_CPU_RETRY_SEC:-5}" --crop-tail
                else
                    observe "retry-$kind" "$kind" 1 1.5 --crop-tail
                fi ;;
            spe) BW27_SPE_PERIOD=$((BW27_SPE_PERIOD * 4)) observe retry-spe spe 3 .12 --crop-tail ;;
            waitstack) observe retry-waitstack waitstack 105 .25 --bpf-seconds 6 --crop-tail ;;
            ftrace)
                if [[ $target == exit ]]; then
                    observe retry-ftrace ftrace 128 .15 --offset "${BW27_CLOSE_RETRY_OFFSET:-.12}"
                else
                    observe retry-ftrace ftrace 3 .12
                fi ;;
            syncstack)
                if grep -q "sync_sample_cap_reached" "$root/initial.json"; then
                    BW28_SYNC_INTERVAL=$((${BW28_SYNC_INTERVAL:-1024} * 4)) observe retry-syncstack syncstack 1 .25 --bpf-seconds 3 --crop-tail
                else
                    observe retry-syncstack syncstack 1 .25 --bpf-seconds 3 --crop-tail
                fi ;;
            bpf) observe retry-bpf bpf 1 .25 --bpf-seconds 2 ;;
            sched|threads|syscalls|stat) observe "retry-$kind" "$kind" 2 .15 ;;
            *) continue ;; # PMCG controls require a topology check first.
        esac
        extra=$((extra+1))
        if (( extra >= ${BW27_MAX_RETRY:-3} )); then break; fi
    done
fi
audit_target final
