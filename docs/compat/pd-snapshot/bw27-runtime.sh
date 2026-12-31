#!/usr/bin/env bash
# Source the D-side configuration first. Each invocation owns exactly one new output directory.
set -eo pipefail
pd=$(cd "$(dirname "$0")" && pwd)
action=${1:?plan, controls, one or sample}
root=${2:?new trial directory}
group=${3:?focus, pressure or equalrows}
id=${4:?case index}
profile=${5:-bw23}
diag=${6:-0}
instrument=${7:-none}
shift "$(( $# > 7 ? 7 : $# ))"
export PYTHONPATH="$pd/../../..:$pd:${PYTHONPATH:-}"
seed=${BW27_SEED:-3037}
case "$group" in focus|pressure|equalrows) ;; *) echo "expected focus, pressure or equalrows" >&2; exit 2;; esac
case "$diag" in 0|1|2|3) ;; *) exit 2;; esac
if [[ $action == plan ]]; then
    python3 -B "$pd/bw20_runtime.py" plan "$group" --out "$root" --seed "$seed"
    exit
fi
export BW20_ARM=${BW20_ARM:-t1}
source "$pd/bw25-env.sh"
bw25_profile "$pd" "$profile"
if [[ -n ${BW27_SEAL_CPUS:-} ]]; then export HISPARSE_SEAL_CPUS="$BW27_SEAL_CPUS"; fi
export HISPARSE_BW23_DIAGNOSTIC=$diag HISPARSE_INDEX_TIMING=0 HISPARSE_SEAL_TIMING=0
export HISPARSE_WRITE_PROFILE=0 HISPARSE_READ_PROFILE=0 HISPARSE_READ_TIMELINE=0 HISPARSE_BW23_PROFILE=0
export HISPARSE_INDEX_DEFER_LAST=${BW27_DEFER:-0}
unset BW23_WINDOW_DIR BW27_START_STEP BW23_RECORD_PAIRS
case "$instrument" in
    none) ;;
    stages) export HISPARSE_BW23_PROFILE=1 ;;
    read) export HISPARSE_BW23_PROFILE=1 HISPARSE_READ_PROFILE=1 ;;
    windows) export HISPARSE_BW23_PROFILE=1 HISPARSE_READ_PROFILE=1 HISPARSE_READ_TIMELINE=1 ;;
    writes) export HISPARSE_BW23_PROFILE=1 HISPARSE_SEAL_TIMING=1 HISPARSE_WRITE_PROFILE=1 DS_NATIVE_SEAL_PROFILE=1 ;;
    seal) export HISPARSE_BW23_PROFILE=1 HISPARSE_SEAL_TIMING=1 ;;
    install|row|sdk) export HISPARSE_BW23_PROFILE=1 HISPARSE_INDEX_TIMING=$instrument ;;
    *) echo "invalid diagnostic" >&2; exit 2;;
esac
app=(taskset -c "${D_CPUS:?}" python3 -B "$pd/bw20_runtime.py" one "$group" --only "$id" --config "${CFG5:?}"
     --local-mib "${BW20_LOCAL_MIB:?}" --remote-mib "${BW20_REMOTE_MIB:?}" --host-mib "${BW20_HOST_MIB:?}"
     --gpu-mib "${BW20_GPU_MIB:?}" --reserve-mib "${BW20_RESERVE_MIB:?}" --seed "$seed" --export packed --sample 0)
run_point() {
    HISPARSE_BW23_DIAGNOSTIC="$1" "${app[@]}" --out "$root/run-$1"
}
umask 077
case "$action" in
    controls)
        [[ $instrument == none ]] || exit 2
        mkdir "$root"
        for mode in 0 2 3 1; do run_point "$mode"; done
        python3 -B "$pd/bw27_evidence.py" --require-modes --out "$root/summary.json" "$root"/run-*/*.json ;;
    one)
        mkdir "$root"
        run_point "$diag"
        python3 -B "$pd/bw27_evidence.py" --out "$root/summary.json" "$root"/run-*/*.json ;;
    sample)
        taskset -c "${TOOL_CPU:?}" python3 -B "$pd/bw26_topdown.py" run --scope runtime --out "$root" \
            --case "${CASE27:?}" --pmus "${PMUS:?}" "$@" -- "${app[@]}" --out @OUT@ ;;
    *) echo "expected plan, one, controls or sample" >&2; exit 2 ;;
esac
