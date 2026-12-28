#!/usr/bin/env bash
# Run one shape on a preconfigured dedicated pair. All outputs are local.
set -euo pipefail
umask 077
python=${BW6_PYTHON:-python3}
here=$(cd "$(dirname "$0")" && pwd)
cfg=${1:?usage: bash bw5_ds.sh CONFIG NEWDIR worker|client|both|reverse ready|small|large|streams|bw4}
out=${2:?new output directory}
case ${3:?route} in
    worker) modes=(worker) ;;
    client) modes=(client) ;;
    both) modes=(worker client) ;;
    reverse) modes=(client worker) ;;
    *) exit 2 ;;
esac
if [[ "$3" != worker && ${BW5_TRUSTED:-0} != 1 ]]; then
    echo 'Direct READ requires approved trusted-client isolation and BW5_TRUSTED=1' >&2
    exit 2
fi
: "${DS_NATIVE_READ_FAIR_SHARE:?source bw5_env.sh before setting treatment variables}"
: "${DS_NATIVE_READ_EARLY_CREDIT:?source bw5_env.sh}"
args=(--config "$cfg" --transport read --layout interleaved --pattern scatter --schedule batches
      --plan-rows 8192 --seed 2026 --verify-compact --template-mib "${TEMPLATE_MIB:-256}")
case ${4:?shape} in
    ready) args+=(--requests 4 --rows 64 --pages 128 --require-single-call --warmup 1 --windows 1) ;;
    small) args+=(--requests 4 --rows 64 --pages 128 --require-single-call --warmup 4 --windows "${WIN:-64}") ;;
    large) args+=(--requests 1 --rows 8192 --pages 2048 --require-single-call --warmup 4 --windows "${WIN:-64}") ;;
    streams|bw4)
        count=${P_COUNT:-8}
        args+=(--rows 8192 --pages 2048 --processes "$count" --windows "${WIN:-8}")
        if (( count > 1 )); then args+=(--require-concurrent); fi
        if [[ "$4" == streams ]]; then
            args+=(--requests 1 --warmup 4 --burst "${BURST:-1}" --submitters "${PY_THREADS:-1}")
        else
            args+=(--requests 4 --warmup 2 --burst 8 --submitters "${PY_THREADS:-2}")
        fi ;;
    *) exit 2 ;;
esac
case $4 in
    ready) ;;
    streams|bw4) args+=(--cycle-windows "${CYCLE_WINDOWS:-1}") ;;
    *) args+=(--cycle-windows "${CYCLE_WINDOWS:-0}") ;;
esac
if [[ ${REQUIRE_ISSUER_CONFIG:-0} == 1 ]]; then args+=(--require-issuer-config); fi
if [[ -n ${MEMORY_BUDGET_MIB:-} ]]; then args+=(--memory-budget-mib "$MEMORY_BUDGET_MIB"); fi
if [[ ${INLINE:-0} == 1 ]]; then args+=(--inline); fi
if [[ -n ${EXACT_RAILS:-} ]]; then args+=(--exact-rails "$EXACT_RAILS"); fi
if [[ -n ${BW6_POLL_CPUS:-} ]]; then
    read -r -a poll_masks <<<"$BW6_POLL_CPUS"
    for mask in "${poll_masks[@]}"; do args+=(--poll-cpus "$mask"); done
fi
if [[ -n ${REQUIRE_RAILS:-} ]]; then args+=(--require-rails "$REQUIRE_RAILS"); fi
if [[ -n ${BW5_CPUS:-} ]]; then
    read -r -a groups <<<"$BW5_CPUS"
    for mask in "${groups[@]}"; do args+=(--process-cpus "$mask"); done
fi
mkdir -m 700 "$out"
for mode in "${modes[@]}"; do
    route=(--mode "$mode")
    if [[ "$mode" == client ]]; then route+=(--trusted-client); fi
    "$python" -B "$here/indexed_bandwidth.py" "${args[@]}" "${route[@]}" --plan-only | tee "$out/$mode-plan.json"
done
if [[ ${PLAN_ONLY:-0} == 1 ]]; then exit 0; fi
pair=()
runs=()
for mode in "${modes[@]}"; do
    route=(--mode "$mode")
    if [[ "$mode" == client ]]; then route+=(--trusted-client); fi
    if ! "$python" -B "$here/indexed_bandwidth.py" "${args[@]}" "${route[@]}" --output "$out/$mode.json" \
            2>"$out/$mode.stderr.private"; then
        grep '^BW9_FAILURE ' "$out/$mode.stderr.private" >&2 || true
        echo "Failed $mode run. Inspect $mode.stderr.private and recovery files locally." >&2
        exit 1
    fi
    runs+=("$out/$mode.json")
done
if (( ${#runs[@]} == 2 )); then pair+=(--route-pair); fi
"$python" -B "$here/compare_bandwidth.py" "${pair[@]}" --replay-input --evidence "$out/windows.jsonl" "${runs[@]}" |
    tee "$out/report.jsonl"
