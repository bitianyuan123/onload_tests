#!/usr/bin/env bash
# One workload per experiment. New processes prevent variant leakage.
set -euo pipefail
umask 077
pd=$(cd "$(dirname "$0")" && pwd)
action=${1:?plan, run, audit}
out=${2:?new experiment path}
shape=${3:?focus or boundary or pressure or mixed}
index=${4:?zero-based id}
arm=${5:?Runtime variant}
round=${6:?r1, r2, r3, hold or extra}
control=bw23
case "$arm" in
    pairs) control=write ;;
    inline[124]) control=stream ;;
esac
case "$round" in
    r1|r3) order=("$control" "$arm" "$arm" "$control"); seed=2027 ;;
    r2) order=("$arm" "$control" "$control" "$arm"); seed=2027 ;;
    extra) order=("$control" "$arm" "$arm" "$control"); seed=4109 ;;
    hold) order=("$control" "$arm" "$arm" "$control"); seed=3037 ;;
    *) exit 2 ;;
esac
case "$action" in
    audit) exec python3 -B "$pd/bw25_accept.py" pair "$out" "$shape" "$index" "$arm" "$round" ;;
    run|plan) ;;
    *) exit 2 ;;
esac
source "$pd/bw25-env.sh"
args=(--config "${CFG5:?}" --local-mib "${BW20_LOCAL_MIB:?}" --remote-mib "${BW20_REMOTE_MIB:?}"
      --host-mib "${BW20_HOST_MIB:?}" --gpu-mib "${BW20_GPU_MIB:?}" --reserve-mib "${BW20_RESERVE_MIB:-3072}"
      --export packed --sample 0 --seed "$seed")
if [[ $action == plan ]]; then
    python3 -B "$pd/bw20_runtime.py" plan "$shape" --out "$out" "${args[@]}" |
        python3 -c 'import json,sys; print(json.dumps(json.load(sys.stdin)[int(sys.argv[1])]))' "$index"
    exit
fi
mkdir -p "$out"
mkdir "$out/$round"
for i in 0 1 2 3; do
    (
        bw25_profile "$pd" "${order[$i]}"
        python3 -B "$pd/bw20_runtime.py" one "$shape" --only "$index" --out "$out/$round/$i" "${args[@]}"
    ) >"$out/$round/$i.out"
done
python3 -B "$pd/bw25_accept.py" pair "$out" "$shape" "$index" "$arm" "$round" | tee "$out/$round/decision.txt"
