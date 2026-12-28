#!/usr/bin/env bash
# One endpoint and trial. Both ends choose the same case, aliases and options.
set -euo pipefail
umask 077
action=${1:?plan or run}
number=${2:?new trial number}
paths=${3:?path aliases separated by commas}
profile=${4:?check, rate, window, stock, kvaf, bulk, small, large, host, bond, write, deep or span}
shift 4
pd=$(cd "$(dirname "$0")" && pwd)
IFS=, read -r -a aliases <<< "$paths"
p=${#aliases[@]}
[[ "$p" == 1 || "$p" == 2 || "$p" == 4 ]] || { echo "use 1/2/4 contexts" >&2; exit 2; }
opts=()
case $action in
    plan) opts+=(--plan-only) ;;
    run) ;;
    *) exit 2 ;;
esac
for opt in "$@"; do
    case $opt in
        --trial*|--root*|--paths*|--priority*|--port*|--probe*|--config*|--side*|--plan-only*) exit 2 ;;
    esac
done
t=2
if ((p>2)); then t=$p; fi
cpu=(--queues "$p" --threads "$p" --depth "$((512*p))")
common=(--source-slots "$((131072/p))" --poll 64)
case $profile in
    check) settings=(--mode checked --steps 8 --threads "$t" "${common[@]}") ;;
    rate) settings=(--mode stream "${cpu[@]}" "${common[@]}") ;;
    window) settings=(--mode batch --threads "$t" --steps 1024 "${common[@]}") ;;
    stock|kvaf)
        settings=(--mode stream --threads "$t" "${common[@]}")
        if [[ $profile == kvaf ]]; then settings+=(--bytes 656 --exclusive --cqe-group 2); fi ;;
    bulk) settings=(--mode stream --layout linear --bytes 1048576 --rows "$((16*p))"
                    "${cpu[@]}" --depth "$((16*p))" --chain 16 --steps 512) ;;
    small|large)
        ((p==1)) || { echo "indexed DS ladder requires one raw context" >&2; exit 2; }
        settings=(--mode checked --layout indexed --steps 64 --chain 32 "${cpu[@]}")
        if [[ $profile == small ]]; then settings+=(--requests 4 --pages 128 --rows 256); fi ;;
    host)
        ((p==1)) || exit 2
        settings=(--mode batch --rows 744 --steps 1024 --chain 32 "${cpu[@]}" "${common[@]}") ;;
    bond) settings=(--mode stream "${cpu[@]}" "${common[@]}" --route iodie --steps 128) ;;
    write) settings=(--mode stream --op write "${cpu[@]}" "${common[@]}") ;;
    deep) settings=(--mode stream "${common[@]}" --queues 8 --threads 4 --depth 32768 --burst 8) ;;
    span)
        ((p==1)) || exit 2
        settings=(--mode stream --threads 2 --source-reg-mib 10240 --source-slots 262144
                  --source-stride 40960 --poll 64) ;;
    *) echo "unknown BW9 case" >&2; exit 2 ;;
esac
exec python3 -B "$pd/bw9_matrix.py" --root "${RAW:?}" --side "${SIDE:?}" --config "${CFG_RAW:?}" \
    --port "${PORT:?}" --priority "${PRIORITY:?}" --probe "${PROBE:?}" --trial "$number" --paths "$paths" \
    "${settings[@]}" "${opts[@]}" "$@"
