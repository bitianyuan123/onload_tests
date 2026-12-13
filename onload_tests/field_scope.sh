#!/usr/bin/env bash
# Launch a capture with the site's disposable A worker under one bounded cgroup v2.
set -euo pipefail

capture_in_scope() (
    local group=$1
    shift
    umask 077
    [[ $(<"$group/memory.max") == "$HS_MEMORY_MAX_BYTES" && $(<"$group/memory.swap.max") == 0 ]]
    work=$(mktemp -d)
    pids="$work/worker.pids"
    consumer="$work/consumer.id"
    finish() {
        local rc=$?
        trap - EXIT
        if "$HS_A_WORKER_FINISH" "$pids" "$rc"; then
            rm -f -- "$pids" "$consumer"
            rmdir -- "$work"
        else
            echo "Site worker shutdown needs reconciliation. Private PID file: $pids" >&2
            exit 1
        fi
        exit "$rc"
    }
    trap finish EXIT
    "$HS_A_WORKER_START" "$pids" "$consumer"
    [[ -s $pids ]]
    args=(--cgroup "$group")
    while IFS= read -r pid || [[ -n $pid ]]; do
        [[ $pid =~ ^[1-9][0-9]*$ ]]
        args+=(--a-worker-pid "$pid")
    done < "$pids"
    if [[ -e $consumer ]]; then
        mapfile -t ids < "$consumer"
        [[ ${#ids[@]} == 1 && -n ${ids[0]} && ${ids[0]} != -* && ${ids[0]} != *[[:space:]]* ]]
        args+=(--consumer-id "${ids[0]}")
    fi
    "$@" "${args[@]}"
)

main() {
    if [[ ${1:-} != --inside ]]; then
        : "${HS_MEMORY_MAX_BYTES:?set the measured A limit in bytes}"
        : "${HS_A_WORKER_START:?set an absolute site start-hook path}" "${HS_A_WORKER_FINISH:?set an absolute site finish-hook path}"
        [[ $HS_MEMORY_MAX_BYTES =~ ^[1-9][0-9]*$ && $HS_A_WORKER_START == /* && $HS_A_WORKER_FINISH == /* ]]
        [[ -x $HS_A_WORKER_START && -x $HS_A_WORKER_FINISH && $# -gt 0 ]]
        exec systemd-run --scope --quiet -p "MemoryMax=$HS_MEMORY_MAX_BYTES" -p MemorySwapMax=0 \
            "$(realpath "$0")" --inside "$@"
    fi
    shift
    local member
    member=$(awk -F: '$1=="0"{print $3}' /proc/self/cgroup)
    [[ $member == /* && $member != / && $# -gt 0 ]]
    capture_in_scope "/sys/fs/cgroup$member" "$@"
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
    main "$@"
fi
