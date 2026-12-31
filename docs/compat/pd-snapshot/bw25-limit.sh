#!/usr/bin/env bash
# Enter only a new, deliberately named child group before allocating memory.
set -euo pipefail
action=${1:?create or exec}
group=${2:?absolute cgroup path}
mib=${3:?limit in MiB}
[[ "$group" == /sys/fs/cgroup/* && "${group##*/}" =~ ^bw2[56]-[a-zA-Z0-9_.-]+$ && $(realpath -m "$group") == "$group" ]]
[[ $mib =~ ^[1-9][0-9]{0,5}$ ]]
bytes=$((mib*1048576))
shift 3
case "$action" in
    create)
        mkdir "$group"
        if [[ -e "$group/memory.limit_in_bytes" ]]; then
            printf '%d\n' "$bytes" >"$group/memory.limit_in_bytes"
            if [[ -e "$group/memory.memsw.limit_in_bytes" ]]; then
                printf '%d\n' "$bytes" >"$group/memory.memsw.limit_in_bytes"
            else
                [[ $(wc -l </proc/swaps) == 1 ]] || { echo 'v1 needs memsw accounting or swap disabled' >&2; exit 1; }
            fi
            echo 0 >"$group/memory.swappiness"
        else
            [[ -e "$group/memory.max" && -e "$group/memory.swap.max" ]]
            printf '%d\n' "$bytes" >"$group/memory.max"
            echo 0 >"$group/memory.swap.max"
        fi
        ;;
    exec)
        [[ $# -gt 0 ]]
        if [[ -e "$group/memory.limit_in_bytes" ]]; then
            [[ $(<"$group/memory.limit_in_bytes") == "$bytes" && $(<"$group/memory.swappiness") == 0 ]]
            if [[ -e "$group/memory.memsw.limit_in_bytes" ]]; then
                [[ $(<"$group/memory.memsw.limit_in_bytes") == "$bytes" ]]
            else
                [[ $(wc -l </proc/swaps) == 1 ]]
            fi
        else
            [[ $(<"$group/memory.max") == "$bytes" && $(<"$group/memory.swap.max") == 0 ]]
        fi
        echo "$BASHPID" >"$group/cgroup.procs"
        exec "$@"
        ;;
    *) exit 2 ;;
esac
