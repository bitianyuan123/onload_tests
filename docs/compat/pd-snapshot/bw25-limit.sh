#!/usr/bin/env bash
# cgroup v2 only. Limit a fresh group before starting the processes that allocate the pages.
set -euo pipefail
action=${1:?create or exec}
group=${2:?absolute cgroup path}
mib=${3:?limit in MiB}
[[ "$group" == /sys/fs/cgroup/* && "${group##*/}" == bw25-* && $(realpath -m "$group") == "$group" ]]
[[ $mib =~ ^[1-9][0-9]{0,5}$ ]]
shift 3
case "$action" in
    create)
        mkdir "$group"
        printf '%d\n' "$((mib*1048576))" >"$group/memory.max"
        echo 0 >"$group/memory.swap.max"
        ;;
    exec)
        [[ $# -gt 0 && $(<"$group/memory.max") == "$((mib*1048576))" && $(<"$group/memory.swap.max") == 0 ]]
        echo "$BASHPID" >"$group/cgroup.procs"
        exec "$@"
        ;;
    *) exit 2 ;;
esac
