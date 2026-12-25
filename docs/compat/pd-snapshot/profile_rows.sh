#!/usr/bin/env bash
# Run on one authorized PID. Keep all output in a private, local-only scratch directory.
set -euo pipefail
umask 077
pid=${1:?PID}
seconds=${2:?seconds}
mode=${3:?stat|cpu|wait|sched|spe}
root=${4:?private scratch parent}
[[ $pid =~ ^[1-9][0-9]*$ && $seconds =~ ^[1-9][0-9]*$ && $seconds -le 300 ]] || exit 2
[[ -r /proc/$pid/status && -d $root ]] || exit 2
here=$(cd "$(dirname "$0")" && pwd)
out=$(mktemp -d "$root/profile-$mode.XXXXXXXX")
echo "$out"
cd "$out"
date -u +%FT%TZ > start
grep -E '^(Threads|Cpus_allowed_list|Mems_allowed_list|voluntary_ctxt_switches|nonvoluntary_ctxt_switches):' "/proc/$pid/status" > limits
ps -L -p "$pid" -o tid,comm,psr,stat,pcpu,policy,pri > threads
case "$mode" in
stat)
    perf stat -x, -o stat.csv -e "${ROW_EVENTS:-task-clock,cycles,instructions,context-switches,cpu-migrations,page-faults,cache-references,cache-misses}" -p "$pid" -- sleep "$seconds"
    ;;
cpu)
    perf record -o cpu.data -e cycles:u -F 199 -p "$pid" --call-graph fp -- sleep "$seconds"
    perf report --stdio -i cpu.data --no-children --sort comm,dso,symbol --percent-limit 0.3 > functions.txt
    ;;
wait)
    bpftrace -lv tracepoint:syscalls:sys_enter_futex > format
    status=0
    timeout --signal=INT --kill-after=5s "${seconds}s" bpftrace "$here/rows_wait.bt" "$pid" > waits.txt 2>wait-errors || status=$?
    [[ $status == 0 || $status == 124 ]] && grep -q '@syscalls' waits.txt || exit 1
    ;;
sched)
    perf record -o sched.data -p "$pid" -e sched:sched_switch -e syscalls:sys_enter_futex \
        -e syscalls:sys_exit_futex -e syscalls:sys_enter_sched_yield -- sleep "$seconds"
    perf script -i sched.data --ns -F trace:tid,time,event,trace > scheduler.txt
    ;;
spe)
    [[ -d /sys/bus/event_source/devices/arm_spe_0 ]] || { echo "No arm_spe_0" >&2; exit 2; }
    perf record -o spe.data -e "${ROW_SPE_EVENT:-arm_spe_0//}" -p "$pid" -- sleep "$seconds"
    perf report --stdio -i spe.data --percent-limit 0.5 > spe.txt
    ;;
*) exit 2 ;;
esac
date -u +%FT%TZ > end
