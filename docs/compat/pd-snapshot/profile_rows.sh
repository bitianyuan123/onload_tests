#!/usr/bin/env bash
# Run on one authorized PID. Keep all output in a private, local-only scratch directory.
set -euo pipefail
umask 077
pid=${1:?PID}
seconds=${2:?seconds}
mode=${3:?threads|stat|cpu|cache|wait|futex|sched|spe}
root=${4:?private scratch parent}
[[ $pid =~ ^[1-9][0-9]*$ && $seconds =~ ^[1-9][0-9]*$ && $seconds -le 300 ]] || exit 2
[[ -r /proc/$pid/status && -d $root ]] || exit 2
target=(-p "$pid")
tid=${ROW_TID:-0}
if [[ $tid != 0 ]]; then
    [[ $tid =~ ^[1-9][0-9]*$ && -r /proc/$pid/task/$tid/status && $mode != threads ]] || exit 2
    target=(-t "$tid")
fi
here=$(cd "$(dirname "$0")" && pwd)
out=$(mktemp -d "$root/profile-$mode.XXXXXXXX")
echo "$out"
cd "$out"
date -u +%FT%TZ > start
grep -E '^(Threads|Cpus_allowed_list|Mems_allowed_list|voluntary_ctxt_switches|nonvoluntary_ctxt_switches):' "/proc/$pid/status" > limits
ps -L -p "$pid" -o tid,comm,psr,stat,pcpu,policy,pri > threads
printf '%s\n' "$tid" > target-tid
case "$mode" in
threads)
    file=thread-deltas.json
    if [[ ${ROW_INTERVAL_MS:-0} != 0 ]]; then file=thread-deltas.jsonl; fi
    "${PYTHON:-python3}" -B "$here/profile_threads.py" "$pid" "$seconds" --period-ms "${ROW_INTERVAL_MS:-0}" > "$file"
    ;;
stat)
    perf stat -x, -o stat.csv -e "${ROW_EVENTS:-task-clock,cycles,instructions,context-switches,cpu-migrations,page-faults,cache-references,cache-misses}" "${target[@]}" -- sleep "$seconds"
    ;;
cpu|cache)
    event=cycles:u
    if [[ $mode == cache ]]; then event=${ROW_MISS_EVENT:-cache-misses:u}; fi
    perf record -o "$mode.data" -e "$event" -F 199 "${target[@]}" --call-graph fp -- sleep "$seconds"
    perf script -G -i "$mode.data" -F event,ip,sym,symoff,dso |
        "${PYTHON:-python3}" -B "$here/profile_samples.py" > samples.json
    perf report --stdio -i "$mode.data" --no-children --sort comm,dso,symbol --percent-limit 0.3 > functions.txt
    if [[ -n ${ROW_SYMBOL:-} ]]; then
        perf annotate -i "$mode.data" --stdio -s "$ROW_SYMBOL" > instructions.txt
    fi
    ;;
wait|futex)
    probe=rows_wait.bt
    marker=@syscalls
    if [[ $mode == futex ]]; then probe=rows_futex.bt; marker=@operations; fi
    bpftrace -lv tracepoint:syscalls:sys_enter_futex > format
    status=0
    timeout --signal=INT --kill-after=5s "${seconds}s" bpftrace "$here/$probe" "$pid" "$tid" > waits.txt 2>wait-errors || status=$?
    [[ $status == 0 || $status == 124 ]] && grep -q "$marker" waits.txt || exit 1
    ;;
sched)
    perf record -o sched.data "${target[@]}" -e sched:sched_switch -e syscalls:sys_enter_futex \
        -e syscalls:sys_exit_futex -e syscalls:sys_enter_sched_yield -- sleep "$seconds"
    perf script -i sched.data --ns -F trace:tid,time,event,trace > scheduler.txt
    ;;
spe)
    [[ -d /sys/bus/event_source/devices/arm_spe_0 ]] || { echo "No arm_spe_0" >&2; exit 2; }
    perf record -o spe.data -e "${ROW_SPE_EVENT:-arm_spe_0//}" "${target[@]}" -- sleep "$seconds"
    perf report --stdio -i spe.data --percent-limit 0.5 > spe.txt
    perf script -G -i spe.data -F event,ip,sym,symoff,dso |
        "${PYTHON:-python3}" -B "$here/profile_samples.py" > samples.json
    ;;
*) exit 2 ;;
esac
date -u +%FT%TZ > end
