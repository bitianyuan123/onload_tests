"""Process-scoped confirmation of allocator churn, separate from steady-window latency."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from time import sleep

from bw17_trace import capture, require
from bw30_chain import ARMS, SWITCHES

EVENTS = (
    "task-clock,minor-faults,major-faults,context-switches,cpu-migrations,cycles,instructions,branches,branch-misses",
    "cycles,instructions,cache-references,cache-misses",
    "syscalls:sys_enter_brk,syscalls:sys_enter_mmap,syscalls:sys_enter_munmap,syscalls:sys_enter_madvise",
)
BPF = """
tracepoint:syscalls:sys_enter_brk /pid == cpid/ { @start[tid] = nsecs; }
tracepoint:syscalls:sys_exit_brk /pid == cpid && @start[tid]/ {
    @calls = count(); @elapsed_ns = sum(nsecs - @start[tid]); delete(@start[tid]);
}
END { clear(@start); }
"""


def stat(command, env):
    result = []
    for events in EVENTS:
        p = subprocess.run(
            ["perf", "stat", "--no-big-num", "-x", ";", "-e", events, "--", *command],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            env=env,
            text=True,
            check=True,
        )
        values = {}
        for line in p.stderr.splitlines():
            if not line.strip() or ";" not in line:
                continue
            value, unit, name, _, ratio, *_ = line.split(";")
            require(float(ratio) >= 95 and float(value) >= 0, "unavailable event or multiplexing above 5%")
            values[name] = {"value": float(value), "unit": unit, "coverage": float(ratio)}
        require(len(values) == len(events.split(",")), "missing perf events")
        result.append(values)
    return result


def brk(command, env):
    require(all(re.fullmatch(r"[/a-zA-Z0-9_.+-]+", a) for a in command), "use a simple path for bpftrace")
    with TemporaryDirectory() as folder:
        output = Path(folder) / "counters"
        subprocess.run(
            ["bpftrace", "-q", "-o", output, "-e", BPF, "-c", " ".join(command)],
            stdout=subprocess.DEVNULL,
            env=env,
            check=True,
        )
        data = output.read_text()
    counts = {name: int(value) for name, value in re.findall(r"@(calls|elapsed_ns): (\d+)", data)}
    require(counts.get("calls") and counts.get("elapsed_ns"), "missing brk tracepoints")
    return counts


def sched(command, env):
    with subprocess.Popen(command, env=env, stdout=subprocess.DEVNULL) as proc:
        try:
            sleep(0.2)
            events = capture([proc.pid], 0.6, True, 128)
        finally:
            require(proc.wait(timeout=90) == 0, "SHM trace failed")
        return events


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--probe", choices=("perf", "bpf", "sched"), required=True)
    parser.add_argument("--arms", nargs="+", choices=ARMS, default=["base", "both", "all"])
    args = parser.parse_args()
    probe = {"perf": stat, "bpf": brk, "sched": sched}[args.probe]
    steps = 2048 if args.probe == "sched" else 256
    cmd = [str(args.binary.resolve()), "256", "131072", "4096", str(steps), "1"]
    for arm in args.arms:
        wide, overflow, scratch = ARMS[arm]
        options = dict.fromkeys(SWITCHES, 1)
        options.update(
            WIDE_ORDINALS=wide, BIND_OVERFLOW=overflow, SCRATCH_KIB=scratch, ROW_MASK=0, SPARSE_MASK=0
        )
        env = dict(os.environ, LC_ALL="C", **{"DS_NATIVE_READ_" + k: str(v) for k, v in options.items()})
        print(json.dumps(dict(arm=arm, steps=steps, probe=args.probe, evidence=probe(cmd, env))), flush=True)
