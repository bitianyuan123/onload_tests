"""Short per-thread scheduler trace in a new tracefs instance. No raw trace is persisted."""
import argparse
from collections import Counter
import json
import math
import os
from pathlib import Path
import re
import signal
import time
import uuid

ROOT = Path("/sys/kernel/tracing/instances")
SCHED = ("sched_switch","sched_wakeup","sched_migrate_task")
VM = {"compaction/mm_compaction_begin":"compaction", "vmscan/mm_vmscan_direct_reclaim_begin":"direct_reclaim"}
HEADER = re.compile(r"^#\s*entries-in-buffer/entries-written:\s*(\d+)/(\d+)")
LINE = re.compile(r"^.*?-(\d+)\s+(?:\(\s*[^)]+\)\s+)?\[(\d+)\]\s+(?:\S+\s+)?(\d+)\.(\d{1,9}):\s+(\w+):\s*(.*)$")


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def validate(tids, seconds):
    require(1 <= len(tids) <= 16 and len(set(tids)) == len(tids)
            and all(0 < tid < 1 << 31 for tid in tids), "need 1-16 distinct positive thread IDs")
    require(.05 <= seconds <= 5, "use 0.05 to 5 seconds")


def filters(tids, vm):
    def match(key):
        return " || ".join(f"{key} == {tid}" for tid in tids)
    fields = {"sched/"+e:match("pid") for e in SCHED}
    fields["sched/sched_switch"] = match("prev_pid")+" || "+match("next_pid")
    if vm:
        fields.update({e:match("common_pid") for e in VM})
    return fields


def check_stats(text):
    values = dict(re.findall(r"^\s*(overrun|commit overrun|dropped events)\s*:\s*(\d+)\s*$",text,re.M))
    require(len(values) == 3 and all(int(x)==0 for x in values.values()), "missing tracefs stats or lost events")


def delays(values):
    values = sorted(values)
    n = len(values)
    return dict(n=n, total_ns=sum(values), p50_ns=values[(n-1)//2] if n else None,
                p99_ns=values[math.ceil(.99*n)-1] if n>=100 else None, max_ns=values[-1] if n else None)


def summarize(lines,tids,available):
    enabled = {name.split("/")[1] for name in available}
    state = {tid:dict(events=Counter(), pending=None, switched=None, wake=[], runnable=[], offcpu=[], slow=[])
             for tid in tids}
    expected = None
    seen = previous = 0
    for line in lines:
        if not line.strip():
            continue
        if line.startswith("#"):
            h = HEADER.match(line)
            if h:
                require(expected is None and int(h[1])==int(h[2]), "wrapped or duplicate trace")
                expected = int(h[1])
            continue
        m = LINE.match(line)
        require(m is not None and m[5] in enabled, "malformed or unexpected trace event")
        seen += 1
        ns = int(m[3])*10**9+int(m[4].ljust(9,"0"))
        require(ns >= previous, "trace time regressed")
        previous = ns
        event, data = m[5], m[6]
        def field(name):
            matches = re.findall(r"(?:^|\s)"+name+r"=(\S+)",data)
            require(len(matches)==1, "missing or ambiguous scheduler field")
            return matches[0]
        if event == "sched_switch":
            before, after = int(field("prev_pid")), int(field("next_pid"))
            require(before != after and (before in state or after in state), "unfiltered switch")
            if before in state:
                s = state[before]
                require(s["switched"] is None, "duplicate switch out")
                s["events"]["switch_out"] += 1
                s["switched"] = ns
                s["pending"] = ("runnable",ns) if field("prev_state").startswith("R") else None
            if after in state:
                s = state[after]
                s["events"]["switch_in"] += 1
                if s["switched"] is not None:
                    s["offcpu"].append(ns-s["switched"])
                if s["pending"] is not None:
                    cause,begin = s["pending"]
                    s[cause].append(ns-begin)
                    s["slow"].append((ns-begin,begin,ns,cause))
                else:
                    s["events"]["unpaired_in"] += 1
                s["switched"] = s["pending"] = None
        elif event in SCHED:
            tid = int(field("pid"))
            is_wake = event == "sched_wakeup"
            require(tid in state, "unfiltered scheduler event")
            s = state[tid]
            s["events"]["wakeup" if is_wake else "migrate"] += 1
            if is_wake and s["pending"] is None:
                s["pending"] = ("wake",ns)
        else:
            tid = int(m[1])
            require(tid in state, "unfiltered VM event")
            state[tid]["events"][event] += 1
    require(expected == seen, "trace entry count missing or truncated")
    out = []
    for index,s in enumerate(state.values()):
        out.append(dict(index=index, events=dict(s["events"]), wake_to_run=delays(s["wake"]),
                        runnable_to_run=delays(s["runnable"]), offcpu=delays(s["offcpu"]),
                        outstanding=s["pending"] is not None or s["switched"] is not None,
                        slowest_runqueue=[dict(ns=n,begin_ns=x,end_ns=y,cause=k)
                                           for n,x,y,k in sorted(s["slow"],reverse=True)[:8]]))
    return dict(entries=seen,threads=out)


def identity(tids):
    return [int((Path("/proc")/str(tid)/"stat").read_text().rsplit(")",1)[1].split()[19])
            for tid in tids]


def buffer_kib(cpus, requested):
    require(cpus > 0 and 64 <= requested <= 8192, "invalid trace buffer")
    return min(requested, max(64, (512 * 1024 // cpus // 64) * 64))


def capture(tids,seconds,vm,buffer=64):
    validate(tids, seconds)
    initial = identity(tids)
    site = ROOT/("bw17-"+uuid.uuid4().hex)
    site.mkdir()
    try:
        control = site/"tracing_on"
        control.write_text("0")
        require((site/"current_tracer").read_text().strip()=="nop", "unexpected tracer")
        (site/"trace").write_text("")
        (site/"trace_clock").write_text("mono")
        require("[mono]" in (site/"trace_clock").read_text(), "mono trace clock unavailable")
        budget = buffer_kib(len(list((site/"per_cpu").glob("cpu*/stats"))), buffer)
        (site/"buffer_size_kb").write_text(str(budget))
        enabled,missing = [],[]
        for name,expr in filters(tids,vm).items():
            event = site/"events"/name
            if name in VM and not event.is_dir():
                missing.append(name)
                continue
            (event/"filter").write_text(expr)
            (event/"enable").write_text("1")
            require((event/"enable").read_text().strip()=="1", "event not enabled")
            enabled.append(name)
        begin = time.monotonic_ns()
        control.write_text("1")
        try:
            time.sleep(seconds)
        finally:
            control.write_text("0")
        end = time.monotonic_ns()
        require(initial == identity(tids), "target changed during capture")
        stats = list((site/"per_cpu").glob("cpu*/stats"))
        require(stats,"per-CPU loss counters unavailable")
        for path in stats:
            check_stats(path.read_text())
        with (site/"trace").open(errors="replace") as trace:
            result = summarize(trace,tids,enabled)
        return dict(clock="mono",begin_ns=begin,end_ns=end,buffer_kib=budget,enabled=enabled,unavailable=missing,**result)
    finally:
        site.rmdir()


def interrupted(signum, frame):
    raise KeyboardInterrupt


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--tids",type=int,nargs="+",required=True)
    p.add_argument("--seconds",type=float,default=1.)
    p.add_argument("--vm",action="store_true")
    p.add_argument("--run",action="store_true")
    args = p.parse_args()
    os.umask(0o077)
    signal.signal(signal.SIGTERM,interrupted)
    try:
        validate(args.tids,args.seconds)
        if args.run:
            print(json.dumps(capture(args.tids,args.seconds,args.vm),separators=(",",":")))
        else:
            print(json.dumps(dict(preview=True,threads=len(args.tids),seconds=args.seconds,
                                  events=list(filters(args.tids,args.vm)))))
    except (OSError, ValueError, IndexError, KeyboardInterrupt) as exc:
        p.exit(1,"incomplete trace, check support, loss counters and target lifetimes ("+type(exc).__name__+")\n")
