"""Short tracefs capture for one dedicated issuer TID. No global trace settings are changed."""
import argparse
from collections import Counter
from decimal import Decimal
import json
from pathlib import Path
import re
import secrets
import time

from bw9_sync import quantiles

EVENT = re.compile(r"\[(\d+)\].*?\s(\d+\.\d+):\s+(sched_(?:switch|wakeup|migrate_task)):\s+(.*)$")


def analyze(lines, tid, drops=0):
    count = Counter()
    runnable, blocked, running = [], [], []
    ready = sleep = on = None
    last_cpu = None
    first_ts = None
    last_ts = -1
    events = 0
    for line in lines:
        if not line.strip() or line.strip().startswith("#"):
            continue
        m = EVENT.search(line)
        if not m:
            raise ValueError("trace loss or unknown trace format")
        cpu, stamp, kind, data = m.groups()
        now = int(Decimal(stamp) * 10**9)
        if now < last_ts:
            raise ValueError("trace clock is not ordered")
        last_ts = now
        events += 1
        if first_ts is None:
            first_ts = now
        fields = dict(re.findall(r"(?:^|\s)(prev_pid|next_pid|pid|prev_state)=(\S+)",data))
        if kind != "sched_switch":
            if int(fields["pid"]) != tid:
                raise ValueError("unfiltered trace")
            if kind == "sched_migrate_task":
                count["migrations"] += 1
                continue
            count["wakes"] += 1
            if sleep is not None:
                blocked.append(now-sleep)
                sleep = None
            if ready is None:
                ready = now
        elif int(fields["prev_pid"]) == tid:
            if on is not None:
                running.append(now-on)
                on = None
            if fields["prev_state"].startswith("R"):
                count["runnable_switchouts"] += 1
                ready = now
            else:
                count["sleeps"] += 1
                sleep = now
        elif int(fields["next_pid"]) == tid:
            count["switchins"] += 1
            count["cpu_changes"] += int(last_cpu is not None and cpu != last_cpu)
            last_cpu = cpu
            on = now
            if ready is not None:
                runnable.append(now-ready)
                ready = None
            elif sleep is not None:
                sleep = None
                count["unmatched_wake"] += 1
        else:
            raise ValueError("unfiltered switch")
    def stats(values):
        return dict(n=len(values),total=sum(values),**quantiles(values)) if values else None
    return dict(counts=dict(count),lost=drops,event_count=events,first_ns=first_ts,last_ns=last_ts if events else None,
                open_interval="ready" if ready is not None else "sleep" if sleep is not None else "running" if on is not None else None,
                complete=bool(events and (runnable or running or blocked) and not drops and not count["unmatched_wake"]),
                ready_ns=stats(runnable),sleep_ns=stats(blocked),running_ns=stats(running))


def capture(pid,tid,seconds):
    path=Path(f"/proc/{pid}/task/{tid}")
    def identity():
        return (path/"stat").read_text().rsplit(")",1)[1].split()[19]
    start=identity()
    instance=Path("/sys/kernel/tracing/instances")/("hisparse_"+secrets.token_hex(8))
    instance.mkdir()
    try:
        tracing=instance/"tracing_on"
        tracing.write_text("0")
        (instance/"trace_clock").write_text("mono")
        events=instance/"events/sched"
        for event in ("sched_switch","sched_wakeup","sched_migrate_task"):
            rule=f"prev_pid == {tid} || next_pid == {tid}" if event=="sched_switch" else f"pid == {tid}"
            (events/event/"filter").write_text(rule)
            (events/event/"enable").write_text("1")
        (instance/"trace").write_text("\n")
        begin=time.monotonic_ns()
        tracing.write_text("1")
        time.sleep(seconds)
        tracing.write_text("0")
        end=time.monotonic_ns()
        if identity()!=start:
            raise ValueError("target exited or TID reused")
        counters=list(instance.glob("per_cpu/cpu*/stats"))
        if not counters:
            raise ValueError("missing per-CPU loss counters")
        drops=0
        for f in counters:
            values=re.findall(r"^(?:overrun|commit overrun|dropped events):\s*(\d+)",f.read_text(),re.M)
            if not values:
                raise ValueError("unknown trace stats format")
            drops+=sum(map(int,values))
        with (instance/"trace").open(errors="replace") as stream:
            result=analyze(stream,tid,drops)
        return dict(result,begin_ns=begin,end_ns=end)
    finally:
        try:
            (instance/"tracing_on").write_text("0")
        finally:
            instance.rmdir()


if __name__ == "__main__":
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("pid",type=int)
    cli.add_argument("tid",type=int)
    cli.add_argument("--seconds",type=int,default=3)
    opts=cli.parse_args()
    if min(opts.pid,opts.tid)<1 or not 1<=opts.seconds<=30:
        cli.error("positive PID/TID, 1..30 seconds")
    result=capture(opts.pid,opts.tid,opts.seconds)
    print(json.dumps(result))
    if not result["complete"]:
        raise SystemExit(1)
