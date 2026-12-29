"""Bounded per-thread accounting for a dedicated replay process. Local scratch only."""
import argparse
import json
from pathlib import Path
import time


def snapshot(process):
    result = {}
    for path in (process / "task").iterdir():
        try:
            stat = (path / "stat").read_text()
            end = stat.rfind(")")
            name = stat[stat.find("(") + 1:end]
            fields = stat[end + 2:].split()
            runtime, ready, slices = map(int, (path / "schedstat").read_text().split()[:3])
            status = dict(line.split(":", 1) for line in (path / "status").read_text().splitlines() if ":" in line)
            result[(int(path.name), fields[19])] = dict(
                comm=name, cpu=int(fields[36]), runtime_ns=runtime, runqueue_ns=ready, slices=slices,
                voluntary=int(status["voluntary_ctxt_switches"]), preempt=int(status["nonvoluntary_ctxt_switches"]),
                affinity=status.get("Cpus_allowed_list", "").strip(),
                minor=int(fields[7]), major=int(fields[9]))
        except (FileNotFoundError, ProcessLookupError):
            continue
    return result


def report(before, after, elapsed):
    deltas = []
    for key in after.keys() & before.keys():
        a, b = before[key], after[key]
        diff = {k: b[k] - a[k] for k in b if k not in ("comm", "cpu", "affinity")}
        if min(diff.values()) < 0:
            raise ValueError("nonmonotonic task counters")
        deltas.append(dict(tid=key[0], role=b["comm"], first_cpu=a["cpu"], last_cpu=b["cpu"],
                           affinity_begin=a.get("affinity"), affinity_end=b.get("affinity"), **diff))
    return dict(elapsed_ns=elapsed, matched=len(deltas), born=len(after.keys() - before.keys()),
                exited=len(before.keys() - after.keys()), threads=sorted(deltas, key=lambda r: -r["runtime_ns"]))


def intervals(process, seconds, period_ms):
    previous = snapshot(process)
    start = lower = time.monotonic_ns()
    end = start + seconds * 10**9
    stride = period_ms * 10**6 if period_ms else end-start
    while lower < end:
        deadline = min(end, start + ((lower-start)//stride + 1)*stride)
        time.sleep(max(deadline - time.monotonic_ns(), 0) / 10**9)
        sample_start = time.monotonic_ns()
        current = snapshot(process)
        upper = time.monotonic_ns()
        if not any(key[0] == int(process.name) for key in previous.keys() & current.keys()):
            raise SystemExit("target exited or restarted")
        yield dict(begin_ns=lower, end_ns=upper, snapshot_ns=upper-sample_start,
                   **report(previous, current, upper-lower))
        previous, lower = current, upper


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pid", type=int)
    parser.add_argument("seconds", type=int)
    parser.add_argument("--period-ms", type=int, default=0, help="emit monotonic JSONL instead of a single snapshot pair")
    args = parser.parse_args()
    if args.pid <= 0 or not 0 < args.seconds <= 300:
        parser.error("expected positive pid and 1..300 seconds")
    if args.period_ms and (not 50 <= args.period_ms <= 1000 or args.seconds*1000 > 1000*args.period_ms):
        parser.error("expected 50..1000 ms and at most 1000 intervals")
    for sample in intervals(Path("/proc") / str(args.pid), args.seconds, args.period_ms):
        print(json.dumps(sample), flush=True)
