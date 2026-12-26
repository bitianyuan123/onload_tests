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
                minor=int(fields[7]), major=int(fields[9]))
        except (FileNotFoundError, ProcessLookupError):
            continue
    return result


def report(before, after, elapsed):
    deltas = []
    for key in after.keys() & before.keys():
        a, b = before[key], after[key]
        diff = {k: b[k] - a[k] for k in b if k not in ("comm", "cpu")}
        if min(diff.values()) < 0:
            raise ValueError("nonmonotonic task counters")
        deltas.append(dict(tid=key[0], role=b["comm"], first_cpu=a["cpu"], last_cpu=b["cpu"], **diff))
    return dict(elapsed_ns=elapsed, matched=len(deltas), born=len(after.keys() - before.keys()),
                exited=len(before.keys() - after.keys()), threads=sorted(deltas, key=lambda r: -r["runtime_ns"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pid", type=int)
    parser.add_argument("seconds", type=int)
    args = parser.parse_args()
    if args.pid <= 0 or not 0 < args.seconds <= 300:
        parser.error("expected positive pid and 1..300 seconds")
    process = Path("/proc") / str(args.pid)
    start = time.monotonic_ns()
    a = snapshot(process)
    time.sleep(args.seconds)
    b = snapshot(process)
    if not any(key[0] == args.pid for key in a.keys() & b.keys()):
        raise SystemExit("target exited or restarted")
    print(json.dumps(report(a, b, time.monotonic_ns() - start)))
