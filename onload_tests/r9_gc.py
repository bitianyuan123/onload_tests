"""Opt-in CPython GC controls for an isolated replay process and layer overlap analysis."""

import argparse
from bisect import bisect_right
from contextlib import contextmanager, nullcontext
import gc
import heapq
import json
import os
from pathlib import Path
from threading import Lock, get_ident
from time import monotonic_ns

from .replay_diagnose import diagnose


_LIMIT = 8192
_active = Lock()


class _Events:
    def __init__(self):
        self.main = get_ident()
        self.start = None
        self.rows = []
        self.dropped = 0

    def __call__(self, phase, info):
        now = monotonic_ns()
        if phase == "start":
            self.start = now
        elif self.start is not None:
            if len(self.rows) < _LIMIT:
                self.rows.append((self.start, now, info["generation"], int(get_ident() == self.main)))
            else:
                self.dropped += 1
            self.start = None


def replay_gc(result):
    policy = os.getenv("HISPARSE_REPLAY_GC_POLICY", "0")
    trace = os.getenv("HISPARSE_REPLAY_GC_TRACE", "0")
    if policy not in ("0", "1", "2") or trace not in ("0", "1"):
        raise ValueError("invalid replay GC policy or trace switch")
    if policy == trace == "0":
        return nullcontext()
    return _scope(result, int(policy), trace == "1")


@contextmanager
def _scope(result, policy, trace):
    if not _active.acquire(blocking=False):
        raise RuntimeError("another replay GC policy is active in this process")
    try:
        if policy and (not gc.isenabled() or gc.get_freeze_count()):
            raise RuntimeError("GC experiment requires an enabled collector and no previously frozen objects")
        watch = _Events() if trace else None
        entry = monotonic_ns()
        pre = gc.collect(2) if policy else 0
        try:
            if policy == 2:
                gc.freeze()
            frozen = gc.get_freeze_count()
            start = monotonic_ns()
            if watch is not None:
                gc.callbacks.append(watch)
            yield
        finally:
            try:
                if watch is not None and watch in gc.callbacks:
                    gc.callbacks.remove(watch)
                end = monotonic_ns()
            finally:
                if policy == 2:
                    gc.unfreeze()
        post = gc.collect(2) if policy else 0
        summary = dict(policy=policy, trace=trace, clock="monotonic_ns", start_ns=start, end_ns=end,
                       setup_ns=start-entry, restore_ns=monotonic_ns()-end, frozen=frozen,
                       pre_collected=pre, post_collected=post)
        if watch is not None:
            summary.update(events=watch.rows, dropped=watch.dropped)
        result["replay_gc"] = summary
    finally:
        _active.release()


def _validate(timeline):
    fields = ("dropped", "policy", "start_ns", "end_ns", "setup_ns", "restore_ns", "frozen")
    if (any(type(timeline[k]) is not int or timeline[k] < 0 for k in fields)
            or timeline["trace"] is not True or timeline["clock"] != "monotonic_ns" or timeline["dropped"]
            or len(timeline["events"]) > _LIMIT or timeline["policy"] not in (0, 1, 2)):
        raise ValueError("incomplete GC timeline")
    last = timeline["start_ns"]
    ends = []
    counts, durations = [0, 0, 0], [0, 0, 0]
    for event in timeline["events"]:
        start, end, generation, main = event
        if (any(type(x) is not int for x in event) or not last <= start <= end <= timeline["end_ns"]
                or generation not in (0, 1, 2) or main not in (0, 1)):
            raise ValueError("invalid GC event")
        last = end
        ends.append(end)
        counts[generation] += 1
        durations[generation] += end - start
    return ends, counts, durations


def analyze(run, events, *, slow_us=1000):
    """Use the monotonic GC timeline once. Never add sampled observer counts to it."""
    if type(slow_us) is not int or slow_us <= 0:
        raise ValueError("slow threshold must be positive microseconds")
    timeline = run["replay_gc"]
    ends, counts, durations = _validate(timeline)
    origin = run["replay"]["run_start_ns"]
    if not timeline["start_ns"] <= origin <= timeline["end_ns"]:
        raise ValueError("replay and GC time origins differ")
    pauses = timeline["events"]
    stats = {k: dict(samples=0, slow=0, slow_with_gc=0, slow_with_gen2=0,
                     gc_overlap_ns=0, main_gc_overlap_ns=0, slow_gc_overlap_ns=0)
             for k in ("layer_wall", "onload")}
    tops = {k: [] for k in stats}

    def add(metric, ordinal, layer, start, end, elapsed):
        ns = main_ns = gen2 = 0
        for index in range(bisect_right(ends, start), len(pauses)):
            a, b, generation, main = pauses[index]
            if a >= end:
                break
            clipped = min(end, b) - max(start, a)
            ns += clipped
            main_ns += main * clipped
            if generation == 2:
                gen2 += clipped
        out = stats[metric]
        out["samples"] += 1
        out["gc_overlap_ns"] += ns
        out["main_gc_overlap_ns"] += main_ns
        if elapsed > slow_us * 1000:
            out["slow"] += 1
            out["slow_with_gc"] += ns > 0
            out["slow_with_gen2"] += gen2 > 0
            out["slow_gc_overlap_ns"] += ns
        top = tops[metric]
        item = (elapsed, ordinal, layer, start-origin, ns, gen2)
        if len(top) < 8:
            heapq.heappush(top, item)
        elif item > top[0]:
            heapq.heapreplace(top, item)

    def checked():
        for row in events:
            yield row
            if row["event"] != "layer_end":
                continue
            ordinal = stats["layer_wall"]["samples"]
            a, b = row["start_ns"], row["end_ns"]
            if b > timeline["end_ns"]:
                raise ValueError("layer outside GC timeline")
            add("layer_wall", ordinal, row["layer"], a, b, b-a)
            if row.get("onload_ns"):
                lo, hi = row.get("onload_start_ns"), row.get("onload_end_ns")
                if (type(lo) is not int or type(hi) is not int
                        or not a <= lo <= hi <= b or hi-lo < row["onload_ns"]):
                    raise ValueError("missing or inconsistent onload bounds")
                add("onload", ordinal, row["layer"], lo, hi, row["onload_ns"])

    diagnose(run, checked(), limit=1)
    columns = ("elapsed_ns", "ordinal", "layer", "offset_ns", "overlap_ns", "gen2_overlap_ns")
    for key, rows in tops.items():
        stats[key]["longest"] = [dict(zip(columns, row)) for row in sorted(rows, reverse=True)]
    return dict(policy=timeline["policy"], slow_us=slow_us, counts_by_generation=counts,
                duration_ns_by_generation=durations, setup_ns=timeline["setup_ns"],
                restore_ns=timeline["restore_ns"], frozen=timeline["frozen"], **stats)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--result", type=Path, required=True)
    parser.add_argument("--trace", type=Path, required=True)
    parser.add_argument("--slow-us", type=int, default=1000)
    args = parser.parse_args(argv)
    try:
        run = json.loads(args.result.read_bytes())
        with args.trace.open(encoding="utf-8") as trace:
            report = analyze(run, (json.loads(line) for line in trace), slow_us=args.slow_us)
        print(json.dumps(report, allow_nan=False))
    except (OSError, KeyError, TypeError, ValueError, ArithmeticError):
        parser.error("invalid replay, incomplete GC timeline or mismatched layer trace")


if __name__ == "__main__":
    main()
