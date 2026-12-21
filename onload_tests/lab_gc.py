"""Correlate diagnostic collections with the Worker's measured intervals."""
import argparse
from collections import Counter
import gc
import json
import os
import resource
from pathlib import Path
from threading import get_native_id
from time import perf_counter_ns, process_time_ns


class SequenceCollections:
    '''Account for an optional collection boundary in an isolated replay process.'''

    def __init__(self, summary):
        policy = os.getenv("HISPARSE_LAB_GC_POLICY", "normal")
        if policy not in ("normal", "collect", "freeze"):
            raise ValueError("invalid HISPARSE_LAB_GC_POLICY")
        if policy == "freeze" and (not hasattr(gc, "freeze") or gc.get_freeze_count()):
            raise ValueError("freeze requires an empty permanent generation")
        self.policy, self.summary = policy, summary
        self.frozen = self.started = False
        summary.update(gc_policy=policy, gc_start_ns=0, gc_end_ns=0, gc_frozen=0)
        self.begin = process_time_ns()

    def start(self):
        if self.started:
            raise RuntimeError("duplicate GC boundary")
        self.started = True
        if self.policy != "normal":
            before = perf_counter_ns()
            gc.collect(2)
            if self.policy == "freeze":
                if gc.get_freeze_count():
                    raise RuntimeError("permanent generation in use")
                gc.freeze()
                self.frozen = True
                self.summary["gc_frozen"] = gc.get_freeze_count()
            self.summary["gc_start_ns"] = perf_counter_ns() - before

    def close(self):
        if not self.started:
            return
        self.started = False
        if self.policy != "normal":
            before = perf_counter_ns()
            if self.frozen:
                gc.unfreeze()
                self.frozen = False
            gc.collect(2)
            self.summary["gc_end_ns"] = perf_counter_ns() - before
        self.summary.update(process_cpu_ns=process_time_ns()-self.begin,
                            peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


class CollectionTrace:
    def __init__(self, limit=8192):
        self.limit = limit
        self.events = []
        self.start = None
        self.dropped = 0

    def _record(self, phase, info):
        now = perf_counter_ns()
        if phase == "start":
            self.start = now
        elif self.start is not None:
            if len(self.events) < self.limit:
                self.events.append((self.start, now, info["generation"], get_native_id(), info["collected"]))
            else:
                self.dropped += 1
            self.start = None

    def __enter__(self):
        gc.callbacks.append(self._record)
        return self

    def __exit__(self, *exc):
        gc.callbacks.remove(self._record)

    def join(self, rows):
        counts = Counter()
        first = 0
        for row in rows:
            start = row["start_ns"]
            resolve = start + row["resolve_submit_ns"]
            export = resolve + row["plan_export_ns"]
            phases = (("pre_step", start), ("resolve", resolve), ("export", export),
                      ("onload", export + row["onload_ns"]), ("attention_drain", row["end_ns"]))
            while first < len(self.events) and self.events[first][1] <= row["write_begin_ns"]:
                first += 1
            for i in range(first, len(self.events)):
                left, right, generation, tid, collected = self.events[i]
                if left >= row["end_ns"]:
                    break
                begin = row["write_begin_ns"]
                spans = {}
                for phase, end in phases:
                    overlap = min(end, right) - max(begin, left)
                    if overlap > 0:
                        spans[phase] = overlap
                    begin = end
                if spans:
                    counts[generation] += 1
                    row.setdefault("gc_overlap", []).append(dict(generation=generation, tid=tid, collected=collected,
                                                                 duration_ns=right-left, phases_ns=spans))
        return dict(recorded=len(self.events), dropped=self.dropped, overlaps=dict(counts),
                    thresholds=gc.get_threshold(), enabled=gc.isenabled())


def analyze(rows, *, threshold_ns, lag, metric="wall"):
    counts = Counter()
    counts.update(measured=0, slow=0, gc_in_interval=0, slow_gc_in_interval=0, slow_at_lag=0)
    slow = set()
    evidence = []
    previous = None
    for row in rows:
        i = row["ordinal"]
        if previous is not None and i != previous + 1:
            raise ValueError("nonconsecutive Worker ordinals")
        previous = i
        if row["warmup"]:
            continue
        duration = row[metric + "_ns"]
        overlap = sum(n for event in row.get("gc_overlap", ()) for k, n in event["phases_ns"].items()
                      if k != "pre_step" and (metric == "wall" or k == metric))
        counts["measured"] += 1
        counts["gc_in_interval"] += int(overlap > 0)
        if duration > threshold_ns:
            counts["slow"] += 1
            counts["slow_gc_in_interval"] += int(overlap > 0)
            counts["slow_at_lag"] += int(i - lag in slow)
            slow.add(i)
            evidence.append({k: row[k] for k in ("ordinal", "wall_ns", "thread_cpu_ns", "resolve_submit_ns",
                                                   "plan_export_ns", "onload_ns", "attention_and_drain_ns")}
                            | dict(gc_ns=overlap, gc_overlap=row.get("gc_overlap", [])))
    return dict(metric=metric, exclusive_threshold_ns=threshold_ns, lag=lag, counts=dict(counts),
                top=sorted(evidence, key=lambda x: -x[metric + "_ns"])[:64])


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory", type=Path)
    p.add_argument("--metric", choices=("wall", "onload"), default="onload")
    p.add_argument("--threshold-us", type=int, default=1000)
    p.add_argument("--lag", type=int, default=3840)
    a = p.parse_args(argv)
    if min(a.threshold_us, a.lag) <= 0:
        p.error("require positive threshold and lag")
    summary = json.loads((a.directory / "summary.json").read_text())
    if not summary.get("diagnostic") or "gc_trace" not in summary or summary["gc_trace"]["dropped"]:
        p.error("need a diagnostic run with a complete GC trace")
    with (a.directory / "steps.jsonl").open() as f:
        result = analyze(map(json.loads, f), threshold_ns=a.threshold_us * 1000, lag=a.lag, metric=a.metric)
    if summary.get("status") != "VERIFIED" or result["counts"]["measured"] != summary["samples"]:
        p.error("incomplete or unverified replay")
    print(json.dumps(dict(trace=summary["gc_trace"], **result), indent=2))


if __name__ == "__main__":
    main()
