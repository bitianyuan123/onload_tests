"""Optional process-wide CPython observations for an isolated replay process."""

import gc
from math import ceil
import os
import sys
from time import perf_counter_ns as now


def memory(step):
    try:
        with open("/proc/self/statm", "rb") as stream:
            rss = int(stream.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, IndexError):
        rss = None
    return dict(step=step, rss_bytes=rss, allocated_blocks=getattr(sys, "getallocatedblocks", lambda: None)())


def policy():
    raw = os.getenv("HISPARSE_GC_THRESHOLDS", "")
    trace = os.getenv("HISPARSE_GC_TRACE", "0")
    if trace not in ("0", "1"):
        raise ValueError("expected HISPARSE_GC_TRACE=0 or 1")
    thresholds = list(gc.get_threshold())
    if raw:
        parts = raw.split(",")
        if len(parts) != 3 or not all(v.isdecimal() and 0 < int(v) < (1 << 31) for v in parts):
            raise ValueError("expected three positive HISPARSE_GC_THRESHOLDS, e.g. 7000,100,100")
        thresholds = list(map(int, parts))
    if not gc.isenabled() and (raw or trace == "1"):
        raise ValueError("replay observations require cyclic GC enabled")
    return dict(trace=trace == "1", override=bool(raw), enabled=gc.isenabled(), thresholds=thresholds,
                frozen=bool(gc.get_freeze_count()), python=sys.version.split()[0])


class ReplayGC:
    def __init__(self, config, phases):
        self.config, self.phases = config, phases
        self.trace = config["trace"]
        self.steps = 0
        self.pending = []
        self.started = None
        self.by_generation = [dict(collections=0, pause_ns=0, timed_ns=0, collected=0, uncollectable=0)
                              for _ in range(3)]
        self.by_phase = {phase: 0 for phase in phases if phase}
        self.points = []

    def _callback(self, phase, info):
        stamp = now()
        if phase == "start":
            self.started = stamp
        elif self.started is not None:
            self.pending.append((info["generation"], self.started, stamp, info["collected"], info["uncollectable"]))
            self.started = None

    def __enter__(self):
        self.original = gc.get_threshold()
        if self.trace:
            self.points.append(memory(0))
        if self.config["override"]:
            gc.set_threshold(*self.config["thresholds"])
        try:
            if list(gc.get_threshold()) != self.config["thresholds"]:
                raise RuntimeError("GC thresholds differ from requested values")
            if self.trace:
                gc.callbacks.append(self._callback)
        except BaseException:
            self._restore()
            raise
        return self

    def _restore(self):
        if self.config["override"]:
            gc.set_threshold(*self.original)

    def __exit__(self, *exc):
        try:
            if self.trace:
                gc.callbacks.remove(self._callback)
        finally:
            self._restore()
        if self.trace:
            self._drain(())
            if self.points[-1]["step"] != self.steps:
                self.points.append(memory(self.steps))

    def _drain(self, boundaries):
        events, self.pending = self.pending, []
        hits = []
        for generation, begin, end, collected, uncollectable in events:
            totals = self.by_generation[generation]
            totals["collections"] += 1
            totals["pause_ns"] += end - begin
            totals["collected"] += collected
            totals["uncollectable"] += uncollectable
            phases = {}
            for name, left, right in zip(self.phases, boundaries, boundaries[1:]):
                overlap = min(right, end) - max(left, begin)
                if name and overlap > 0:
                    phases[name] = overlap
                    self.by_phase[name] += overlap
                    totals["timed_ns"] += overlap
            if phases:
                hits.append(dict(generation=generation, phase_ns=phases, pause_ns=end - begin,
                                 collected=collected, uncollectable=uncollectable))
        return hits or None

    def record(self, row, *boundaries):
        self.steps += 1
        row["gc"] = self._drain(boundaries) if self.pending else None
        if self.steps % 128 == 0:
            self.points.append(memory(self.steps))

    def summary(self):
        growth = {}
        for key in ("rss_bytes", "allocated_blocks"):
            values = [point[key] for point in self.points]
            if None not in values:
                growth[key] = dict(delta=values[-1] - values[0], sampled_peak=max(values))
        return dict(steps=self.steps, by_generation=self.by_generation, phase_ns=self.by_phase,
                    outside_ns=sum(t["pause_ns"] - t["timed_ns"] for t in self.by_generation),
                    memory=self.points, growth=growth)


def coincidence(samples, metric):
    groups = [[], []]
    generations = [0, 0, 0]
    slow = [0, 0]
    for row in samples:
        overlap = 0
        for event in row["gc"] or ():
            duration = sum(v for k, v in event["phase_ns"].items() if k != "release")
            if duration:
                generations[event["generation"]] += 1
                overlap += duration
        hit = int(overlap > 0)
        groups[hit].append(row[metric])
        residual = row[metric] - row["sdk"]["read_native_ns"] if metric == "wall_ns" else row[metric]
        slow[hit] += int(residual > 5_000_000)
    def stats(values, spikes):
        return dict(steps=len(values), p99_ns=sorted(values)[ceil(.99 * len(values)) - 1] if values else None,
                    over_5ms=spikes)
    return dict(metric=metric, spike_metric="wall_minus_native_ns" if metric == "wall_ns" else metric,
                generations=generations, with_gc=stats(groups[1], slow[1]), without_gc=stats(groups[0], slow[0]))
