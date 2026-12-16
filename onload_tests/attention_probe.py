"""Isolate replay attention latency using synthetic device history without an SDK or onload."""

import argparse
from array import array
from collections import defaultdict
import json
import math
import sys
from time import perf_counter_ns, sleep, thread_time_ns

import torch

from .replay_kv import KVShape, _attention
from .replay_workload import _quantiles


def _summary(values):
    if not values:
        return None
    result = dict(samples=len(values), maximum=max(values), **_quantiles(values))
    if len(values) < 256:
        result.pop("p99")
    return result


class Tails:
    def __init__(self, threshold_ms, gap_ms, period_ms, tolerance_ms):
        self.threshold = round(threshold_ms * 1e6)
        self.gap = round(gap_ms * 1e6)
        self.period = round(period_ms * 1e6)
        self.tolerance = round(tolerance_ms * 1e6)
        self.count = 0
        self.first = self.last_end = None
        self.intervals = array("Q")
        self.examples = []
        self.worst = None

    def add(self, start, layer, times):
        wall = times["wall_ns"]
        if self.worst is None or wall > self.worst["wall_ns"]:
            self.worst = dict(start_ns=start, layer=layer, **times)
        if wall < self.threshold:
            return
        self.count += 1
        if self.first is None or start - self.last_end > self.gap:
            if self.first is not None:
                self.intervals.append(start - self.first)
            self.first = start
            if len(self.examples) < 8:
                self.examples.append(dict(start_ns=start, span_ns=wall, slow_layers=0, peak=None))
        self.last_end = start + wall
        if self.examples[-1]["start_ns"] == self.first:
            current = self.examples[-1]
            current["span_ns"] = self.last_end - self.first
            current["slow_layers"] += 1
            if current["peak"] is None or wall > current["peak"]["wall_ns"]:
                current["peak"] = dict(start_ns=start, layer=layer, **times)

    def summary(self):
        return dict(slow_layers=self.count, clusters=len(self.intervals) + int(self.count > 0),
                    cluster_start_delta_ns=_summary(self.intervals),
                    intervals_within_tolerance=sum(abs(t - self.period) <= self.tolerance for t in self.intervals),
                    first_clusters=self.examples, worst=self.worst)


class Probe:
    def __init__(self, options):
        self.source = options.source
        self.paged = options.layout == "hbm"
        self.device = torch.device(options.device)
        self.stream = torch.cuda.current_stream() if self.device.type == "cuda" else None
        self.events = [torch.cuda.Event(enable_timing=True) for _ in range(4)] if options.events else []
        shape = KVShape(16, 2, 32, "float16")
        n = 512 if self.paged else 16
        self.rows = [tuple((17 * i + 7 * rid) % n for i in range(8)) for rid in range(options.batch)]
        self.host = torch.tensor(self.rows, dtype=torch.long, pin_memory=self.source == "pinned")
        self.indices = self.host.to(self.device)
        self.fixed = self.indices.unbind(0)
        self.query = torch.linspace(-0.5, 0.5, shape.head_dim)
        self.device_query = self.query.to(self.device)
        self.inputs = []
        for layer in range(4):
            source = torch.stack([shape.values(rid, layer, range(n)) for rid in range(options.batch)])
            expected = torch.stack([shape.values(rid, layer, rows) for rid, rows in enumerate(self.rows)])
            if self.paged:
                source = source.unflatten(1, (-1, shape.page_rows))
            self.inputs.append((source.to(self.device).unbind(0), expected.to(self.device), expected))

    def layer(self, layer, *, check=False):
        source, direct, expected = self.inputs[layer]
        events = self.events
        cpu = thread_time_ns()
        start = perf_counter_ns()
        if events:
            events[0].record(self.stream)
        if self.source == "host":
            indices = [torch.tensor(r, dtype=torch.long, device=self.device) for r in self.rows]
        else:
            if self.source == "pinned":
                self.indices.copy_(self.host, non_blocking=True)
            indices = self.fixed
        if events:
            events[1].record(self.stream)
        indexed = perf_counter_ns()
        if self.source == "selected":
            selected = direct
        elif self.paged:
            selected = torch.stack([buf[rows // 16, rows % 16] for buf, rows in zip(source, indices, strict=True)])
        else:
            selected = torch.stack([buf.index_select(0, rows) for buf, rows in zip(source, indices, strict=True)])
        if events:
            events[2].record(self.stream)
        gathered = perf_counter_ns()
        result = _attention(selected, self.device_query)
        if events:
            events[3].record(self.stream)
        submitted = perf_counter_ns()
        if self.stream is not None:
            self.stream.synchronize()
        finished = perf_counter_ns()
        times = dict(wall_ns=finished - start, main_cpu_ns=thread_time_ns() - cpu, index_ns=indexed - start,
                     gather_ns=gathered - indexed, compute_submit_ns=submitted - gathered,
                     stream_wait_ns=finished - submitted if self.stream is not None else 0)
        if events:
            for i, name in enumerate(("event_index_ns", "event_gather_ns", "event_compute_ns")):
                times[name] = round(events[i].elapsed_time(events[i + 1]) * 1e6)
        if check:
            torch.testing.assert_close(selected.cpu(), expected, rtol=0, atol=0)
            torch.testing.assert_close(result.cpu(), _attention(expected, self.query), rtol=2e-5, atol=2e-5)
        return start, times


@torch.inference_mode()
def run(options):
    probe = Probe(options)
    for step in range(options.warmup):
        for layer in range(4):
            probe.layer(layer, check=step == 0)
    tails = Tails(options.threshold_ms, options.cluster_gap_ms, options.period_ms, options.tolerance_ms)
    samples = defaultdict(lambda: array("Q"))
    steps = 0
    start = previous = perf_counter_ns()
    while True:
        for layer in range(4):
            if options.gap_us:
                sleep(options.gap_us / 1e6)
            entered, times = probe.layer(layer)
            times["between_layers_ns"] = entered - previous
            previous = entered + times["wall_ns"]
            tails.add(entered - start, layer, times)
            for name, value in times.items():
                samples[name].append(value)
        steps += 1
        elapsed = perf_counter_ns() - start
        if (options.steps and steps >= options.steps) or (not options.steps and elapsed >= options.seconds * 1e9):
            break
    return dict(status="DIAGNOSTIC", synthetic=True, config=vars(options), steps=steps, elapsed_ns=elapsed,
                layers=4, heads=2, head_dim=32, dtype="float16", topk=8, verified_batches=4,
                durations={key: _summary(v) for key, v in samples.items()}, tails=tails.summary())


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=("host", "pinned", "device", "selected"), required=True,
                        help="index source, or selected to skip indexing and gather entirely")
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cuda")
    parser.add_argument("--layout", choices=("hot", "hbm"), default="hot")
    parser.add_argument("--events", action="store_true", help="separate diagnostic run with CUDA stream events")
    parser.add_argument("--batch", type=int, default=4)
    parser.add_argument("--warmup", type=int, default=32)
    parser.add_argument("--gap-us", type=int, default=0, help="optional pacing outside the measured layer")
    duration = parser.add_mutually_exclusive_group()
    duration.add_argument("--seconds", type=float, default=8)
    duration.add_argument("--steps", type=int)
    parser.add_argument("--threshold-ms", type=float, default=10)
    parser.add_argument("--cluster-gap-ms", type=float, default=60)
    parser.add_argument("--period-ms", type=float, default=270)
    parser.add_argument("--tolerance-ms", type=float, default=15)
    opts = parser.parse_args(argv)
    if (not 1 <= opts.batch <= 64 or not 1 <= opts.warmup <= 1000 or not 0 <= opts.gap_us <= 1_000_000
            or not 0 < opts.seconds <= 120 or (opts.steps is not None and not 1 <= opts.steps <= 100_000)
            or not all(math.isfinite(v) and v > 0 for v in (
                opts.threshold_ms, opts.cluster_gap_ms, opts.period_ms, opts.tolerance_ms))
            or opts.tolerance_ms >= opts.period_ms):
        parser.error("invalid probe size, duration or cluster parameters")
    if opts.device == "cpu" and (opts.events or opts.source == "pinned"):
        parser.error("CUDA events and pinned index transfers require a CUDA device")
    if opts.device == "cuda" and not torch.cuda.is_available():
        print('{"status":"BLOCKED","reason":"CUDA unavailable"}')
        return 77
    print(json.dumps(run(opts), allow_nan=False, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
