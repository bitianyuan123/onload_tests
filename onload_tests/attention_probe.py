"""Isolate replay attention using synthetic history in one process without an SDK."""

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
        self.gap = None if gap_ms is None else round(gap_ms * 1e6)
        self.period = round(period_ms * 1e6)
        self.tolerance = round(tolerance_ms * 1e6)
        self.count = 0
        self.first = self.first_end = self.last_end = None
        self.starts, self.ends = array("Q"), array("Q")
        self.examples = []
        self.worst = None

    def add(self, start, layer, times):
        wall = times["wall_ns"]
        if self.worst is None or wall > self.worst["wall_ns"]:
            self.worst = dict(start_ns=start, layer=layer, **times)
        if wall <= self.threshold:
            if self.gap is None:
                self.last_end = None
            return
        self.count += 1
        if self.last_end is None or (self.gap is not None and start - self.last_end > self.gap):
            if self.first is not None:
                self.starts.append(start - self.first)
                self.ends.append(start + wall - self.first_end)
            self.first = start
            self.first_end = start + wall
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
        intervals = self.ends if self.gap is None else self.starts
        return dict(slow_layers=self.count, clusters=len(intervals) + int(self.count > 0),
                    grouping="consecutive_first_end" if self.gap is None else "gap_first_start",
                    cluster_start_delta_ns=_summary(self.starts), cluster_first_end_delta_ns=_summary(self.ends),
                    intervals_250_300ms=sum(250_000_000 <= t <= 300_000_000 for t in intervals),
                    intervals_within_tolerance=sum(abs(t - self.period) <= self.tolerance for t in intervals),
                    first_clusters=self.examples, worst=self.worst)


class Probe:
    def __init__(self, options, source):
        self.source = source
        self.gather_only = options.operation == "gather"
        self.paged = options.layout == "hbm"
        self.device = torch.device(options.device)
        self.stream = torch.cuda.current_stream() if self.device.type == "cuda" else None
        self.events = [[torch.cuda.Event(enable_timing=True) for _ in range(4)]
                       for _ in range(options.fence_layers)] if options.events else []
        self.graphs = []
        self.samples = defaultdict(lambda: array("Q"))
        self.groups = array("Q")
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
            history = torch.stack([shape.values(rid, layer, range(n)) for rid in range(options.batch)])
            expected = torch.stack([shape.values(rid, layer, rows) for rid, rows in enumerate(self.rows)])
            if self.paged:
                history = history.unflatten(1, (-1, shape.page_rows))
            self.inputs.append((history.to(self.device).unbind(0), expected.to(self.device), expected))

    def _issue(self, layer, events):
        source, direct, _ = self.inputs[layer]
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
        result = None if self.gather_only else _attention(selected, self.device_query)
        return indexed, gathered, selected, result

    def prepare(self, options):
        if options.graph:
            side = torch.cuda.Stream(device=self.device)
            side.wait_stream(self.stream)
            with torch.cuda.stream(side):
                for _ in range(3):
                    for layer in range(4):
                        self._issue(layer, None)
            side.synchronize()
            for layer in range(4):
                graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(graph, stream=side):
                    _, _, selected, output = self._issue(layer, None)
                self.graphs.append((graph, selected, output))
            self.stream.wait_stream(side)
        for step in range(options.warmup):
            for layer in range(4):
                self.layer(layer, slot=layer % options.fence_layers, drain=True, check=step == 0)

    def layer(self, layer, *, slot, drain, check=False):
        events = self.events[slot] if self.events else None
        cpu = thread_time_ns()
        start = perf_counter_ns()
        if events:
            events[0].record(self.stream)
        if self.graphs:
            graph, selected, result = self.graphs[layer]
            graph.replay()
        else:
            indexed, gathered, selected, result = self._issue(layer, events)
        if events:
            events[3].record(self.stream)
        submitted = perf_counter_ns()
        if drain and self.stream is not None:
            self.stream.synchronize()
        finished = perf_counter_ns()
        times = dict(wall_ns=finished - start, main_cpu_ns=thread_time_ns() - cpu,
                     stream_wait_ns=finished - submitted if drain and self.stream is not None else 0)
        if self.graphs:
            times["graph_submit_ns"] = submitted - start
        else:
            times.update(index_ns=indexed - start, gather_ns=gathered - indexed, compute_submit_ns=submitted - gathered)
        if check:
            expected = self.inputs[layer][2]
            torch.testing.assert_close(selected.cpu(), expected, rtol=0, atol=0)
            if not self.gather_only:
                torch.testing.assert_close(result.cpu(), _attention(expected, self.query), rtol=2e-5, atol=2e-5)
        return start, times

    def collect(self, group):
        first, last = group[0], group[-1]
        self.groups.append(last[0] + last[1]["wall_ns"] - first[0])
        for i, (_, times) in enumerate(group):
            if self.events:
                events = self.events[i]
                if self.graphs:
                    times["event_graph_ns"] = round(events[0].elapsed_time(events[3]) * 1e6)
                else:
                    for j, name in enumerate(("event_index_ns", "event_gather_ns", "event_compute_ns")):
                        times[name] = round(events[j].elapsed_time(events[j + 1]) * 1e6)
            for name, value in times.items():
                self.samples[name].append(value)

    def summary(self):
        return dict(source=self.source, verified_batches=4, group_wall_ns=_summary(self.groups),
                    layers_per_active_second=len(self.samples["wall_ns"]) * 1e9 / max(sum(self.groups), 1),
                    durations={key: _summary(v) for key, v in self.samples.items()})


@torch.inference_mode()
def run(options):
    sources = [options.source]
    if options.source == "all":
        sources = ["host", "device"]
        if options.device == "cuda":
            sources.insert(1, "pinned")
        if options.operation != "gather":
            sources.append("selected")
    probes = [Probe(options, source) for source in sources]
    for probe in probes:
        probe.prepare(options)
    tails = Tails(options.threshold_ms, options.cluster_gap_ms, options.period_ms, options.tolerance_ms)
    steps = turn = 0
    start = previous = perf_counter_ns()
    while True:
        chunk = min(options.interleave_steps, options.steps - steps) if options.steps else options.interleave_steps
        if not options.steps and options.gap_us:
            gap = len(probes) * (4 // options.fence_layers) * options.gap_us * 1000
            remaining = start + round(options.seconds * 1e9) - perf_counter_ns()
            chunk = min(chunk, max(1, remaining // gap))
        for probe in probes[turn:] + probes[:turn]:
            for _ in range(chunk):
                for first in range(0, 4, options.fence_layers):
                    if options.gap_us:
                        sleep(options.gap_us / 1e6)
                    group = []
                    for slot in range(options.fence_layers):
                        entered, times = probe.layer(first + slot, slot=slot, drain=slot + 1 == options.fence_layers)
                        times["between_layers_ns"] = entered - previous
                        previous = entered + times["wall_ns"]
                        group.append((entered, times))
                    probe.collect(group)
                    if options.fence_layers == 1:
                        tails.add(entered - start, first, dict(times, source=probe.source))
        turn = (turn + 1) % len(probes)
        steps += chunk
        elapsed = perf_counter_ns() - start
        if (options.steps and steps >= options.steps) or (not options.steps and elapsed >= options.seconds * 1e9):
            break
    result = dict(status="DIAGNOSTIC", synthetic=True, config=vars(options), steps=steps, elapsed_ns=elapsed,
                  layers=4, heads=2, head_dim=32, dtype="float16", topk=8,
                  tails=tails.summary() if options.fence_layers == 1 else None,
                  timing="per_layer" if options.fence_layers == 1 else "submission_and_group_fence")
    if len(probes) == 1:
        result.update(probes[0].summary())
    else:
        result["cases"] = [probe.summary() for probe in probes]
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=("host", "pinned", "device", "selected", "all"), required=True,
                        help="index source, preselected KV, or rotate all applicable sources within one process")
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cuda")
    parser.add_argument("--layout", choices=("hot", "hbm"), default="hot")
    parser.add_argument("--operation", choices=("full", "gather"), default="full")
    parser.add_argument("--graph", action="store_true", help="capture fixed CUDA inputs and replay one graph per layer")
    parser.add_argument("--interleave-steps", type=int, default=4, help="four-layer sweeps per source before rotating")
    parser.add_argument("--fence-layers", type=int, choices=(1, 2, 4), default=1)
    parser.add_argument("--events", action="store_true", help="separate diagnostic run with CUDA stream events")
    parser.add_argument("--batch", type=int, default=4)
    parser.add_argument("--warmup", type=int, default=32)
    parser.add_argument("--gap-us", type=int, default=0, help="optional pacing before each measured group")
    duration = parser.add_mutually_exclusive_group()
    duration.add_argument("--seconds", type=float, default=8)
    duration.add_argument("--steps", type=int, help="four-layer sweeps per source")
    parser.add_argument("--threshold-ms", type=float, default=10)
    parser.add_argument("--cluster-gap-ms", type=float, help="use legacy gap-based grouping instead of consecutive layers")
    parser.add_argument("--period-ms", type=float, default=270)
    parser.add_argument("--tolerance-ms", type=float, default=15)
    opts = parser.parse_args(argv)
    if (not 1 <= opts.batch <= 64 or not 1 <= opts.warmup <= 1000 or not 0 <= opts.gap_us <= 1_000_000
            or not 1 <= opts.interleave_steps <= 1000 or not 0 < opts.seconds <= 120
            or (opts.steps is not None and not 1 <= opts.steps <= 100_000)
            or (opts.cluster_gap_ms is not None and not 0 < opts.cluster_gap_ms <= 1_000)
            or not all(math.isfinite(v) and v > 0 for v in (opts.threshold_ms, opts.period_ms, opts.tolerance_ms))
            or opts.tolerance_ms >= opts.period_ms):
        parser.error("invalid probe size, duration or cluster parameters")
    if opts.device == "cpu" and (opts.events or opts.source == "pinned" or opts.graph):
        parser.error("CUDA events, graphs and pinned index transfers require a CUDA device")
    if opts.graph and opts.source not in ("device", "selected"):
        parser.error("graph replay requires device-resident or preselected inputs")
    if opts.operation == "gather" and opts.source == "selected":
        parser.error("preselected inputs have no gather to measure")
    if opts.device == "cuda" and not torch.cuda.is_available():
        print('{"status":"BLOCKED","reason":"CUDA unavailable"}')
        return 77
    print(json.dumps(run(opts), allow_nan=False, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
