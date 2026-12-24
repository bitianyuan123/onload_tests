"""Open-loop synthetic requests with per-layer row residency and measured token times."""
import hashlib
import math
import random
import struct
import time
from collections import Counter, OrderedDict, deque
from contextlib import ExitStack
from dataclasses import dataclass


@dataclass(frozen=True)
class ReplaySpec:
    requests: int = 4
    steps: int = 4
    layers: int = 2
    context_rows: int = 128
    topk: int = 8
    hot_rows: int = 16
    pattern: str = "uniform"
    miss_count: int | None = None
    repeats: int = 0
    arrival_interval_ms: float = 0.0
    seed: int = 32
    locality_rows: int | None = None
    hotspot_fraction: float = 0.8
    arrival_offsets_ms: tuple[float, ...] | None = None

    def __post_init__(self):
        for name in ("requests", "steps", "layers", "context_rows", "topk", "hot_rows"):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if type(self.repeats) is not int or not 0 <= self.repeats < self.topk:
            raise ValueError("repeats must be in [0, topk)")
        if type(self.seed) is not int:
            raise ValueError("seed must be an integer")
        if self.hot_rows > self.context_rows or (self.pattern != "recorded" and self.unique > self.hot_rows):
            raise ValueError("unique top-k rows must fit hot_rows and hot_rows must fit the context")
        if self.pattern not in ("uniform", "hotspot", "window", "controlled", "recorded"):
            raise ValueError("unknown selection pattern")
        if self.pattern == "controlled":
            if type(self.miss_count) is not int or not 0 <= self.miss_count <= self.unique:
                raise ValueError("controlled selection requires miss_count in [0, unique top-k]")
            occupied_before_final_step = min(self.hot_rows, self.unique + self.miss_count * (self.steps - 2))
            if self.steps > 1 and self.miss_count > self.context_rows - occupied_before_final_step:
                raise ValueError("insufficient cold rows for the requested misses across all steps")
        elif self.miss_count is not None:
            raise ValueError("miss_count applies only to the controlled pattern")
        if self.locality_rows is not None and (
            type(self.locality_rows) is not int or not self.unique <= self.locality_rows <= self.context_rows
        ):
            raise ValueError("locality_rows must fit the unique selection and context")
        if not 0 <= self.hotspot_fraction <= 1:
            raise ValueError("hotspot_fraction must be in [0, 1]")
        if not math.isfinite(self.arrival_interval_ms) or self.arrival_interval_ms < 0:
            raise ValueError("arrival_interval_ms must be finite and nonnegative")
        if self.arrival_offsets_ms is not None:
            offsets = self.arrival_offsets_ms
            if self.arrival_interval_ms or len(offsets) != self.requests:
                raise ValueError("specify one arrival offset per request or use arrival_interval_ms")
            if any(not math.isfinite(v) or v < 0 for v in offsets) or any(
                later < earlier for earlier, later in zip(offsets, offsets[1:])
            ):
                raise ValueError("arrival_offsets_ms must be finite, nonnegative and nondecreasing")

    @property
    def unique(self):
        return self.topk - self.repeats


@dataclass(frozen=True)
class Selection:
    request_id: int
    step: int
    rows: tuple[int, ...]
    slots: tuple[int, ...]
    misses: tuple[tuple[int, int], ...]


def _outside(rng, n, occupied, count):
    if not count:
        return []
    free_count = n - len(occupied)
    if not occupied:
        return rng.sample(range(n), count)
    if free_count >= n // 2 and count * 4 <= free_count:
        selected = set()
        result = []
        while len(result) < count:
            row = rng.randrange(n)
            if row not in selected and row not in occupied:
                result.append(row)
                selected.add(row)
        return result
    return rng.sample([row for row in range(n) if row not in occupied], count)


class _LayerCache:
    def __init__(self, spec, rid, layer):
        self.resident = OrderedDict()
        self.rng = random.Random(f"{spec.seed}:{rid}:{layer}")

    def select(self, spec, rid, step, recorded=None, *, growing=False):
        rng = self.rng
        n, unique = spec.context_rows + (step if growing else 0), spec.unique
        locality = spec.locality_rows or max(unique, n // 16)
        if recorded is not None:
            rows = [int(row) for row in recorded]
            if any(row < 0 or row >= n for row in rows) or len(set(rows)) > spec.hot_rows:
                raise ValueError("recorded selection exceeds context or hot cache capacity")
        elif spec.pattern == "controlled":
            cold = spec.miss_count if self.resident else unique
            rows = rng.sample(list(self.resident), unique - cold) if unique > cold else []
            rows.extend(_outside(rng, n, self.resident, cold))
            rng.shuffle(rows)
        elif spec.pattern == "window":
            start = n - locality if growing else (n - locality + step) % n
            rows = [(start + offset) % n for offset in rng.sample(range(locality), unique)]
        elif spec.pattern == "hotspot":
            hot = sum(rng.random() < spec.hotspot_fraction for _ in range(unique))
            hot = max(unique - (n - locality), min(hot, locality))
            rows = rng.sample(range(locality), hot) + rng.sample(range(locality, n), unique - hot)
            rng.shuffle(rows)
        else:
            rows = rng.sample(range(n), unique)
        if spec.repeats and recorded is None:
            rows += rng.choices(rows, k=spec.repeats)
            rng.shuffle(rows)

        # Pin every hit in this selection before assigning LRU victims to misses.
        allocated = len(self.resident)
        unique_rows = dict.fromkeys(rows)
        slots = {row: self.resident.pop(row) for row in unique_rows if row in self.resident}
        misses = []
        for row in unique_rows:
            if row not in slots:
                if allocated < spec.hot_rows:
                    slot = allocated
                    allocated += 1
                else:
                    _, slot = self.resident.popitem(last=False)
                slots[row] = slot
                misses.append((row, slot))
        for row in rows:
            self.resident[row] = slots[row]
            self.resident.move_to_end(row)
        return Selection(rid, step, tuple(rows), tuple(slots[row] for row in rows), tuple(misses))


def _quantiles(values):
    if not values:
        return None
    values = sorted(values)
    result = {}
    for p in (50, 95, 99):
        index = (len(values) - 1) * p / 100
        lo = int(index)
        result[f"p{p}"] = values[lo] + (values[math.ceil(index)] - values[lo]) * (index - lo)
    return result


def miss_batch_layer_latency(data):
    groups = data.get("batch_layer_onload_ns")
    if groups is None:
        return None
    total = 0
    for name in ("with_misses", "all_hits"):
        n, quantiles = groups[name]["samples"], groups[name]["quantiles"]
        if type(n) is not int or n < 0 or (n == 0) != (quantiles is None):
            raise ValueError("invalid batch-layer latency samples")
        if n:
            values = [quantiles[f"p{p}"] for p in (50, 95, 99)]
            if not all(type(v) in (float, int) and math.isfinite(v) and v >= 0 for v in values) or values != sorted(values):
                raise ValueError("invalid batch-layer latency quantiles")
        total += n
    miss = groups["with_misses"]
    if total != data["attention_batches"] or bool(miss["samples"]) != bool(data["miss_rows"]):
        raise ValueError("batch-layer latency counts disagree with the executed work")
    return {"samples": miss["samples"], "p99_ms": miss["quantiles"]["p99"] / 1e6 if miss["samples"] else None}


def request_latency_samples(rows, workload):
    requests, steps = workload["requests"], workload["steps"]
    if min(requests, steps) < 1 or len(rows) != requests or {r["request_id"] for r in rows} != set(range(requests)):
        raise ValueError("incomplete request samples")

    def timestamp(value):
        return type(value) in (int, float) and math.isfinite(value) and value >= 0

    samples = {"ttft_proxy_ms": [], "tpot_ms": [], "itl_ms": [], "request_latency_ms": []}
    for row in rows:
        tokens, arrival = row["token_ms"], row["arrival_ms"]
        if len(tokens) != steps or not timestamp(arrival) or not all(map(timestamp, tokens)):
            raise ValueError("incomplete token samples")
        gaps = [b - a for a, b in zip(tokens, tokens[1:])]
        if tokens[0] < arrival or any(t < 0 for t in gaps):
            raise ValueError("invalid token chronology")
        samples["ttft_proxy_ms"].append(tokens[0] - arrival)
        samples["request_latency_ms"].append(tokens[-1] - arrival)
        samples["itl_ms"].extend(gaps)
        if gaps:
            samples["tpot_ms"].append((tokens[-1] - tokens[0]) / len(gaps))
    return samples


def _traced_layer(emit, clock_ns, run_start, layer, batch, records, plan, backend):
    requests = [{"request_id": rid, "step": len(records[rid]["tokens"]), "miss_rows": None} for rid in batch]
    frame = dict(clock="monotonic_ns", run_start_ns=run_start, start_ns=clock_ns(), layer=layer)
    emit(dict(frame, event="layer_start", requests=requests))
    detail = dict(phase="planning", planning_ns=None, onload_ns=None, attention_ns=None, verification_ns=None,
                  issued_shards=None, selected_onload_bytes=None)
    try:
        planning_start = clock_ns()
        selections = plan(layer, batch)
        detail["planning_ns"] = clock_ns() - planning_start
        requests = [{"request_id": s.request_id, "step": s.step, "miss_rows": len(s.misses)} for s in selections]
        detail["phase"] = "backend"
        run_with_timing = getattr(backend, "layer_with_diagnostics", None)
        if run_with_timing is None:
            backend.layer(layer, selections)
        else:
            run_with_timing(layer, selections, detail)
    except BaseException as error:
        try:
            emit(dict(frame, **detail, requests=requests, event="layer_end", status="error",
                      error_type=type(error).__name__, end_ns=clock_ns()))
        except Exception as sink_error:
            raise error from sink_error
        raise
    detail["phase"] = "complete"
    emit(dict(frame, **detail, requests=requests, event="layer_end", status="ok", end_ns=clock_ns()))


class _DecodeWindows:
    """Time each issued batch once, even when several requests share its timestamp."""

    def __init__(self, backend):
        self.warmup = getattr(backend, "warmup_steps", 0)
        self.measure_cpu = getattr(backend, "measure_cpu", False)
        self.cpu = self.warm_cpu = self.tokens = 0
        self.durations = []
        self.previous = None
        self.intervals = {"same_batch": [], "rotated": [], "admit_or_release": []}
        self.issued = Counter()

    def record(self, batch, records, epoch, start, end, process_ns):
        self.cpu += process_ns
        if self.warmup and any(len(records[rid]["tokens"]) < self.warmup for rid in batch):
            self.previous = None
            return
        self.tokens += len(batch)
        self.warm_cpu += process_ns
        self.durations.append(end - start)
        if self.previous is not None:
            members, previous_epoch, previous_end = self.previous
            if epoch != previous_epoch:
                group = "admit_or_release"
            else:
                group = "same_batch" if members == batch else "rotated"
            self.intervals[group].append(end - previous_end)
            self.issued[group] += len(batch)
        self.previous = batch, epoch, end

    @staticmethod
    def _summary(values, tokens):
        elapsed = sum(values)
        summary = dict(samples=len(values), tokens=tokens, elapsed_ns=elapsed,
                       tokens_per_s=tokens * 1e9 / elapsed if elapsed else None)
        for label, ns in (_quantiles(values) or {}).items():
            if label != "p99" or len(values) >= 256:
                summary[label + "_ms"] = ns / 1e6
        return summary

    def finish(self, layers):
        groups = {key: self._summary(values, self.issued[key]) for key, values in self.intervals.items()}
        groups["stable"] = self._summary(self.intervals["same_batch"] + self.intervals["rotated"],
                                         self.issued["same_batch"] + self.issued["rotated"])
        active = self._summary(self.durations, self.tokens)
        result = dict(schema=1, warmup_steps=self.warmup, batches=len(self.durations),
                      batch_layers=len(self.durations) * layers, tokens=self.tokens,
                      active_ns=active["elapsed_ns"], active_tokens_per_s=active["tokens_per_s"],
                      active_batch_ms={k[:-3]: v for k, v in active.items() if k.endswith("_ms")}, intervals=groups)
        if self.measure_cpu:
            result["process_cpu_ns"] = self.warm_cpu
        return result


def run_replay(spec, backend, *, max_active, batch_size, row_trace=None, layer_trace=None,
               clock_ns=time.monotonic_ns, sleep=time.sleep):
    """Call layer_trace(record) synchronously for diagnostic runs. Layer timing spans the whole batch."""
    if any(type(value) is not int or value <= 0 for value in (max_active, batch_size)):
        raise ValueError("max_active and batch_size must be positive integers")
    if spec.pattern == "recorded":
        shape = (spec.requests, spec.steps, spec.layers, spec.topk)
        if (row_trace is None or tuple(row_trace.shape) != shape or row_trace.dtype.kind not in "iu"):
            raise ValueError(f"recorded row trace must be an integer array of shape {shape}")
    elif row_trace is not None:
        raise ValueError("row_trace requires the recorded pattern")
    offsets = spec.arrival_offsets_ms
    arrivals = [round((offsets[i] if offsets is not None else i * spec.arrival_interval_ms) * 1e6)
                for i in range(spec.requests)]
    hashes = [hashlib.sha256(struct.pack("<QQ", rid, offset)) for rid, offset in enumerate(arrivals)]
    row_vector = struct.Struct(f"<{spec.topk}Q")
    records = []
    per_step = [Counter() for _ in range(spec.steps)]
    active = {}
    ready = deque()
    next_rid = peak_active = peak_batch = decode_ns = 0
    batches = Counter()
    residency_epoch = 0
    residency_itls = {"unchanged": [], "admit_or_release": []}
    schedule = hashlib.sha256()
    windows = _DecodeWindows(backend)
    start = clock_ns()
    lifecycle = getattr(backend, "lifecycle", None)
    if lifecycle is not None:
        lifecycle.configure(spec, max_active, batch_size, backend, clock_ns)

    def elapsed():
        return clock_ns() - start

    growing = bool(getattr(backend, "decode_steps", 0))

    def plan(layer, batch):
        selections = []
        for rid in batch:
            step = len(records[rid]["tokens"])
            source = None if row_trace is None else row_trace[rid, step, layer]
            choice = active[rid][layer].select(spec, rid, step, source, growing=growing)
            selections.append(choice)
            per_step[step][len(choice.misses)] += 1
            hashes[rid].update(row_vector.pack(*choice.rows))
        return selections

    try:
        while next_rid < spec.requests or ready:
            while (len(active) < max_active and next_rid < spec.requests
                   and arrivals[next_rid] <= elapsed()):
                rid = next_rid
                if lifecycle is not None:
                    lifecycle.before_admission(len(active))
                admitted = elapsed()
                backend.admit(rid)
                backing_ready = None if lifecycle and rid in lifecycle.pending else elapsed()
                residency_epoch += 1
                active[rid] = [_LayerCache(spec, rid, layer) for layer in range(spec.layers)]
                records.append(dict(arrival=arrivals[rid], admit=admitted, backing_ready=backing_ready, tokens=[]))
                ready.append(rid)
                next_rid += 1
            peak_active = max(peak_active, len(active))
            if not ready:
                sleep(max(0, arrivals[next_rid] - elapsed()) / 1e9)
                continue

            batch = [ready.popleft() for _ in range(min(len(ready), batch_size))]
            schedule.update(struct.pack(f"<{1 + len(batch)}Q", len(batch), *batch))
            peak_batch = max(peak_batch, len(batch))
            batches[len(batch)] += 1
            if lifecycle and lifecycle.pending:
                for rid in batch:
                    if rid in lifecycle.pending:
                        records[rid]["backing_ready"] = lifecycle.history_ready(rid) - start
            targets = getattr(backend, "gpu_targets", None)
            if getattr(targets, "deferred_prepare", False) is True:
                targets.prepare_after_admission()
            cpu_start = time.process_time_ns() if windows.measure_cpu else 0
            sweep_start = elapsed()
            for layer in range(spec.layers):
                if layer_trace is None:
                    backend.layer(layer, plan(layer, batch))
                else:
                    _traced_layer(layer_trace, clock_ns, start, layer, batch, records, plan, backend)
            issued = elapsed()
            cpu_ns = time.process_time_ns() - cpu_start if windows.measure_cpu else 0
            windows.record(batch, records, residency_epoch, sweep_start, issued, cpu_ns)
            decode_ns += issued - sweep_start
            if lifecycle and (lifecycle.pending or lifecycle.retiring):
                lifecycle.sweeps.append((start + sweep_start, start + issued))
            issued_epoch = residency_epoch
            for rid in batch:
                record = records[rid]
                if record["tokens"]:
                    cohort = "unchanged" if issued_epoch == record["last_epoch"] else "admit_or_release"
                    residency_itls[cohort].append((issued - record["tokens"][-1]) / 1e6)
                record["last_epoch"] = issued_epoch
                record["tokens"].append(issued)
                if len(record["tokens"]) == spec.steps:
                    del active[rid]
                    backend.release(rid)
                    residency_epoch += 1
                else:
                    ready.append(rid)
    finally:
        with ExitStack() as cleanup:
            if lifecycle is not None:
                cleanup.callback(lifecycle.drain)
            for rid in active:
                cleanup.callback(backend.release, rid)
    wall_s = elapsed() / 1e9
    per_request = []
    all_itl = []
    for rid, record in enumerate(records):
        arrival, admit, backing = (record[name] / 1e6 for name in ("arrival", "admit", "backing_ready"))
        tokens = [stamp / 1e6 for stamp in record["tokens"]]
        first, last = tokens[0], tokens[-1]
        itl = [b - a for a, b in zip(tokens, tokens[1:])]
        all_itl.extend(itl)
        per_request.append(dict(request_id=rid, arrival_ms=arrival, admit_ms=admit, history_ready_ms=backing,
                                first_ms=first, complete_ms=last, token_ms=tokens, itl_ms=itl,
                                queue_ms=admit - arrival, history_setup_ms=backing - admit,
                                admit_to_first_ms=first - admit, ttft_proxy_ms=first - arrival,
                                tpot_ms=(last - first) / len(itl) if itl else None,
                                request_latency_ms=last - arrival))
    metrics = {key: _quantiles([r[key] for r in per_request if r[key] is not None])
               for key in ("queue_ms", "history_setup_ms", "admit_to_first_ms", "ttft_proxy_ms",
                           "tpot_ms", "request_latency_ms")}
    total_tokens = spec.requests * spec.steps
    trace = hashlib.sha256(struct.pack("<QQQQQ", spec.requests, spec.layers, spec.steps, spec.context_rows, spec.topk))
    for digest in hashes:
        trace.update(digest.digest())
    decode_s = decode_ns / 1e9
    metrics["steady_decode"] = windows.finish(spec.layers)
    if windows.measure_cpu:
        metrics["decode_active_process_cpu_ns"] = windows.cpu
    if layer_trace is not None:
        metrics["run_start_ns"] = start
    cohort_itl = {name: {"samples": len(values), "quantiles_ms": _quantiles(values)}
                  for name, values in residency_itls.items()}
    return dict(**metrics, itl_ms=_quantiles(all_itl), itl_by_residency=cohort_itl, per_request=per_request,
                observed_peak_active=peak_active, peak_batch=peak_batch, batches_by_size=dict(batches),
                trace_id=trace.hexdigest(), batch_schedule_id=schedule.hexdigest(), wall_s=wall_s, decode_active_s=decode_s,
                decode_active_tokens_per_s=total_tokens / decode_s if decode_s else None, completed_requests=spec.requests,
                generated_tokens=total_tokens, tokens_per_s=total_tokens / wall_s if wall_s else None,
                requests_per_s=spec.requests / wall_s if wall_s else None,
                miss_histogram_by_step=[dict(hist) for hist in per_step])
