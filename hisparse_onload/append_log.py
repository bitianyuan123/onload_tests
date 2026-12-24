"""Fixed-capacity, single-writer private KV. The scheduler owns admission, reads and retirement."""

from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor, wait
from hashlib import sha256
import os
from time import perf_counter_ns, thread_time_ns

from .append_control import rounded
from .layout import RowLayout, Segment
from .ops import DrainError, _quarantined


class AppendRange:
    """A private address range, never an ObjectRef or a published prefix."""

    def __init__(self, pipeline, writer):
        import torch
        self.pipeline, self.writer = pipeline, writer
        self.size, self.committed, self.sealed = pipeline.capacity, 0, 0
        self.pending_ops = deque()
        self.quarantined = self.closed = self.failed = False
        self.scope = writer.store._source_scope
        self._whole = sha256() if pipeline.verify else None
        self._chunk = sha256() if pipeline.verify and pipeline.owner else None
        self._submitted = 0
        self._executor = None
        self.host = torch.empty(pipeline.stride, dtype=torch.uint8, device="cpu", pin_memory=pipeline.cuda)
        self.raw = memoryview(self.host.numpy()).toreadonly()
        self.device = torch.empty_like(self.host, device=pipeline.device) if pipeline.cuda else self.host
        start = perf_counter_ns()
        self.binding, self.generation = pipeline.provider.reserve(self.scope, self.size, pipeline.mode, self.host)
        c = pipeline.counts
        c.update(reserve_ns=perf_counter_ns()-start, reservations=1, control_calls=1,
                 local_live_bytes=pipeline.stride, remote_live_bytes=rounded(self.size))
        for name in ("local", "remote"):
            c[f"peak_{name}_bytes"] = max(c[f"peak_{name}_bytes"], c[f"{name}_live_bytes"])

    # The A-side retirement ledger contains only the history objects.
    payload_bytes = object_count = 0

    def check_owner(self, scope, tx):
        if (self.closed or self.failed or self.quarantined or self.pipeline.failed
                or self.writer.store is not scope or self.writer.pull is not tx
                or tx.append_provider is not self.pipeline.provider or self not in self.pipeline.live):
            raise PermissionError("foreign or inactive private append range")

    def items(self, step, layer, dst, slot):
        self.check_owner(self.writer.store, self.writer.pull)
        if not 0 <= step < self.committed or not 0 <= layer < self.pipeline.layers:
            raise IndexError("read beyond visible append prefix")
        return [(self, dst, src, target, [(step, slot)]) for src, target in self.pipeline.layouts[layer]]

    def read(self, spans, target, *, kind, stream):
        self.check_owner(self.writer.store, self.writer.pull)
        end = self.committed * self.pipeline.stride
        if not spans or any(i or src < 0 or n <= 0 or src+n > end for i, src, _, n in spans):
            raise PermissionError("append READ outside visible prefix")
        try:
            result, rails = self.binding.read(spans, target, kind=kind, stream=stream)
            if (result.nbytes != sum(n for _, _, _, n in spans) or result.wrs <= 0
                    or result.completions != result.wrs or sum(result.by_rail.values()) != result.nbytes):
                raise DrainError("inconsistent private READ completion")
            return result, rails
        except DrainError:
            self.quarantine()
            raise

    def quarantine(self):
        if not self.quarantined:
            self.quarantined = self.pipeline.failed = True
            self.pipeline.counts["quarantined"] += 1
            _quarantined.append(self)

    def verify(self, step, expected):
        p = self.pipeline
        if step+1 != self.committed or not p.verify:
            raise AssertionError("invalid append verification step")
        for layer, row in zip(range(p.layers), expected, strict=True):
            if self.raw[layer*p.row_bytes:(layer+1)*p.row_bytes] != row:
                raise AssertionError("append source differs from generated KV")

    def write(self, queued=None):
        p = self.pipeline
        start = perf_counter_ns()
        cpu = thread_time_ns()
        try:
            result = self.binding.writer.write([(0, self.committed*p.stride, p.stride)], generation=self.generation)
            if (result.nbytes != p.stride or result.wrs <= 0 or result.wrs != result.completions
                    or sum(result.by_rail.values()) != p.stride
                    or self.binding.writer.written_bytes != (self.committed+1)*p.stride):
                raise DrainError("inconsistent append WRITE completion")
        except DrainError:
            self.quarantine()
            raise
        metrics = dict(write_ns=perf_counter_ns()-start, write_cpu_ns=thread_time_ns()-cpu,
                       write_queue_ns=0 if queued is None else start-queued,
                       writes=1, written_bytes=p.stride, wrs=result.wrs, sges=result.sges,
                       posts=result.posts, completions=result.completions, inferred_cqes=result.inferred_cqes,
                       inferred_bytes=result.inferred_bytes, **result.timing)
        for i, rail in enumerate(self.binding.writer.rails):
            metrics[f"rail_{i}_bytes"] = result.by_rail.get(rail, 0)
        return metrics

    def publish(self):
        self.committed += 1
        if self._whole is not None:
            self._whole.update(self.raw)
        if self._chunk is not None:
            self._chunk.update(self.raw)
        if self.pipeline.owner and self.committed % self.pipeline.chunk_steps == 0:
            self._submit()

    def _seal(self, offset, size, queued):
        start = perf_counter_ns()
        digest, commit = self.pipeline.provider.seal(self.scope, self.generation, offset, size)
        return digest, dict(owner_commit_ns=commit, seal_queue_ns=start-queued, seal_exchange_ns=perf_counter_ns()-start)

    def reap(self, *, wait=False):
        while self.pending_ops and (wait or self.pending_ops[0][0].done()):
            future, end, expected = self.pending_ops.popleft()
            start = perf_counter_ns()
            try:
                digest, metrics = future.result()
                if expected is not None and digest != expected:
                    raise AssertionError("sealed owner bytes differ from source")
                self.pipeline.counts.update(metrics)
                self.pipeline.counts.update(sealed_bytes=end-self.sealed, seal_wait_ns=perf_counter_ns()-start)
                self.sealed = end
            except BaseException:
                self.failed = True
                raise
            if wait:
                break

    def _submit(self):
        p = self.pipeline
        end = self.committed*p.stride
        if end == self._submitted:
            return
        if len(self.pending_ops) >= p.depth:
            p.counts["backpressure_events"] += 1
            self.reap(wait=True)
        if self._executor is None:
            self._executor = ThreadPoolExecutor(1, thread_name_prefix="kv-seal")
        future = self._executor.submit(self._seal, self._submitted, end-self._submitted, perf_counter_ns())
        self.pending_ops.append((future, end, self._chunk.hexdigest() if self._chunk else None))
        if self._chunk:
            self._chunk = sha256()
        self._submitted = end
        p.counts.update(seal_calls=1, control_calls=1)
        p.counts["peak_pending"] = max(p.counts["peak_pending"], len(self.pending_ops))

    def retire(self):
        if self.closed:
            return
        p = self.pipeline
        start = perf_counter_ns()
        self.closed = True
        failure = None
        if p.owner and not (p.failed or self.failed or self.quarantined):
            try:
                self._submit()
            except BaseException as exc:
                failure = exc
        while self.pending_ops:
            try:
                self.reap(wait=True)
            except BaseException as exc:
                failure = failure or exc
        if self._executor:
            self._executor.shutdown()
        if self.quarantined:
            raise DrainError("append window retained after uncertain DMA")
        length = self.committed*p.stride
        abort = p.failed or self.failed or failure is not None
        try:
            if p.provider.hardware:
                queue = self.binding.writer.stats()
                p.counts.update({"queue_" + k: queue.get(k, 0) for k in (
                    "post_calls", "chain_calls", "posted_wrs", "posted_sges", "poll_calls",
                    "empty_polls", "completion_batches", "completion_events", "activity_waits")})
            self.binding.close()
            digest = p.provider.release(self.scope, self.generation, length, verify=p.verify, abort=abort)
        except BaseException as exc:
            self.quarantine()
            raise DrainError("append retirement not confirmed") from exc
        p.counts.update(releases=1, control_calls=1, local_live_bytes=-p.stride,
                        remote_live_bytes=-rounded(self.size), drain_ns=perf_counter_ns()-start)
        p.live.remove(self)
        if failure is not None:
            raise failure
        if p.verify:
            if digest != self._whole.hexdigest():
                raise AssertionError("owner prefix differs from generated KV")
            p.counts["verified_bytes"] += length


class AppendWriter:
    def __init__(self, transfer, options, *, layers, parts, row_bytes, hot_rows, device, verify, steps):
        import torch
        self.mode = os.environ["HISPARSE_APPEND_MODE"]
        self.owner = self.mode == "owner"
        self.workers = int(os.getenv("HISPARSE_APPEND_WORKERS", "1"))
        self.chunk_steps = int(os.getenv("HISPARSE_APPEND_CHUNK_STEPS", "64"))
        self.depth = int(os.getenv("HISPARSE_APPEND_DEPTH", "2"))
        self.provider = getattr(transfer.pull, "append_provider", None)
        self.cuda = device.type == "cuda"
        if (self.workers not in (1, 2, 4, 8) or self.provider is None or self.mode not in ("owner", "private") or not 1 <= self.depth <= 32
                or not 1 <= self.chunk_steps <= 4096 or not transfer.pull_foreground or transfer.store.durable
                or not transfer.store._private_data_receipts or options.layers != layers or steps < 1
                or not row_bytes or row_bytes % parts or self.cuda != self.provider.hardware):
            raise ValueError("expected volatile joined private READ with a compatible append provider")
        self.transfer, self.device, self.verify = transfer, device, verify
        self._initial = self.provider.control_snapshot()
        self.steps, self.layers, self.row_bytes = steps, layers, row_bytes
        self.stride = layers*row_bytes
        self.capacity, self.budget = steps*self.stride, options.budget
        self.event = torch.cuda.Event() if self.cuda else None
        shard = row_bytes//parts
        self.layouts = [[(RowLayout(steps, self.capacity, (Segment(l*row_bytes+i*shard, self.stride, shard),)),
                          RowLayout(hot_rows, hot_rows*row_bytes, (Segment(i*shard, row_bytes, shard),)))
                         for i in range(parts)] for l in range(layers)]
        self.live, self.failed, self.closed = set(), False, False
        self._pool = ThreadPoolExecutor(self.workers, thread_name_prefix="kv-issue") if self.workers > 1 else None
        self.counts = Counter(step_rpcs=0, verified_bytes=0, seal_calls=0, sealed_bytes=0, quarantined=0,
                              local_live_bytes=0, remote_live_bytes=0)
        self.cancel()

    def journal(self, writer):
        if (self.closed or self.failed or self.transfer.pull is not writer.pull
                or self.transfer._lock is not writer._lock or not writer.store._fresh_writer
                or self.counts["local_live_bytes"] + self.stride > self.budget):
            raise BufferError("closed writer, foreign scope or exhausted pinned budget")
        journal = AppendRange(self, writer)
        self.live.add(journal)
        return journal

    def append(self, layer, rows, *, detail=None):
        try:
            self._append(layer, rows)
        except BaseException:
            self.failed = True
            raise
        return 0

    def _append(self, layer, rows):
        import torch
        start = perf_counter_ns()
        batch = tuple((j, step) for j, step, _ in rows)
        if (self.closed or self.failed or not batch or self._next != layer
                or (layer and self._batch != batch) or len(set(j for j, _ in batch)) != len(batch)):
            raise ValueError("invalid append cohort or layer order")
        if not layer:
            for j, step in batch:
                if j not in self.live or j.committed != step or not 0 <= step < self.steps:
                    raise ValueError("non-monotonic or out-of-capacity append")
                j.reap()
            self._batch = batch
        lo = layer*self.row_bytes
        for j, _, source in rows:
            if (not source.is_contiguous() or source.device != j.device.device or source.nbytes != self.row_bytes):
                raise ValueError("invalid private KV row")
            j.device[lo:lo+self.row_bytes].copy_(source.view(torch.uint8).view(-1), non_blocking=True)
        self._next += 1
        self.counts["pack_ns"] += perf_counter_ns()-start
        if self._next < self.layers:
            return
        if self.cuda:
            start = perf_counter_ns()
            try:
                for j, _ in batch:
                    j.host.copy_(j.device, non_blocking=True)
                self.event.record(torch.cuda.current_stream(self.device))
                self.counts.update(d2h_calls=len(batch), d2h_submit_ns=perf_counter_ns()-start)
                start = perf_counter_ns()
                self.event.synchronize()
            except BaseException as exc:
                for j, _ in batch:
                    j.quarantine()
                raise DrainError("append D2H drain unknown") from exc
            self.counts["d2h_wait_ns"] += perf_counter_ns()-start
        start = perf_counter_ns()
        if self._pool is not None and len(batch) > 1:
            futures = []
            try:
                for j, _ in batch:
                    futures.append(self._pool.submit(j.write, perf_counter_ns()))
            finally:
                wait(futures)
            for future in futures:
                self.counts.update(future.result())
            self.counts["parallel_batches"] += 1
        else:
            for j, _ in batch:
                self.counts.update(j.write())
        self.counts["write_wall_ns"] += perf_counter_ns()-start
        for j, _ in batch:
            j.publish()
        self.counts["batches"] += 1
        self.cancel()

    def cancel(self):
        self._next, self._batch = 0, ()

    def close(self):
        self.closed = True
        if self._pool:
            self._pool.shutdown()
        self.cancel()

    def stats(self):
        observed = self.provider.control_snapshot()
        observed.subtract(self._initial)
        if (observed["reserve"] != self.counts["reservations"] or observed["release"] != self.counts["releases"]
                or observed["seal"] != self.counts["seal_calls"] or any(n < 0 for n in observed.values())):
            raise ValueError("provider control counters do not match the private append lifecycle")
        extra = sum(v for k, v in observed.items() if k not in ("reserve", "release", "seal"))
        return dict(self.counts, mode=self.mode, hardware=self.provider.hardware,
                    step_rpcs=extra, provider_rpc_audited=int("external" in observed),
                    chunk_steps=self.chunk_steps, depth=self.depth, workers=self.workers)
