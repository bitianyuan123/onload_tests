"""Append-only private KV rows. A successful step is the reader visibility boundary."""

from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from hashlib import sha256
import os
from time import perf_counter_ns, thread_time_ns

from .async_seal import _abort_group, _commit_group
from .layout import RowLayout, Segment
from .ops import DrainError, _quarantined


@dataclass(frozen=True, slots=True)
class DeltaOptions:
    layers: int
    depth: int = 2
    budget: int = 4 << 20
    nx_workers: int = 1
    bound: bool = False
    prepare_step: bool = False
    workers: int = 1

    def __post_init__(self):
        if (type(self.layers) is not int or not 1 <= self.layers <= 256 or type(self.depth) is not int
                or self.depth not in (1, 2, 4, 8) or type(self.budget) is not int or not 0 < self.budget < 1 << 63
                or type(self.nx_workers) is not int or self.nx_workers not in (1, 2, 4, 8)
                or type(self.workers) is not int or self.workers not in (1, 2, 4, 8)
                or self.workers > self.depth or self.workers > 1 and (not self.prepare_step or self.nx_workers != 1)
                or type(self.bound) is not bool or type(self.prepare_step) is not bool):
            raise ValueError("invalid step delta policy")

    @classmethod
    def from_env(cls):
        width = int(os.getenv("HISPARSE_DELTA_LAYERS", "0"))
        bound = os.getenv("HISPARSE_DELTA_BOUND", "0")
        prepare = os.getenv("HISPARSE_DELTA_PREPARE_STEP", "0")
        if bound not in ("0", "1") or prepare not in ("0", "1"):
            raise ValueError("invalid delta commitment mode")
        workers = int(os.getenv("HISPARSE_DELTA_WORKERS", "1"))
        if not width:
            if workers != 1 or "1" in (bound, prepare):
                raise ValueError("bound writes and step preparation require step deltas")
            return None
        return cls(width, int(os.getenv("HISPARSE_DELTA_DEPTH", "2")),
                   int(os.getenv("HISPARSE_DELTA_BYTES", str(4 << 20))),
                   int(os.getenv("HISPARSE_DELTA_NX_WORKERS", "1")), bound == "1", prepare == "1", workers)


class StepJournal:
    """One producer and one request scope. Receipts are never replaced or shared across requests."""

    def __init__(self, pipeline, writer):
        self.pipeline, self.writer = pipeline, writer
        self._steps = []
        self.pending_ops = []
        self.quarantined = False

    @property
    def committed(self):
        return len(self._steps)

    @property
    def object_count(self):
        return self.committed * self.pipeline.groups * self.pipeline.parts

    @property
    def payload_bytes(self):
        return self.committed * self.pipeline.layers * self.pipeline.row_bytes

    def verify(self, step, expected):
        p = self.pipeline
        rows = iter(expected)
        for group, refs in enumerate(self._steps[step]):
            n = min(p.width, p.layers - group * p.width)
            hashes = [sha256() for _ in refs]
            for _ in range(n):
                row = next(rows)
                if len(row) != p.row_bytes:
                    raise AssertionError("invalid reference row size")
                for i, digest in enumerate(hashes):
                    digest.update(row[i*p.shard:(i+1)*p.shard])
            for ref, digest in zip(refs, hashes, strict=True):
                if ref.size != n * p.shard or ref.digest != digest.hexdigest():
                    raise AssertionError("private delta differs from generated KV")
        if next(rows, None) is not None:
            raise AssertionError("unexpected layer count")

    def items(self, step, layer, dst, slot):
        p = self.pipeline
        if not 0 <= step < self.committed or not 0 <= layer < p.layers:
            raise IndexError("uncommitted step or foreign layer")
        group, offset = divmod(layer, p.width)
        refs = self._steps[step][group]
        return [(ref, dst, src, dest, [(offset, slot)])
                for ref, (src, dest) in zip(refs, p.layouts[group], strict=True)]


@dataclass(slots=True)
class _Payload:
    transfer: object
    data: memoryview
    size: int


class _Slot:
    def __init__(self, device, size):
        import torch
        cuda = device.type == "cuda"
        self.host = torch.empty(size, dtype=torch.uint8, device="cpu", pin_memory=cuda)
        self.raw = memoryview(self.host.numpy()).toreadonly()
        self.device = torch.empty(size, dtype=torch.uint8, device=device) if cuda else self.host
        self.packed = torch.cuda.Event() if cuda else None
        self.ready = torch.cuda.Event() if cuda else None


class StepWriter:
    """Bounded pipeline. The owner thread packs and publishes. Workers only return receipts."""

    def __init__(self, transfer, options, *, layers, parts, row_bytes, hot_rows, device, verify=False):
        import torch
        if (layers <= 0 or parts not in (1, 2) or row_bytes <= 0 or row_bytes % parts
                or device.type not in ("cpu", "cuda") or transfer.store.durable):
            raise ValueError("expected volatile private K/V rows")
        self.options, self.transfer, self.device, self.verify = options, transfer, device, verify
        self.layers, self.parts, self.row_bytes = layers, parts, row_bytes
        self.width = min(options.layers, layers)
        self.groups = (layers + self.width - 1) // self.width
        self.shard = row_bytes // parts
        self.layouts = []
        for first in range(0, layers, self.width):
            src = RowLayout.linear(min(self.width, layers - first), self.shard)
            self.layouts.append(tuple((src, RowLayout(hot_rows, hot_rows * row_bytes,
                                      (Segment(i * self.shard, row_bytes, self.shard),))) for i in range(parts)))
        self.copy_stream = torch.cuda.Stream(device=device) if device.type == "cuda" else None
        self._nx = (ThreadPoolExecutor(options.nx_workers, thread_name_prefix="kv-step-nx")
                    if options.nx_workers > 1 else None)
        self._pool = ThreadPoolExecutor(options.workers, thread_name_prefix="kv-step")
        self._slots, self._pending = [], deque()
        self._traces = []
        self._batch = self._current = None
        self._next = 0
        self._failed = self._closed = False
        self.counts = Counter(allocations=0, reuses=0, d2h_calls=0, backpressure_events=0, peak_scratch_bytes=0,
                              step_prepares=0, step_prepare_ns=0)

    def journal(self, writer):
        if (writer._lock is not self.transfer._lock or writer.pull is not self.transfer.pull
                or not getattr(writer.store, "sealed_batch_domain", None)
                or (self.options.bound and not callable(getattr(writer.store, "begin_bound_write", None)))):
            raise ValueError("delta journal needs a compatible private writer")
        return StepJournal(self, writer)

    def _slot(self, size):
        if len(self._pending) == self.options.depth:
            self._reap()
            self.counts["backpressure_events"] += 1
        if not self._slots or self._slots[-1].host.numel() < size:
            while self._slots and (self._slots[-1].host.numel() < size or
                                   self.counts["scratch_bytes"] + size > self.options.budget):
                self.counts["scratch_bytes"] -= self._slots.pop().host.numel()
            if self.counts["scratch_bytes"] + size > self.options.budget:
                raise BufferError("step delta ring exceeds configured host budget")
            slot = _Slot(self.device, size)
            self.counts["scratch_bytes"] += size
            self.counts["peak_scratch_bytes"] = max(self.counts["scratch_bytes"], self.counts["peak_scratch_bytes"])
            self.counts["allocations"] += 1
        else:
            slot = self._slots.pop()
            self.counts["reuses"] += 1
        return slot

    def _commit(self, slot, batch, group, n, issued, trace):
        start, cpu = perf_counter_ns(), thread_time_ns()
        if slot.ready is not None:
            try:
                slot.ready.synchronize()
            except BaseException as exc:
                raise DrainError("step D2H completion unknown") from exc
        copied = perf_counter_ns()
        entries = []
        size = n * self.shard
        try:
            for index, (journal, step) in enumerate(batch):
                tx = journal.writer
                begin = tx.store.begin_bound_write if self.options.bound else tx.store.begin_sealed_write
                for part in range(self.parts):
                    pos = (index * self.parts + part) * size
                    raw = slot.raw[pos:pos + size]
                    lease = begin(f"delta/{step}/{group}/{part}", raw)
                    entries.append((_Payload(tx, raw, size), lease, None))
                    journal.pending_ops.append(lease.op_id)
        except BaseException:
            _abort_group(entries)
            raise
        leased = perf_counter_ns()
        refs, commit, prepare = _commit_group(entries, self._nx, trace, defer_reads=self.options.prepare_step)
        if trace is not None:
            trace.update(group=group, issued_ns=issued, worker_ns=start, copied_ns=copied, leased_ns=leased,
                         objects=len(entries), payload_bytes=len(entries)*size)
        if self.verify and any(sha256(payload.data).hexdigest() != ref.digest
                               for (payload, _, _), ref in zip(entries, refs, strict=True)):
            raise AssertionError("step delta receipt digest mismatch")
        ended = perf_counter_ns()
        return refs, trace, Counter(groups=1, objects=len(refs), bytes=len(refs)*size, queue_ns=start-issued,
                             d2h_wait_ns=copied-start, lease_ns=leased-copied, commit_ns=commit,
                             prepare_ns=prepare, worker_ns=ended-start, worker_cpu_ns=thread_time_ns()-cpu)

    def _reap(self):
        slot, group, future = self._pending[0]
        start = perf_counter_ns()
        try:
            refs, trace, metrics = future.result()
        except BaseException:
            if future.done() and not isinstance(future.exception(), DrainError):
                self._pending.popleft()
            raise
        self._pending.popleft()
        self.counts["wait_ns"] += perf_counter_ns() - start
        self.counts.update(metrics)
        if trace is not None:
            self._traces.append(trace)
        for i, entry in enumerate(self._receipts):
            entry[group] = tuple(refs[i*self.parts:(i+1)*self.parts])
        self._slots.append(slot)

    def _start(self, batch):
        if not batch or len({id(j.writer.store) for j, _ in batch}) != len(batch) or len(batch) * self.parts > 256:
            raise ValueError("duplicate request or oversized commit batch")
        if any(j.pipeline is not self or j.committed != step for j, step in batch):
            raise ValueError("unexpected scope or step watermark")
        size = len(batch) * self.width * self.row_bytes
        if size * min(self.groups, self.options.depth) > self.options.budget:
            raise BufferError("step delta ring exceeds configured host budget")
        if size > self.transfer.store.window_bytes:
            raise BufferError("step group exceeds SDK window")
        self._batch = batch
        self._receipts = [[None] * self.groups for _ in batch]

    def _admit_step(self):
        pull = self.transfer.pull
        if not self.options.prepare_step or pull is None:
            return
        start = perf_counter_ns()
        items = [(journal.writer.store, ref) for (journal, _), groups in zip(self._batch, self._receipts, strict=True)
                 for refs in groups for ref in refs]
        pull.prepare_scoped(items, origin="write")
        self.counts["step_prepare_ns"] += perf_counter_ns() - start
        self.counts["step_prepares"] += 1

    def append(self, layer, rows, *, detail=None):
        """rows contains (journal, expected_step, contiguous_KV_tensor). Return newly visible objects."""
        import torch
        if self._failed or self._closed:
            raise RuntimeError("inactive step writer")
        start = perf_counter_ns()
        waited = self.counts["wait_ns"]
        try:
            batch = tuple((journal, step) for journal, step, _ in rows)
            if layer != self._next:
                raise ValueError("non-sequential step layer")
            if not layer:
                self._start(batch)
            if self._batch != batch:
                raise ValueError("step changed before acknowledgement")
            group, offset = divmod(layer, self.width)
            n = min(self.width, self.layers-group*self.width)
            count = len(batch)
            if not offset:
                self._current = self._slot(count * self.width * self.row_bytes)
            slot = self._current
            size = count * n * self.row_bytes
            dst = slot.device[:size].view(count, self.parts, n, self.shard)
            values = []
            for _, _, source in rows:
                if (source.device != slot.device.device or not source.is_contiguous()
                        or source.nbytes != self.row_bytes or source.is_conj() or source.is_neg()):
                    raise ValueError("invalid step row source")
                values.append(source.detach().view(torch.uint8).view(self.parts, self.shard))
            if count == 1:
                dst[0, :, offset].copy_(values[0])
            else:
                torch.stack(values, out=dst[:, :, offset])
            self._next += 1
            if offset + 1 == n:
                if self.copy_stream is not None:
                    slot.packed.record(torch.cuda.current_stream(self.device))
                    with torch.cuda.stream(self.copy_stream):
                        self.copy_stream.wait_event(slot.packed)
                        slot.host[:size].copy_(slot.device[:size], non_blocking=True)
                        slot.ready.record(self.copy_stream)
                    self.counts["d2h_calls"] += 1
                future = self._pool.submit(self._commit, slot, batch, group, n, perf_counter_ns(),
                                           {} if detail is not None else None)
                self._pending.append((slot, group, future))
                self._current = None
                self.counts["peak_groups"] = max(self.counts["peak_groups"], len(self._pending))
                if self.options.depth == 1:
                    self._reap()
            self.counts["enqueue_ns"] += perf_counter_ns() - start - (self.counts["wait_ns"] - waited)
            if self._next < self.layers:
                return 0
            while self._pending:
                self._reap()
            if any(not refs for groups in self._receipts for refs in groups):
                raise RuntimeError("step is missing a receipt")
            self._admit_step()
            snapshots = [tuple(groups) for groups in self._receipts]
            for (journal, _), groups in zip(batch, snapshots, strict=True):
                journal._steps.append(groups)
                journal.pending_ops.clear()
            if self._traces:
                if detail is not None:
                    detail["delta_groups"] = self._traces
                self._traces = []
            self._next = 0
            self._batch = self._receipts = None
            self.counts.update(ack_steps=count, ack_batches=1)
            return count * self.groups * self.parts
        except BaseException as exc:
            if isinstance(exc, DrainError):
                self._quarantine()
            self.cancel()
            raise

    def _quarantine(self):
        for journal, _ in self._batch or ():
            journal.quarantined = True
        _quarantined.append((self, self._batch, self._current))

    def cancel(self):
        if self._batch is None:
            return
        self._failed = True
        fatal = None
        while self._pending:
            slot, _, future = self._pending.popleft()
            try:
                future.result()
            except DrainError as exc:
                fatal = exc
                self._quarantine()
                _quarantined.append(slot)
            except Exception:
                self.counts["cancelled_failures"] += 1
        if self.copy_stream is not None and self._current is not None:
            try:
                self.copy_stream.synchronize()
            except BaseException as exc:
                self._quarantine()
                raise DrainError("failed step ring drain") from exc
        self._batch = self._current = self._receipts = None
        if fatal is not None:
            raise fatal

    def close(self):
        if self._closed:
            return
        try:
            self.cancel()
        finally:
            self._pool.shutdown(wait=True)
            if self._nx:
                self._nx.shutdown(wait=True)
            self._slots.clear()
            self._closed = True
