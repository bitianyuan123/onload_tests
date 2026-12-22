"""Overlap publication of admitted histories and retirement without oversubscribing the pool."""

from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from time import perf_counter_ns, thread_time_ns

from hisparse_onload.ops import _quarantined


def _overlap(work, decode):
    total = i = 0
    for start, end in work:
        while i < len(decode) and decode[i][1] <= start:
            i += 1
        j = i
        while j < len(decode) and decode[j][0] < end:
            first, last = decode[j]
            total += min(end, last) - max(start, first)
            j += 1
    return total


class ReplayLifecycle:
    def __init__(self, store, shape, context_rows, layers, write_bytes, close_depth):
        if write_bytes < 0 or close_depth < 0:
            raise ValueError("asynchronous write bytes and close depth must be nonnegative")
        if write_bytes and not shape.page_bytes <= write_bytes <= store.window_bytes:
            raise ValueError("asynchronous publication requires one whole page within the SDK window")
        self.write_bytes = write_bytes
        self.close_depth = close_depth
        self.request_bytes = shape.request_bytes(context_rows, layers)
        self.store = store
        self.shape = shape
        self.pages = (context_rows + shape.page_rows - 1) // shape.page_rows
        self.pending = {}
        self.retiring = deque()
        self.counts = Counter(history_submitted=0, history_completed=0, history_failures=0,
                              history_worker_ns=0, history_wait_ns=0, history_window_bypasses=0,
                              retire_submitted=0, retire_completed=0, retire_failures=0,
                              retire_worker_ns=0, retire_wait_ns=0, peak_pending_histories=0,
                              peak_retiring_bytes=0, peak_accounted_requests=0, foreground_reserve_bytes=0)
        self.histories = []
        self.disposals = []
        self.sweeps = []
        self.measure_cpu = False
        self.writer = self.reaper = self.retirement = None

    def configure(self, spec, max_active, batch_size, data, clock):
        if self.pending or self.retiring:
            raise RuntimeError("previous replay still has outstanding history work")
        self.clock = clock
        self.measure_cpu = data.measure_cpu
        self.max_active = max_active
        if self.write_bytes:
            group = min(batch_size, max_active)
            readers = group if getattr(data.transfer, "scoped_reads", False) else min(group, data.io_workers)
            delta = getattr(data, "delta", None)
            per_reader = min(spec.topk, self.pages) * self.shape.page_bytes
            if delta is not None:
                shard_group = delta.width * self.shape.row_bytes
                per_reader = min(spec.topk, self.pages + spec.steps - 1) * max(self.shape.page_bytes, shard_group)
                self.counts["delta_reserve_bytes"] = group * shard_group
            hint = self.store.window_bytes // 2 if data.cache is not None and (
                data.hint != "none" or data.transfer.group_lookahead) else 0
            reserved = per_reader * readers
            if delta is not None:
                # Only one group holds SDK leases. Additional ring slots use the separate step scratch budget.
                reserved += self.counts["delta_reserve_bytes"]
            elif hasattr(data, "writes"):
                reserved = max(reserved, 2 * max(data.writes.depth, 1) * self.shape.max_object_bytes)
                depth = data.writes.seals.depth
                reserved += min(depth * self.shape.max_object_bytes, self.store.window_bytes // 4)
            reserved += hint
            self.counts["foreground_reserve_bytes"] = reserved
            if self.write_bytes + reserved <= self.store.window_bytes:
                if self.writer is None:
                    self.writer = ThreadPoolExecutor(1, thread_name_prefix="kv-history")
            else:
                if self.writer is not None:
                    self.writer.shutdown(wait=True)
                    self.writer = None
                self.counts["history_window_bypasses"] += 1
        if self.close_depth and self.reaper is None:
            self.retirement = getattr(data, "retirement", None)
            self.reaper = self.retirement or ThreadPoolExecutor(1, thread_name_prefix="kv-retire")

    def before_admission(self, active):
        limit = self.max_active + (self.close_depth if self.retirement else 0)
        while self.retiring and (active + len(self.retiring) >= limit or self.retiring[0][1].done()):
            self._reap()
        self.counts["peak_accounted_requests"] = max(self.counts["peak_accounted_requests"],
                                                    active + len(self.retiring) + 1)

    def _run(self, task, *args):
        start = self.clock()
        cpu = thread_time_ns() if self.measure_cpu else 0
        task(*args)
        return start, self.clock(), thread_time_ns() - cpu if self.measure_cpu else 0

    def publish(self, request_id, write, state):
        future = self.writer.submit(self._run, write, state, request_id)
        self.pending[request_id] = future
        self.counts["history_submitted"] += 1
        self.counts["peak_pending_histories"] = max(self.counts["peak_pending_histories"], len(self.pending))

    def history_ready(self, request_id, *, cleanup=False):
        future = self.pending[request_id]
        start = perf_counter_ns()
        try:
            begin, stamp, cpu = future.result()
        except BaseException:
            if cleanup and future.done():
                del self.pending[request_id]
                self.counts["history_failures"] += 1
            raise
        finally:
            self.counts["history_wait_ns"] += perf_counter_ns() - start
        del self.pending[request_id]
        self.histories.append((begin, stamp))
        self.counts["history_worker_ns"] += stamp - begin
        if self.measure_cpu:
            self.counts["history_thread_cpu_ns"] += cpu
        self.counts["history_completed"] += 1
        return stamp

    def retire(self, state, close):
        while len(self.retiring) >= self.close_depth:
            self._reap()
        if self.retirement:
            future = self.retirement.finish(state.scope, state.retire_bytes, state.retire_objects,
                                            lambda: self._run(close, state))
        else:
            future = self.reaper.submit(self._run, close, state)
        self.retiring.append((state, future))
        self.counts["retire_submitted"] += 1
        if self.retirement:
            self.counts["peak_retiring_bytes"] = self.retirement.stats()["peak_bytes"]
        else:
            self.counts["peak_retiring_bytes"] = max(self.counts["peak_retiring_bytes"],
                                                    len(self.retiring) * self.request_bytes)

    def _reap(self):
        state, future = self.retiring[0]
        start = perf_counter_ns()
        try:
            begin, end, cpu = future.result()
            self.disposals.append((begin, end))
            self.counts["retire_worker_ns"] += end - begin
            if self.measure_cpu:
                self.counts["retire_thread_cpu_ns"] += cpu
            self.counts["retire_completed"] += 1
        except BaseException:
            _quarantined.append(state)
            self.counts["retire_failures"] += 1
            raise
        finally:
            self.counts["retire_wait_ns"] += perf_counter_ns() - start
            if future.done():
                self.retiring.popleft()
        if getattr(state, "retire_probe_error", None) is not None:
            self.counts["retire_probe_failures"] += 1
            raise state.retire_probe_error

    def drain(self):
        with ExitStack() as cleanup:
            for _ in self.retiring:
                cleanup.callback(self._reap)

    def close(self):
        with ExitStack() as cleanup:
            for pool in (self.writer, self.reaper if not self.retirement else None):
                if pool is not None:
                    cleanup.callback(pool.shutdown, wait=True)
            self.drain()

    def stats(self):
        return dict(self.counts, write_bytes=self.write_bytes, close_depth=self.close_depth,
                    history_enabled=self.writer is not None, retire_enabled=self.reaper is not None,
                    peak_accounted_source_bytes=self.request_bytes * self.counts["peak_accounted_requests"],
                    history_decode_overlap_ns=_overlap(self.histories, self.sweeps),
                    retire_decode_overlap_ns=_overlap(self.disposals, self.sweeps),
                    pending_histories=len(self.pending), pending_retirements=len(self.retiring))
