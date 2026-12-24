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

    def _delta_window(self, spec, group, data, hint):
        tx = data.transfer
        window = self.store.window_bytes
        if getattr(data, "appending", False):
            if min(self.max_active, spec.requests) * data.delta.stride > data.delta.budget:
                raise ValueError("append pinned budget below peak active cohort")
            return 0
        row_group = data.delta.width * self.shape.row_bytes
        # A single commit worker owns SDK leases. The other ring slots use the separate scratch budget.
        commit = group * row_group
        reads = 0
        if tx.pull_foreground:
            hint = 0
        elif not data.direct:
            readers = group if tx.scoped_reads else min(group, data.io_workers)
            pages = (spec.context_rows + self.shape.page_rows - 1) // self.shape.page_rows
            sources = ((self.shape.page_bytes, pages), (row_group, spec.steps - 1))
            remaining = spec.topk
            for size, available in sorted(sources, reverse=True):
                selected = min(remaining, available)
                reads += readers * selected * size
                remaining -= selected
            if tx.sparse_staged:
                # Fragmented intervals can need a second buffer. Standard exact reads never round up to a page.
                if (tx.read_policy.mode == "exact" and self.store.integrity_mode == "standard"
                        and self.store.supports_read_intervals() and tx.host_cache is None):
                    reads = min(reads, readers * spec.topk * self.shape.row_bytes)
                reads *= 2
        foreground = commit + reads + hint
        if foreground > window:
            minimum = 2 * (commit + reads) - 1 if hint else foreground
            raise ValueError(f"step delta requires window_bytes >= {minimum} "
                             f"(commit={commit}, reads={reads}, lookahead={hint}, configured={window})")
        history = self.write_bytes if self.write_bytes + foreground <= window else 0
        required = foreground + history
        cache = tx.lease_cache
        retained = 0
        if cache is not None:
            shard = max(self.shape.max_object_bytes, row_group // data.delta.parts)
            budget = min(cache.budget, cache.limit * shard)
            retained = min(budget, window - cache.reserve)
            if required + retained > window:
                raise ValueError(f"step delta with retained leases requires HISPARSE_STAGED_LEASE_RESERVE_BYTES "
                                 f">= {required} and window_bytes > {required}, or window_bytes >= {required + budget} "
                                 f"(commit={commit}, reads={reads}, history={history}, lookahead={hint})")
        self.counts["delta_reserve_bytes"] = commit
        self.counts["delta_read_reserve_bytes"] = reads
        self.counts["delta_retained_limit_bytes"] = retained
        self.counts["delta_history_reserve_bytes"] = history
        return foreground

    def configure(self, spec, max_active, batch_size, data, clock):
        if self.pending or self.retiring:
            raise RuntimeError("previous replay still has outstanding history work")
        self.clock = clock
        self.measure_cpu = data.measure_cpu
        self.max_active = max_active
        delta = getattr(data, "delta", None)
        if self.write_bytes or delta is not None:
            group = min(batch_size, max_active)
            hint = self.store.window_bytes // 2 if data.cache is not None and (
                data.hint != "none" or data.transfer.group_lookahead) else 0
            if delta is not None:
                reserved = self._delta_window(spec, min(group, spec.requests), data, hint)
            else:
                readers = group if getattr(data.transfer, "scoped_reads", False) else min(group, data.io_workers)
                reserved = min(spec.topk, self.pages) * self.shape.page_bytes * readers
                if hasattr(data, "writes"):
                    reserved = max(reserved, 2 * max(data.writes.depth, 1) * self.shape.max_object_bytes)
                    depth = data.writes.seals.depth
                    reserved += min(depth * self.shape.max_object_bytes, self.store.window_bytes // 4)
                reserved += hint
            self.counts["foreground_reserve_bytes"] = reserved
        if self.write_bytes:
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
