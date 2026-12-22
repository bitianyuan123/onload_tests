"""Optional row-granular residency on A. One demand producer per slab and an independent fill queue."""

import os
from collections import Counter, OrderedDict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from threading import Condition, RLock
from time import monotonic_ns, perf_counter_ns

from . import ops, row_io
from .row_directory import RowDirectory
from .row_policy import RowPolicy


def allocate_slab(nbytes):
    import torch

    return torch.empty(nbytes, dtype=torch.uint8, pin_memory=True)


class RowCache:
    def __init__(self, tx, *, capacity_bytes, slot_bytes, admission_hits=None,
                 protected_percent=75, history_entries=8192, reuse_window_bytes=None,
                 background_read=None, overlap_granule_bytes=0, engine=None, slot_segments=None,
                 staged_overlap_granule_bytes=0, native_unpack=None, adaptive=None, batched_scatter=False):
        direct = tx.rh2d_mode == "required"
        granule = overlap_granule_bytes
        if (type(granule) is not int or granule < 0 or granule & (granule - 1)
                or (granule and not direct)):
            raise ValueError("overlap requires RH2D and a power-of-two write granule")
        self.overlap = row_io.HotScatter(granule) if granule else None
        g = staged_overlap_granule_bytes
        if type(g) is not int or g < 0 or g & (g - 1) or (g and direct):
            raise ValueError("staged overlap requires a power-of-two host granule")
        self.staged_overlap = row_io.HotScatter(1) if g else None
        self.staged_granule = g
        if (tx.read_policy.mode != "exact" or tx.rh2d_mode not in ("required", "staged")
                or getattr(tx.store, "integrity_mode", None) != "standard" or tx.store.durable
                or tx.staged_cache is not None or tx.staged_pipeline is not None
                or tx.host_cache is not None or tx.direct_pipeline is not None
                or (tx.pull is not None and tx.pull.demand_prepare)
                or (tx.pull is None and (direct or not tx.store.packed_intervals))
                or direct != (background_read is not None)):
            raise ValueError("row cache requires volatile standard exact packed/READ or hybrid RH2D")
        if (any(type(n) is not int or n <= 0 for n in (capacity_bytes, slot_bytes))
                or capacity_bytes < slot_bytes):
            raise ValueError("row cache needs at least one complete slot")
        if admission_hits is None:
            admission_hits = 2 if direct else 1
        if type(admission_hits) is not int or admission_hits < 1 or (direct and admission_hits < 2):
            raise ValueError("RH2D row admission requires repeated demand")
        self.capacity, self.stride = capacity_bytes, slot_bytes
        slots = capacity_bytes // slot_bytes
        engine = os.getenv("HISPARSE_ROW_ENGINE", "python") if engine is None else engine
        self.engine = None
        if engine == "native":
            import _hisparse_rows

            if _hisparse_rows.ABI != 1:
                raise RuntimeError("incompatible native row engine")
            self.engine = _hisparse_rows
        elif engine != "python":
            raise ValueError("expected a python or native row engine")
        self.batched_scatter = None
        if type(batched_scatter) is not bool or batched_scatter and self.engine is None:
            raise ValueError("batched CUDA scatter requires the native row planner")
        if batched_scatter:
            from .joined_staging import StagedScatter
            self.batched_scatter = StagedScatter()
        if native_unpack is None:
            native_unpack = (self.engine is not None and tx.pull is None and
                             os.getenv("HISPARSE_ROW_NATIVE_UNPACK", "0") == "1")
        if type(native_unpack) is not bool or (native_unpack and (self.engine is None or tx.pull is not None)):
            raise ValueError("native unpack requires packed transport and the native row engine")
        self.unpack = self.engine.unpack if native_unpack else None
        self.planes = None if slot_segments is None else row_io.plane_layout(slot_segments, slots, slot_bytes)
        self.scratch = min(256, max(1, slots // 8)) if not direct and admission_hits > 1 else 0
        self.page_bindings = row_io.PageBindings() if self.engine is not None else None
        self.policy = RowPolicy(adaptive, direct=direct) if adaptive is not None else None
        if self.policy is not None:
            self.scratch = max(self.scratch, self.policy.cost.scratch_slots)
        if slots <= self.scratch:
            raise ValueError("delayed staged admission also requires a transient slot")
        self.directory = RowDirectory(slots - self.scratch, engine=self.engine, admission_hits=admission_hits,
                                      protected_percent=protected_percent, history_entries=history_entries,
                                      reuse_window_bytes=capacity_bytes if reuse_window_bytes is None else reuse_window_bytes)
        self.front = RLock()
        self.changed = Condition()
        self.closed = self.unsafe = self.demand = False
        self.active = self.executor = None
        self.pending = OrderedDict()
        self.counts, self.users = Counter(), Counter()
        self.pull = tx.pull
        self.running = False
        self.pending_bytes = 0
        if direct:
            self._configure_background(**background_read)
        if self.pull is not None and not direct:
            self.slab = self.pull.staging
            if self.slab is None or len(self.slab) < capacity_bytes:
                raise ValueError("provide a sufficiently large registered READ slab")
        else:
            self.slab = allocate_slab(capacity_bytes)
        self.slab_bytes = len(self.slab)
        if self.pull is not None:
            self.pull.bind_row_slab(self.slab)
        if direct:
            self.executor = ThreadPoolExecutor(1, thread_name_prefix="kv-row-fill")

    def _configure_background(self, *, rate_bytes_per_sec, burst_bytes, max_pending_bytes, max_batch_bytes=65536):
        if any(type(n) is not int or n <= 0 for n in
               (rate_bytes_per_sec, burst_bytes, max_pending_bytes, max_batch_bytes)):
            raise ValueError("invalid background row budgets")
        self.rate = rate_bytes_per_sec
        self.burst = burst_bytes
        self.batch = min(burst_bytes, max_batch_bytes, self.capacity)
        self.pending_limit = min(self.capacity, max_pending_bytes)
        if min(self.batch, self.pending_limit) < self.stride:
            raise ValueError("background budget must fit a row")
        self.credit = burst_bytes * 10**9
        self.last = monotonic_ns()

    def _check(self):
        if self.unsafe or (self.pull is not None and self.pull.poisoned):
            raise ops.DrainError("row slots quarantined")
        if self.closed:
            raise RuntimeError("closed row cache")

    def _poison(self, resources):
        self.unsafe = True
        ops._quarantined.append((self, resources))

    @contextmanager
    def _guard(self, pages):
        guards = ExitStack()
        try:
            for page in pages:
                guards.enter_context(page.scope.acquire_cached_read_guard(page.ref))
            self._validate(pages)
            yield
            self._validate(pages)
        except ops.DrainError:
            self._poison(guards.pop_all())
            raise
        finally:
            guards.close()

    def _validate(self, pages):
        self._check()
        for page in pages:
            if page.scope.cached_read_version(page.ref) != page.version:
                raise PermissionError("row page version changed")
        if self.pull is not None:
            self.pull.validate_rows(pages)

    def retain(self, scope, refs, release_grants):
        refs = tuple(dict.fromkeys(refs))
        with self.front:
            self._check()
            self.users.update((scope, r) for r in refs)

        def release():
            nonlocal refs
            with self.front:
                if not refs:
                    return
                last = {r for r in refs if self.users[scope, r] == 1}
                if last:
                    self.discard(scope, last)
                if release_grants is not None:
                    release_grants()
                for ref in refs:
                    self.users[scope, ref] -= 1
                    if not self.users[scope, ref]:
                        del self.users[scope, ref]
                refs = ()
        return release

    def discard(self, scope, refs=None):
        def matches(key):
            return key[0].scope is scope and (refs is None or key[0].ref in refs)

        with self.front, self.changed:
            for key in tuple(self.pending):
                if matches(key):
                    self.pending_bytes -= self.pending.pop(key)
                    self.counts["row_cancelled"] += 1
            self.changed.wait_for(lambda: not self.active or not any(matches(k) for k in self.active))
            self._check()
            self.directory.discard(scope, refs)
            if self.policy is not None:
                self.policy.last_skipped = ()
            if self.page_bindings is not None:
                self.page_bindings.clear()

    def wait_prefetch(self):
        with self.changed:
            self.changed.wait_for(lambda: not self.running)
            self._check()

    def close(self):
        with self.front:
            if self.closed:
                return
            self._check()
            if self.users:
                raise BufferError("live row cache admissions")
            with self.changed:
                self.pending.clear()
                self.pending_bytes = 0
            if self.executor is not None:
                self.executor.shutdown(wait=True)
            with self.changed:
                self._check()
                self.directory.discard()
                if self.policy is not None:
                    self.policy.last_skipped = ()
                if self.page_bindings is not None:
                    self.page_bindings.clear()
                self.closed = True
                self.slab = None

    def stats(self):
        with self.changed:
            gauges = self.directory.stats()
            return dict(self.counts, **gauges, row_capacity_bytes=self.capacity, row_slot_bytes=self.stride,
                        row_slab_bytes=self.slab_bytes, row_slots=self.directory.limit,
                        row_scratch_slots=self.scratch, row_pending_bytes=self.pending_bytes,
                        row_inflight=len(self.active or ()), row_resident_slot_bytes=self.stride * gauges["row_resident"])

    def _offer(self, candidates):
        for key in candidates:
            if (key in self.pending or (self.active and key in self.active)
                    or key[1] in self.directory.pages.get(key[0], ())):
                self.counts["row_coalesced"] += 1
                continue
            size = key[0].width
            if self.pending_bytes + size > self.pending_limit or len(self.pending) >= self.directory.limit:
                self.counts["row_budget_skips"] += 1
                continue
            self.pending[key] = size
            self.pending_bytes += size

    def _kick(self):
        if self.running or self.demand or not self.pending or self.unsafe:
            return
        self.running = True
        try:
            self.executor.submit(self._drain)
        except BaseException:
            self.running = False
            self.changed.notify_all()
            raise

    def _pick(self):
        now = monotonic_ns()
        self.credit = min(self.burst * 10**9, self.credit + self.rate * (now - self.last))
        self.last = now
        batch, size = [], 0
        while self.pending:
            key, width = next(iter(self.pending.items()))
            if size + width > self.batch:
                break
            self.pending.popitem(last=False)
            self.pending_bytes -= width
            if (size + width) * 10**9 > self.credit:
                self.counts["row_rate_skips"] += 1
                continue
            batch.append(key)
            size += width
        self.credit -= size * 10**9
        return self.directory.reserve(batch), size

    def _drain(self):
        try:
            while True:
                with self.changed:
                    if self.demand or not self.pending or self.unsafe:
                        return
                    slots, size = self._pick()
                    self.active = slots
                if not slots:
                    continue
                start = perf_counter_ns()
                try:
                    pages = tuple(dict.fromkeys(page for page, _ in slots))
                    with self._guard(pages):
                        self.pull.read_rows(self.slab, row_io.transfer_list(slots, self.stride, self.planes, self.engine), background=True)
                except Exception as exc:
                    with self.changed:
                        self.counts["row_fill_errors"] += 1
                        if not self.unsafe and not self.pull.poisoned and not isinstance(exc, ops.DrainError):
                            self.directory.cancel(slots)
                        else:
                            self._poison((slots, exc))
                else:
                    with self.changed:
                        self.directory.publish(slots)
                        self.counts.update(row_fill_bytes=size, row_fills=len(slots), row_background_batches=1,
                                           row_background_ns=perf_counter_ns()-start)
                finally:
                    with self.changed:
                        self.active = None
                        self.changed.notify_all()
        except BaseException as exc:
            with self.changed:
                self._poison(exc)
        finally:
            with self.changed:
                self.running = False
                self.changed.notify_all()
                self._kick()

    def _stage(self, tx, hits, admit, consumers, outputs, stream, request_id, counts, parallel):
        if len(consumers) == len(hits):
            counts.update(row_io.scatter(self.slab, hits, consumers, outputs, stream))
            return
        transient = []
        if len(hits) + len(admit) < len(consumers):
            selected = set(admit)
            transient = [k for k in consumers if k not in hits and k not in selected]
        protected = hits
        limit = self.directory.limit
        if len(hits) + len(admit) > limit:
            counts.update(row_io.scatter(self.slab, hits, consumers, outputs, stream))
            protected = {}
        tiles = max(1, (len(admit) + limit - 1) // limit)
        if transient:
            tiles = max(tiles, (len(transient) + self.scratch - 1) // self.scratch)
        for i in range(tiles):
            with self.changed:
                slots = self.directory.reserve(admit[i*limit:(i+1)*limit], protected)
            temp = transient[i*self.scratch:(i+1)*self.scratch]
            cold = dict(slots) if temp else slots
            if temp:
                cold.update((key, limit + j) for j, key in enumerate(temp))
            if cold:
                ticket = None
                try:
                    begin = perf_counter_ns()
                    parts = row_io.transfer_list(cold, self.stride, self.planes, self.engine)
                    counts["row_cold_segments"] += len(parts)
                    counts["row_cold_plan_ns"] += perf_counter_ns() - begin
                    if protected and parallel and self.staged_overlap is not None:
                        if row_io.separate_slots(self.slab, protected, parts, self.stride, self.planes,
                                                 self.staged_granule, self.engine):
                            ticket = self.staged_overlap.submit(self.slab, protected, consumers, outputs, stream, counts)
                        else:
                            counts["row_staged_conflicts"] += 1
                    try:
                        if self.pull is not None:
                            self.pull.read_rows(self.slab, parts, request_id=request_id)
                        else:
                            counts.update(row_io.fill_packed(tx, self.slab, parts, self.unpack))
                    finally:
                        if ticket is not None:
                            self.staged_overlap.finish(ticket, counts, perf_counter_ns())
                            protected = {}
                except ops.DrainError:
                    raise
                except BaseException:
                    with self.changed:
                        self.directory.cancel(slots)
                    raise
                with self.changed:
                    self.directory.publish(slots)
                if self.pull is not None:
                    counts["row_direct_slot_bytes"] += sum(n for _, _, _, n in parts)
                counts["row_fill_bytes"] += sum(k[0].width for k in slots)
                counts["row_fills"] += len(slots)
                counts["row_transient"] += len(temp)
            counts.update(row_io.scatter(self.slab, {**protected, **cold} if protected else cold, consumers, outputs, stream))
            protected = {}
        if self.pull is not None:
            self.pull._add(selected_bytes=counts["row_selected_bytes"] - counts["row_hit_bytes"],
                           unique_bytes=counts["row_unique_bytes"] - counts["row_unique_hit_bytes"],
                           calls=int(len(consumers) > len(hits)))

    def gather_scoped(self, tx, reads, slab, stream):
        """One directory pass across requests, retaining the exact source scope of every row."""
        if (not tx.pull_foreground or self.pull is None or self.pull is not tx.pull or tx.row_cache is not self
                or self.executor is not None and slab is None):
            raise ValueError("joined cache reads require a prepared READ session")
        scopes, items = {}, []
        for scoped, request, item in reads:
            ref = item[0]
            if (scoped._lock is not tx._lock or scoped.pull is not self.pull or not scoped.pull_foreground
                    or scoped.row_cache is not self or scoped.rh2d_mode != tx.rh2d_mode
                    or scopes.setdefault(ref, (scoped, request))[0].store is not scoped.store):
                raise PermissionError("mixed READ session or foreign row grant")
            items.append(item)
        start = perf_counter_ns()
        with self.front:
            self._check()
            pages, consumers, outputs = row_io.plan(None, items, self.stride, self.planes, self.engine,
                                                   self.slab, self.page_bindings, scopes=scopes)
            self._gather(tx, pages, consumers, outputs, stream, None, start, perf_counter_ns(),
                         joined=(scopes, slab))

    def gather(self, tx, items, stream, request_id):
        with self._prepared(tx, items, stream, request_id) as dispatch:
            dispatch()

    @contextmanager
    def _prepared(self, tx, items, stream, request_id):
        start = perf_counter_ns()
        with self.front:
            self._check()
            pages, consumers, outputs = row_io.plan(tx.store, items, self.stride, self.planes, self.engine,
                                                    self.slab, self.page_bindings)
            planned = perf_counter_ns()
            yield lambda: self._gather(tx, pages, consumers, outputs, stream, request_id, start, planned)

    def _gather(self, tx, pages, consumers, outputs, stream, request_id, start, planned, joined=None):
        if not consumers:
            return
        if self.batched_scatter is not None:
            outputs.scatter = self.batched_scatter
        nested_ns = 0
        with self._guard(tuple(pages.values())):
            try:
                with self.changed:
                    self.demand = True
                    if self.active:
                        self.counts["row_foreground_overlaps"] += 1
                    if self.engine is None:
                        hits, admit = self.directory.observe(consumers)
                    else:
                        hits, admit, misses, totals = self.directory.observe_native(self.engine, consumers)
                if self.engine is None:
                    cold, counts = row_io.split(consumers, outputs, hits, self.stride)
                else:
                    cold, counts = row_io.split_result(consumers, outputs, hits, misses, totals)
                    counts["row_native_batches"] = 1
                if self.planes is not None:
                    counts["row_planar_batches"] = 1
                counts["row_plan_ns"] = planned - start
                counts["row_lookup_queue_ns"] = perf_counter_ns() - planned
                parallel = True
                if self.policy is not None:
                    decide = perf_counter_ns()
                    route = self.policy.choose(consumers, hits, admit, counts, self.engine,
                                               self.overlap is not None or self.staged_overlap is not None,
                                               self.scratch)
                    parallel = bool(counts["row_parallel_candidates"])
                    if route == "bypass":
                        counts["row_reread_bytes"] = counts["row_hit_bytes"]
                        counts["row_reread_unique_bytes"] = counts["row_unique_hit_bytes"]
                        hits = {}
                        cold, actual = row_io.split(consumers, outputs, hits, self.stride)
                        for key, value in actual.items():
                            counts[key] = value
                    if route in ("stream", "bypass"):
                        counts["row_admission_skipped"] = len(admit)
                        admit = []
                    counts["row_policy_ns"] = perf_counter_ns() - decide
                full_hits = len(outputs) - len(cold)
                selected = counts["row_selected_bytes"]
                logical = sum(page.ref.size for page, *_ in outputs)
                if joined is not None:
                    scopes, slab = joined
                    counts["row_join_groups"] = 1
                    counts["row_join_scopes"] = len({o.store for o, _ in scopes.values()})
                if self.executor is None:
                    self._stage(tx, hits, admit, consumers, outputs, stream, request_id, counts, parallel)
                    if joined is not None and cold:
                        self.pull._add(joined_calls=1, joined_scopes=len({scopes[r][0].store for r, *_ in cold}))
                    counts["read_host_cache_pages"] = full_hits
                    path, n = "row_staged", len(outputs)
                else:
                    ticket = None
                    if cold and hits and parallel and self.overlap is not None:
                        ticket = self.overlap.submit(self.slab, hits, consumers, outputs, stream, counts)
                    cold_started = perf_counter_ns()
                    try:
                        if cold:
                            if joined is not None:
                                tx.pull.gather_scoped(tx, ((*scopes[item[0]], item) for item in cold), slab, stream)
                            elif tx.pull_foreground:
                                tx.pull.gather(tx, cold, stream, request_id)
                            else:
                                tx._owner_gather(cold, stream, request_id)
                    finally:
                        returned = perf_counter_ns()
                        if cold:
                            nested_ns = returned - cold_started
                        if ticket is not None:
                            self.overlap.finish(ticket, counts, returned)
                    if ticket is None:
                        counts.update(row_io.scatter(self.slab, hits, consumers, outputs, stream))
                    logical -= sum(ref.size for ref, *_ in cold)
                    selected = counts["row_hit_bytes"]
                    path, n = "host_cache", full_hits
                    with self.changed:
                        self._check()
                        self._offer(admit)
            except ops.DrainError:
                self._poison((outputs, stream))
                raise
            finally:
                with self.changed:
                    self.demand = False
                    self._kick()
        if tx.profile:
            counts["row_e2e_ns"] = perf_counter_ns() - start
            counts["row_nested_read_ns"] = nested_ns
            tx._record("read", start + nested_ns, logical, selected, path, counts, pages=n)
