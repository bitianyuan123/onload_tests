"""Seal append-only decode pages off the caller thread, install receipts on the caller."""

from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack
from hashlib import sha256
import os
from time import perf_counter_ns

from .ops import DrainError
from .private_tail import PrivateTail


def commit_confirmed(store, lease, op_id, size):
    # A lost response can arrive after the SDK has already released its view.
    with memoryview(lease.view) as payload:
        try:
            return store.commit(lease)
        except (OSError, RuntimeError) as error:
            try:
                ref = store.query_commit(op_id)
            except (OSError, RuntimeError):
                raise error from None
            if (getattr(ref, "op_id", None) != op_id or ref.size != size
                    or ref.digest != sha256(payload).hexdigest()):
                raise
            store.abort(lease)
            return ref


def _commit(store, lease, op_id, size):
    start = perf_counter_ns()
    try:
        ref = commit_confirmed(store, lease, op_id, size)
        return ref, perf_counter_ns() - start
    except BaseException:
        store.abort(lease)
        raise


def _commit_scope(tx, lease, op_id, size):
    ref, cost = _commit(tx.store, lease, op_id, size)
    if getattr(tx, "pull", None) is not None and getattr(tx, "prepare_writes", True):
        start = perf_counter_ns()
        tx.prepare_reads([ref], origin="write")
        if tx.profile:
            with tx._lock:
                tx._counts["seal_prepare_ns"] += perf_counter_ns() - start
    return ref, cost


def _abort_group(entries):
    with ExitStack() as cleanup:
        for tail, lease, _ in entries:
            cleanup.callback(tail.transfer.store.abort, lease)


def _commit_group(entries, nx_pool, trace, *, defer_reads=False):
    store = entries[0][0].transfer.store
    begin = perf_counter_ns()
    try:
        try:
            kwargs = {}
            if trace is not None:
                trace["start_ns"] = begin
                kwargs["profile_out"] = trace["sdk"] = {}
            refs = store.commit_sealed_batch([lease for _, lease, _ in entries], executor=nx_pool, **kwargs)
        except (OSError, RuntimeError):
            refs = [None] * len(entries)
            by_scope = {}
            for i, (tail, lease, _) in enumerate(entries):
                by_scope.setdefault(tail.transfer.store, []).append((i, lease.op_id))
            for scope, batch in by_scope.items():
                query = getattr(scope, "query_commits", None)
                ids = [op for _, op in batch]
                found = query(ids) if callable(query) else [scope.query_commit(op) for op in ids]
                for (index, op), ref in zip(batch, found, strict=True):
                    tail = entries[index][0]
                    if (getattr(ref, "op_id", None) != op or ref.size != tail.size
                            or ref.digest != sha256(tail.data).hexdigest()):
                        raise
                    refs[index] = ref
            _abort_group(entries)
        if len(refs) != len(entries):
            raise RuntimeError("incomplete seal receipts")
        pulls = {}
        for ref, (tail, lease, _) in zip(refs, entries):
            tx = tail.transfer
            if ref.op_id != lease.op_id or ref.size != tail.size:
                raise ValueError("mismatched seal receipt")
            tx.store._check_ref(ref)
            if not defer_reads and getattr(tx, "pull", None) is not None and getattr(tx, "prepare_writes", True):
                pulls.setdefault(tx.pull, []).append((tx.store, ref))
    except BaseException:
        _abort_group(entries)
        raise
    committed = perf_counter_ns()
    for pull, items in pulls.items():
        pull.prepare_scoped(items, origin="write")
    prepared = perf_counter_ns() if pulls else committed
    if trace is not None:
        trace.update(commit_ns=committed, prepared_ns=prepared)
    return refs, committed - begin, prepared - committed


class DeferredSeals:
    def __init__(self):
        self.depth = int(os.getenv("HISPARSE_ASYNC_SEAL_DEPTH", "0"))
        self.borrow = os.getenv("HISPARSE_SEAL_BORROW") == "1"
        self.allow_direct = os.getenv("HISPARSE_DIRECT_ASYNC_SEAL") == "1"
        self.workers = int(os.getenv("HISPARSE_ASYNC_SEAL_WORKERS", "1"))
        if self.depth not in (0, 1, 2, 4, 8, 16, 32, 64) or self.workers not in (1, 2, 4):
            raise ValueError("invalid async seal depth or worker count")
        self.batch = int(os.getenv("HISPARSE_SEAL_BATCH_PAGES", "1"))
        self.max_polls = int(os.getenv("HISPARSE_SEAL_BATCH_POLLS", "1"))
        seal_multi = (os.getenv("HISPARSE_SEAL_MULTI_PUBLISH") == "1"
                      and (self.depth or not int(os.getenv("HISPARSE_DELTA_LAYERS", "0"))))
        if (not 1 <= self.batch <= max(self.depth, 1) or not 1 <= self.max_polls <= 64
                or (self.batch == 1 and (self.max_polls != 1 or seal_multi))):
            raise ValueError("invalid seal batch size, depth or poll limit")
        self.nx_workers = int(os.getenv("HISPARSE_SEAL_NX_WORKERS", "1"))
        if self.nx_workers not in (1, 2, 4, 8) or (self.nx_workers > 1 and (
                self.batch < 2 or os.getenv("HISPARSE_SEAL_MULTI_PUBLISH") == "1")):
            raise ValueError("parallel single-key NX requires grouped seals without multi-publish")
        self.trace_limit = int(os.getenv("HISPARSE_SEAL_TRACE_LIMIT", "0"))
        if not 0 <= self.trace_limit <= 4096 or (self.trace_limit and self.batch == 1):
            raise ValueError("grouped seal trace limit must be in [0, 4096]")
        self.trace = []
        self._marks = {}
        self.nx_pool = None
        self.pending = []
        self.age = 0
        self.jobs = deque()
        self.inflight = 0
        self.executor = None
        self.failure = None
        self._drain_failed = False
        self.held = 0

    def accepts(self, base):
        if not self.depth or not isinstance(base, PrivateTail) or getattr(base.transfer.store, "durable", True):
            return False
        mode = base.transfer.rh2d_mode
        return mode == "staged" or (mode == "required" and self.allow_direct)

    def _complete(self, job):
        future, pages = job
        start = perf_counter_ns() if pages[0][0].transfer.profile else 0
        try:
            while True:
                try:
                    result = future.result()
                    break
                except BaseException as exc:
                    if future.done():
                        raise
                    self.failure = self.failure or type(exc).__name__
            if len(pages) == 1:
                ref, cost = result
                refs = (ref,)
            else:
                refs, cost, prepared = result
        except BaseException as exc:
            self._drain_failed |= isinstance(exc, DrainError)
            self.failure = self.failure or type(exc).__name__
            refs = None

        for position, (tail, install) in enumerate(pages):
            tx = tail.transfer
            if position and tx.profile:
                start = perf_counter_ns()
            installed = False
            try:
                if refs is None:
                    continue
                ref = refs[position]
                if ref.size != tail.size:
                    raise ValueError("decode seal size changed")
                install(ref)
                installed = True
                if self.trace_limit:
                    marker = self._marks.pop(id(tail), None)
                    if marker is not None:
                        marker["installed_ns"] = perf_counter_ns()
            except BaseException as exc:
                self.failure = self.failure or type(exc).__name__
            finally:
                self.inflight -= 1
                self.held -= tail.size
                if tx.profile:
                    with tx._lock:
                        counts = tx._counts
                        counts["seal_wait_ns"] += perf_counter_ns() - start
                        if installed:
                            counts["seal_confirmed"] += 1
                        if installed and not position:
                            counts["seal_commit_ns"] += cost
                            if len(pages) > 1:
                                counts["seal_prepare_ns"] += prepared
                                counts["seal_batch_groups"] += 1
                                counts["seal_batch_pages"] += len(pages)

    def _flush(self):
        if not self.pending:
            return
        entries, self.pending = self.pending, []
        self.age = 0
        try:
            if self.executor is None:
                self.executor = ThreadPoolExecutor(min(self.workers, self.depth), thread_name_prefix="kv-seal")
            if len(entries) == 1:
                tail, lease, install = entries[0]
                future = self.executor.submit(_commit_scope, tail.transfer, lease, lease.op_id, tail.size)
            else:
                if self.nx_workers > 1 and self.nx_pool is None:
                    self.nx_pool = ThreadPoolExecutor(self.nx_workers, thread_name_prefix="kv-nx")
                trace = None
                if len(self.trace) < self.trace_limit:
                    trace = dict(group=len(self.trace), submit_ns=perf_counter_ns(),
                                 pages=[self._marks[id(tail)] for tail, _, _ in entries])
                    self.trace.append(trace)
                future = self.executor.submit(_commit_group, entries, self.nx_pool, trace)
        except BaseException as exc:
            self.failure = self.failure or type(exc).__name__
            self.held -= sum(tail.size for tail, _, _ in entries)
            _abort_group(entries)
            raise
        self.jobs.append((future, tuple((tail, install) for tail, _, install in entries)))
        self.inflight += len(entries)

    def _fail(self, exc):
        self.failure = self.failure or type(exc).__name__
        if self.pending:
            pending, self.pending = self.pending, []
            self.held -= sum(tail.size for tail, _, _ in pending)
            _abort_group(pending)
        while self.jobs:
            self._complete(self.jobs.popleft())

    def poll(self, *, drain=False, transfer=None):
        try:
            if self.pending:
                self.age += 1
                if self.age >= self.max_polls or drain:
                    self._flush()
            self._reap(drain, transfer)
        except BaseException as exc:
            self._fail(exc)
            raise

    def _reap(self, drain=False, transfer=None):
        for _ in range(len(self.jobs)):
            job = self.jobs.popleft()
            if job[0].done() or (drain and (transfer is None or any(tail.transfer is transfer for tail, _ in job[1]))):
                self._complete(job)
            else:
                self.jobs.append(job)
        if self.failure is not None:
            error = DrainError if self._drain_failed else RuntimeError
            raise error(f"private decode seal failed ({self.failure})")

    def submit(self, tail, op_id, install, *, step_key=None):
        try:
            self._submit(tail, op_id, install, step_key)
        except BaseException as exc:
            self._fail(exc)
            raise

    def _submit(self, tail, op_id, install, step_key):
        if not self.accepts(tail) or not tail.complete:
            raise ValueError("asynchronous seal requires an eligible complete private tail")
        tx = tail.transfer
        store = tx.store
        self._reap()
        start = perf_counter_ns() if tx.profile else 0
        if self.batch > 1:
            domain = getattr(store, "sealed_batch_domain", None)
            if domain is None or not callable(getattr(store, "commit_sealed_batch", None)):
                raise NotImplementedError("seal grouping requires the private batch SDK")
            if self.pending and self.pending[0][0].transfer.store.sealed_batch_domain != domain:
                self._flush()
        while (self.jobs or self.pending) and (
                self.inflight + len(self.pending) >= self.depth or self.held + tail.size > store.window_bytes // 4
                or store.window_bytes - store.window_used < tail.size):
            self._flush()
            before = perf_counter_ns() if tx.profile else 0
            wait((job[0] for job in self.jobs), return_when=FIRST_COMPLETED)
            if tx.profile:
                with tx._lock:
                    tx._counts["seal_backpressure_ns"] += perf_counter_ns() - before
                    tx._counts["seal_backpressure_events"] += 1
            self._reap()
        borrow = self.borrow and callable(getattr(store, "begin_sealed_write", None))
        if borrow:
            tail.data = memoryview(tail.data).toreadonly()
            lease = store.begin_sealed_write(op_id, tail.data)
        else:
            lease = store.begin_write(op_id, tail.size)
        inline = tail.size > store.window_bytes // 4
        try:
            if not borrow:
                lease.view[:] = tail.data
        except BaseException:
            store.abort(lease)
            raise
        if inline:
            ref, cost = _commit_scope(tx, lease, op_id, tail.size)
            install(ref)
        else:
            if len(self.trace) < self.trace_limit:
                self._marks[id(tail)] = dict(step_key=step_key, queued_ns=perf_counter_ns())
            self.pending.append((tail, lease, install))
            self.held += tail.size
            if len(self.pending) >= self.batch:
                self._flush()
        if tx.profile:
            with tx._lock:
                counts = tx._counts
                counts["seal_enqueue_ns"] += perf_counter_ns() - start
                counts["seal_inline" if inline else "seal_submitted"] += 1
                counts["seal_borrowed_bytes" if borrow else "seal_copy_bytes"] += tail.size
                counts["seal_peak"] = max(counts["seal_peak"], self.inflight + len(self.pending))
                if inline:
                    counts["seal_commit_ns"] += cost

    def drain(self, transfer=None):
        self.poll(drain=True, transfer=transfer)

    def close(self):
        try:
            self.drain()
        finally:
            if self.executor is not None:
                self.executor.shutdown(wait=True)
                self.executor = None
            if self.nx_pool is not None:
                self.nx_pool.shutdown(wait=True)
                self.nx_pool = None
