"""Seal append-only decode pages off the caller thread, install receipts on the caller."""

import os
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from hashlib import sha256
from threading import local
from time import perf_counter_ns, thread_time_ns

from .private_tail import PrivateTail


def commit_confirmed(store, lease, op_id, size, *, replay_payload=None):
    # A lost response can arrive after the SDK has already released its view.
    with memoryview(lease.view if replay_payload is None else replay_payload) as payload:
        try:
            return store.commit(lease)
        except (OSError, RuntimeError) as error:
            try:
                ref = store.query_commit(op_id)
            except (OSError, RuntimeError):
                raise error from None
            expected = getattr(lease, "decode_ref", None)
            if (getattr(ref, "op_id", None) != op_id or ref.size != size
                    or (ref != expected if expected is not None else ref.digest != sha256(payload).hexdigest())):
                raise
            store.abort(lease)
            return ref


def _abort(items):
    from contextlib import ExitStack

    with ExitStack() as cleanup:
        for tail, _, _, lease in items:
            cleanup.callback(tail.transfer.store.abort, lease)


_worker = local()


def _commit_group(items, enqueued, affinity=None):
    start = perf_counter_ns()
    tx = items[0][0].transfer
    cpu = thread_time_ns() if tx.profile else 0
    try:
        if affinity and getattr(_worker, "affinity", None) != affinity:
            os.sched_setaffinity(0, affinity)
            _worker.affinity = affinity
        commit_batch = getattr(tx.store, "commit_decode_batch", None)
        refs = NotImplemented
        if len(items) > 1 and callable(commit_batch):
            try:
                refs = commit_batch([item[3] for item in items])
            except (OSError, RuntimeError):
                # Partial or ambiguous publication. Replay each original identity, never create a new one.
                if tx.profile:
                    with tx._lock:
                        tx._counts["seal_batch_recoveries"] += 1
            if refs is not NotImplemented and tx.profile:
                with tx._lock:
                    tx._counts["seal_batch_calls"] += 1
                    tx._counts["seal_batch_pages"] += len(items)
        if refs is NotImplemented:
            refs = [commit_confirmed(tail.transfer.store, lease, op_id, tail.size, replay_payload=tail.data)
                    for tail, op_id, _, lease in items]
        for i, (ref, (tail, op_id, _, lease)) in enumerate(zip(refs, items, strict=True)):
            expected = getattr(lease, "decode_ref", None)
            if ref.size != tail.size or ref.op_id != op_id or (expected is not None and ref != expected):
                raise ValueError(f"decode seal receipt mismatch at page {i} of {len(items)}")
        finished = perf_counter_ns()
        return refs, finished - start, start - enqueued, finished, thread_time_ns() - cpu if tx.profile else 0
    except BaseException:
        _abort(items)
        raise


class DeferredSeals:
    def __init__(self):
        self.depth = int(os.getenv("HISPARSE_ASYNC_SEAL_DEPTH", "0"))
        borrow = os.getenv("HISPARSE_SEAL_BORROW")
        if borrow not in (None, "0", "1"):
            raise ValueError("HISPARSE_SEAL_BORROW must be 0 or 1")
        self.borrow = None if borrow is None else borrow == "1"
        self.allow_direct = os.getenv("HISPARSE_DIRECT_ASYNC_SEAL") == "1"
        self.workers = int(os.getenv("HISPARSE_ASYNC_SEAL_WORKERS", "1"))
        self.batch = int(os.getenv("HISPARSE_SEAL_BATCH", "1"))
        self.balance = os.getenv("HISPARSE_SEAL_BALANCE", "0") == "1"
        self.ready_drain = os.getenv("HISPARSE_SEAL_READY_DRAIN", "0") == "1"
        self.max_bytes = int(os.getenv("HISPARSE_SEAL_MAX_BYTES", "0"))
        if self.max_bytes < 0:
            raise ValueError("expected a nonnegative seal byte budget")
        cpus = os.getenv("HISPARSE_SEAL_CPUS")
        self.affinity = frozenset(int(c) for c in cpus.split(",")) if cpus else None
        if self.affinity and not self.affinity <= os.sched_getaffinity(0):
            raise ValueError("seal CPUs outside the process affinity mask")
        if self.depth not in (0, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512) or self.workers not in (1, 2, 4, 8):
            raise ValueError("invalid async seal depth or worker count")
        if not 1 <= self.batch <= 256:
            raise ValueError("expected 1 to 256 pages per seal batch")
        self.jobs = deque()
        self.executor = None
        self.failure = self._cause = None
        self.held = self.pending = 0

    def accepts(self, base):
        if not self.depth or not isinstance(base, PrivateTail) or getattr(base.transfer.store, "durable", True):
            return False
        mode = base.transfer.rh2d_mode
        return mode == "staged" or (mode == "required" and self.allow_direct)

    def _fail(self, exc, stage):
        if self.failure is None:
            import traceback

            self.failure = f"{stage}: {type(exc).__name__}"
            if hasattr(exc, "add_note"):
                exc.add_note("".join(traceback.format_tb(exc.__traceback__)))
            self._cause = exc.with_traceback(None)

    def _complete(self, job, reason="poll"):
        future, items, size = job
        tx = items[0][0].transfer
        start = perf_counter_ns() if tx.profile else 0
        stage = "commit"
        try:
            while True:
                try:
                    refs, cost, delay, finished, cpu = future.result()
                    break
                except BaseException as exc:
                    if future.done():
                        raise
                    self._fail(exc, "wait")
            ready = perf_counter_ns() if tx.profile else 0
            stage = "install"
            for ref, (_, _, install, _) in zip(refs, items, strict=True):
                install(ref)
            if tx.profile:
                with tx._lock:
                    c = tx._counts
                    c["seal_commit_ns"] += cost
                    c["seal_commit_max_ns"] = max(c["seal_commit_max_ns"], cost)
                    c["seal_queue_ns"] += delay
                    c["seal_queue_max_ns"] = max(c["seal_queue_max_ns"], delay)
                    c["seal_worker_cpu_ns"] += cpu
                    c["seal_ready_lag_ns"] += max(0, start - finished)
                    c["seal_install_ns"] += perf_counter_ns() - ready
                    c["seal_confirmed"] += len(items)
                    c["seal_" + reason + "_pages"] += len(items)
                    c["seal_" + reason + "_wait_ns"] += ready - start
        except BaseException as exc:
            self._fail(exc, f"{stage} during {reason}, {len(items)} pages")
            if tx.profile:
                with tx._lock:
                    tx._counts["seal_failed_groups"] += 1
                    tx._counts[f"seal_{stage}_failures"] += 1
        finally:
            self.held -= size
            self.pending -= len(items)
            if tx.profile:
                with tx._lock:
                    tx._counts["seal_wait_ns"] += perf_counter_ns() - start

    def _drain_ready(self):
        if len(self.jobs) < 2:
            return
        pending = {job[0]: (index, job) for index, job in enumerate(self.jobs)}
        self.jobs.clear()
        try:
            completed = as_completed(pending)
            for index in range(len(pending)):
                start = perf_counter_ns()
                future = next(completed)
                position, job = pending[future]
                tx = job[1][0][0].transfer
                if tx.profile:
                    elapsed = perf_counter_ns() - start
                    with tx._lock:
                        tx._counts["seal_ready_drain_groups"] += position > index
                        tx._counts["seal_ready_wait_ns"] += elapsed
                        tx._counts["seal_wait_ns"] += elapsed
                        tx._counts["seal_drain_wait_ns"] += elapsed
                self._complete(job, "drain")
                del pending[future]
        except BaseException as exc:
            self._fail(exc, "wait during ready drain")
        finally:
            self.jobs.extend(job for _, job in pending.values())

    def poll(self, *, drain=False, store=None):
        if drain and self.ready_drain and self.workers > 1:
            self._drain_ready()
        reason = "drain" if drain else "store" if store is not None else "poll"
        for _ in range(len(self.jobs)):
            job = self.jobs.popleft()
            if (drain or job[0].done()
                    or (store is not None and any(item[0].transfer.store is store for item in job[1]))):
                self._complete(job, reason)
            else:
                self.jobs.append(job)
        if self.failure is not None:
            while self.jobs:
                self._complete(self.jobs.popleft())
            raise RuntimeError(f"private decode seal failed ({self.failure})") from self._cause

    def submit(self, tail, op_id, install):
        self.submit_many([(tail, op_id, install)])

    def submit_many(self, updates):
        try:
            self.poll()
            updates = list(updates)
            if any(not self.accepts(tail) or not tail.complete for tail, _, _ in updates):
                raise ValueError("asynchronous seal requires an eligible complete private tail")
            index = 0
            while index < len(updates):
                index += self._submit(updates, index)
        except BaseException as exc:
            self._fail(exc, "submit")
            while self.jobs:
                self._complete(self.jobs.popleft())
            raise

    def _submit(self, updates, index):
        tail = updates[index][0]
        tx = tail.transfer
        store = tx.store
        start = perf_counter_ns() if tx.profile else 0
        limit = store.window_bytes // 4
        if self.max_bytes:
            limit = min(limit, self.max_bytes)
        while self.jobs and (self.pending >= self.depth or self.held + tail.size > limit
                             or store.window_bytes - store.window_used < tail.size):
            waiting = perf_counter_ns() if tx.profile else 0
            if self.workers > 1 and len(self.jobs) > 1:
                wait([job[0] for job in self.jobs], return_when=FIRST_COMPLETED)
                self.poll()
            else:
                self._complete(self.jobs.popleft(), "pressure")
                if self.failure:
                    self.poll()
            if tx.profile:
                with tx._lock:
                    tx._counts["seal_backpressure_waits"] += 1
                    tx._counts["seal_backpressure_ns"] += perf_counter_ns() - waiting
        inline = tail.size > limit
        budget = min(limit - self.held, store.window_bytes - store.window_used)
        available = min(self.depth - self.pending, len(updates) - index)
        count = min(self.batch, available)
        if self.balance and not inline and count > 2 and self.workers > 1:
            available = min(available, budget // tail.size)
            lanes = min(self.workers - len(self.jobs), available // 2)
            if lanes > 1:
                count = min(count, (available + lanes - 1) // lanes)
        allocating = perf_counter_ns() if tx.profile else 0
        items = []
        size = borrowed = 0
        try:
            for i in range(index, index + count):
                page, op_id, install = updates[i]
                if items and (size + page.size > budget or page.transfer._lock is not tx._lock):
                    break
                writer = page.transfer.store
                borrow = getattr(writer, "confirm_created", False) if self.borrow is None else self.borrow
                borrow = borrow and callable(getattr(writer, "begin_sealed_write", None))
                if borrow:
                    page.data = memoryview(page.data).toreadonly()
                    begin = getattr(writer, "begin_decode_write", writer.begin_sealed_write)
                    lease = begin(op_id, page.data)
                    borrowed += page.size
                else:
                    lease = writer.begin_write(op_id, page.size)
                items.append((page, op_id, install, lease))
                size += page.size
                if not borrow:
                    lease.view[:] = page.data
            allocated = perf_counter_ns() if tx.profile else 0
            if not inline:
                if self.executor is None:
                    self.executor = ThreadPoolExecutor(min(self.workers, self.depth), thread_name_prefix="kv-seal")
                future = self.executor.submit(_commit_group, items, perf_counter_ns(), self.affinity)
        except BaseException:
            _abort(items)
            raise
        if inline:
            refs, cost, _, _, _ = _commit_group(items, perf_counter_ns())
            items[0][2](refs[0])
        else:
            self.jobs.append((future, items, size))
            self.held += size
            self.pending += len(items)
        if tx.profile:
            with tx._lock:
                counts = tx._counts
                counts["seal_enqueue_ns"] += perf_counter_ns() - start
                counts["seal_inline" if inline else "seal_submitted"] += len(items)
                counts["seal_groups"] += 1
                counts["seal_prepare_ns"] += allocated - allocating
                counts["seal_group_peak"] = max(counts["seal_group_peak"], len(items))
                if borrowed:
                    counts["seal_borrowed_bytes"] += borrowed
                if size > borrowed:
                    counts["seal_copy_bytes"] += size - borrowed
                counts["seal_peak"] = max(counts["seal_peak"], self.pending)
                counts["seal_held_peak_bytes"] = max(counts["seal_held_peak_bytes"], self.held)
                counts["seal_outstanding_groups_peak"] = max(counts["seal_outstanding_groups_peak"], len(self.jobs))
                if inline:
                    counts["seal_commit_ns"] += cost
        return len(items)

    def drain_store(self, store):
        """Wait for this store's batches. A commit failure still drains every store."""
        self.poll(store=store)

    def drain(self):
        self.poll(drain=True)

    def close(self):
        try:
            self.drain()
        finally:
            if self.executor is not None:
                self.executor.shutdown(wait=True)
                self.executor = None
