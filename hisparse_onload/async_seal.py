"""Seal append-only decode pages off the caller thread, install receipts on the caller."""

from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from hashlib import sha256
import os
from time import perf_counter_ns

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
            expected = getattr(lease, "decode_ref", None)
            if (getattr(ref, "op_id", None) != op_id or ref.size != size
                    or (ref != expected if expected is not None else ref.digest != sha256(payload).hexdigest())):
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


class DeferredSeals:
    def __init__(self):
        self.depth = int(os.getenv("HISPARSE_ASYNC_SEAL_DEPTH", "0"))
        borrow = os.getenv("HISPARSE_SEAL_BORROW")
        if borrow not in (None, "0", "1"):
            raise ValueError("HISPARSE_SEAL_BORROW must be 0 or 1")
        self.borrow = None if borrow is None else borrow == "1"
        self.allow_direct = os.getenv("HISPARSE_DIRECT_ASYNC_SEAL") == "1"
        self.workers = int(os.getenv("HISPARSE_ASYNC_SEAL_WORKERS", "1"))
        if self.depth not in (0, 1, 2, 4, 8, 16, 32, 64) or self.workers not in (1, 2, 4):
            raise ValueError("invalid async seal depth or worker count")
        self.jobs = deque()
        self.executor = None
        self.failure = None
        self.held = 0

    def accepts(self, base):
        if not self.depth or not isinstance(base, PrivateTail) or getattr(base.transfer.store, "durable", True):
            return False
        mode = base.transfer.rh2d_mode
        return mode == "staged" or (mode == "required" and self.allow_direct)

    def _complete(self, job):
        future, tail, install = job
        tx = tail.transfer
        start = perf_counter_ns() if tx.profile else 0
        try:
            while True:
                try:
                    ref, cost = future.result()
                    break
                except BaseException as exc:
                    if future.done():
                        raise
                    self.failure = self.failure or type(exc).__name__
            if ref.size != tail.size:
                raise ValueError("decode seal size changed")
            install(ref)
            if tx.profile:
                with tx._lock:
                    tx._counts["seal_commit_ns"] += cost
                    tx._counts["seal_confirmed"] += 1
        except BaseException as exc:
            if self.failure is None:
                self.failure = type(exc).__name__
        finally:
            self.held -= tail.size
            if tx.profile:
                with tx._lock:
                    tx._counts["seal_wait_ns"] += perf_counter_ns() - start

    def poll(self, *, drain=False, store=None):
        for _ in range(len(self.jobs)):
            job = self.jobs.popleft()
            if drain or (store is not None and job[1].transfer.store is store) or job[0].done():
                self._complete(job)
            else:
                self.jobs.append(job)
        if self.failure is not None:
            while self.jobs:
                self._complete(self.jobs.popleft())
            raise RuntimeError(f"private decode seal failed ({self.failure})")

    def submit(self, tail, op_id, install):
        try:
            self._submit(tail, op_id, install)
        except BaseException as exc:
            self.failure = self.failure or type(exc).__name__
            while self.jobs:
                self._complete(self.jobs.popleft())
            raise

    def _submit(self, tail, op_id, install):
        if not self.accepts(tail) or not tail.complete:
            raise ValueError("asynchronous seal requires an eligible complete private tail")
        tx = tail.transfer
        store = tx.store
        self.poll()
        start = perf_counter_ns() if tx.profile else 0
        while self.jobs and (len(self.jobs) >= self.depth or self.held + tail.size > store.window_bytes // 4
                             or store.window_bytes - store.window_used < tail.size):
            waiting = perf_counter_ns() if tx.profile else 0
            if self.workers > 1 and len(self.jobs) > 1:
                wait([job[0] for job in self.jobs], return_when=FIRST_COMPLETED)
                self.poll()
            else:
                self._complete(self.jobs.popleft())
                if self.failure:
                    self.poll()
            if tx.profile:
                with tx._lock:
                    tx._counts["seal_backpressure_waits"] += 1
                    tx._counts["seal_backpressure_ns"] += perf_counter_ns() - waiting
        borrow = getattr(store, "confirm_created", False) if self.borrow is None else self.borrow
        borrow = borrow and callable(getattr(store, "begin_sealed_write", None))
        if borrow:
            tail.data = memoryview(tail.data).toreadonly()
            begin = getattr(store, "begin_decode_write", store.begin_sealed_write)
            lease = begin(op_id, tail.data)
        else:
            lease = store.begin_write(op_id, tail.size)
        inline = tail.size > store.window_bytes // 4
        try:
            if not borrow:
                lease.view[:] = tail.data
            if not inline:
                if self.executor is None:
                    self.executor = ThreadPoolExecutor(min(self.workers, self.depth), thread_name_prefix="kv-seal")
                future = self.executor.submit(_commit, store, lease, op_id, tail.size)
        except BaseException:
            store.abort(lease)
            raise
        if inline:
            ref, cost = _commit(store, lease, op_id, tail.size)
            install(ref)
        else:
            self.jobs.append((future, tail, install))
            self.held += tail.size
        if tx.profile:
            with tx._lock:
                counts = tx._counts
                counts["seal_enqueue_ns"] += perf_counter_ns() - start
                counts["seal_inline" if inline else "seal_submitted"] += 1
                counts["seal_borrowed_bytes" if borrow else "seal_copy_bytes"] += tail.size
                counts["seal_peak"] = max(counts["seal_peak"], len(self.jobs))
                if inline:
                    counts["seal_commit_ns"] += cost

    def drain_store(self, store):
        """Wait for this private store. An observed commit failure still drains every store."""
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
