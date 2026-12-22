"""Publish a whole private snapshot cohort and retire superseded scopes."""

from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from hashlib import sha256
from threading import Condition, Lock, get_ident, get_native_id
from time import perf_counter_ns


class UnconfirmedWrite(RuntimeError):
    """Retry the same transaction and frozen bytes before advancing this writer."""


class RetirementError(RuntimeError):
    """Deletion failed after publication. Retry drain, never roll back the view."""


@dataclass
class _Generation:
    owner: object
    size: int
    refs: dict
    readers: Counter = field(default_factory=Counter)
    future: object = None
    queued_ns: int = 0


@dataclass(frozen=True)
class _Submission:
    txn: int
    owner: object
    items: tuple
    size: int

    def operations(self):
        return [(f"snapshot-{self.txn}-{i}", data) for i, (_, data) in enumerate(self.items)]


class VersionWriter:
    """One writer per fixed cohort. Keep borrows until all leases and DMA have drained."""

    def __init__(self, store, *, async_retire=True, batch_size=64, max_pending_bytes=64 << 20,
                 max_pending_batches=64, verify_payload=True):
        if (type(batch_size) is not int or not 1 <= batch_size <= 500
                or type(max_pending_bytes) is not int or max_pending_bytes <= 0
                or type(max_pending_batches) is not int or max_pending_batches <= 0):
            raise ValueError("invalid private snapshot limits")
        self._store = store
        self._batch_size = batch_size
        self._byte_limit = max_pending_bytes
        self._batch_limit = max_pending_batches
        self._verify = verify_payload
        self._writer = Lock()
        self._view = Condition()
        self._pool = ThreadPoolExecutor(1, thread_name_prefix="kv-retire") if async_retire else None
        self._queue = deque()
        self._current = self._pending = None
        self._closing = self._closed = False
        self._stats = dict.fromkeys((
            "published_batches", "published_objects", "published_bytes", "write_ns",
            "retired_batches", "retired_objects", "retired_bytes", "retire_ns", "retire_wait_ns",
            "pending_batches", "pending_bytes", "peak_pending_batches", "peak_pending_bytes",
            "backpressure_ns", "backpressure_count", "drain_ns", "last_txn_id", "queries",
            "retries", "recovered_batches", "unconfirmed_batches", "retire_failures", "retire_tid",
            "max_write_ns", "max_retire_ns", "max_backpressure_ns", "retire_queue_ns",
        ), 0)

    @property
    def stats(self):
        with self._view:
            return self._stats.copy()

    @contextmanager
    def borrow_many(self, logical_ids):
        """Pin a single view. The returned sequence follows logical_ids, including duplicates."""
        ids = tuple(logical_ids)
        tid = get_ident()
        with self._view:
            if self._closing:
                raise RuntimeError("writer closing")
            group = self._current
            if group is None:
                raise KeyError("no published snapshots")
            result = [(group.owner.store, group.refs[key]) for key in ids]
            group.readers[tid] += 1
        try:
            yield result
        finally:
            with self._view:
                group.readers[tid] -= 1
                if not group.readers[tid]:
                    del group.readers[tid]
                if not group.readers:
                    self._view.notify_all()

    @contextmanager
    def borrow(self, logical_id):
        with self.borrow_many([logical_id]) as values:
            yield values[0]

    def _retire(self, group):
        start = perf_counter_ns()
        with self._view:
            self._view.wait_for(lambda: not group.readers)
            self._stats["retire_tid"] = get_native_id()
            self._stats["retire_queue_ns"] += start - group.queued_ns
            self._stats["retire_wait_ns"] += perf_counter_ns() - start
        start = perf_counter_ns()
        try:
            group.owner.close(batch_size=self._batch_size)
        except Exception:
            with self._view:
                self._stats["retire_failures"] += 1
            raise
        finally:
            with self._view:
                elapsed = perf_counter_ns() - start
                self._stats["retire_ns"] += elapsed
                self._stats["max_retire_ns"] = max(self._stats["max_retire_ns"], elapsed)
        with self._view:
            self._stats["retired_batches"] += 1
            self._stats["retired_objects"] += len(group.refs)
            self._stats["retired_bytes"] += group.size
            self._stats["pending_batches"] -= 1
            self._stats["pending_bytes"] -= group.size

    def _enqueue(self, group):
        with self._view:
            group.queued_ns = perf_counter_ns()
            self._queue.append(group)
            for kind, amount in (("batches", 1), ("bytes", group.size)):
                key = "pending_" + kind
                self._stats[key] += amount
                self._stats["peak_" + key] = max(self._stats["peak_" + key], self._stats[key])
        if self._pool:
            group.future = self._pool.submit(self._retire, group)
        else:
            self._reap(0, drain=True)

    def _reap(self, reserve, *, drain=False):
        while self._queue:
            group = self._queue[0]
            with self._view:
                pressure = (self._stats["pending_bytes"] + reserve > self._byte_limit
                            or self._stats["pending_batches"] >= self._batch_limit)
                waiting = group.future and not group.future.done()
                if waiting and not (drain or pressure):
                    break
                if group.readers[get_ident()]:
                    raise BufferError("release the outstanding snapshot borrow before waiting")
            start = perf_counter_ns()
            try:
                if group.future:
                    group.future.result()
                else:
                    group.queued_ns = start
                    self._retire(group)
            except Exception as error:
                group.future = None
                raise RetirementError("snapshot retained for retry via drain()") from error
            finally:
                if waiting and pressure and not drain:
                    with self._view:
                        elapsed = perf_counter_ns() - start
                        self._stats["backpressure_ns"] += elapsed
                        self._stats["max_backpressure_ns"] = max(self._stats["max_backpressure_ns"], elapsed)
                        self._stats["backpressure_count"] += 1
            self._queue.popleft()

    def _validate(self, submission, ops, refs, *, verify):
        if len(refs) != len(ops):
            raise ValueError("incomplete snapshot receipt set")
        for ref, (op_id, image) in zip(refs, ops):
            if ref is None or ref.op_id != op_id or ref.size != len(image):
                raise ValueError("missing or misordered snapshot receipt")
            submission.owner.store._check_ref(ref)
            if verify and ref.digest != sha256(image).hexdigest():
                raise ValueError("snapshot payload mismatch")

    def _confirm(self, submission):
        start = perf_counter_ns()
        ops = submission.operations()
        try:
            try:
                refs = submission.owner.put_batch(ops)
                self._validate(submission, ops, refs, verify=self._verify)
            except Exception:
                refs = []
                for op_id, _ in ops:
                    with self._view:
                        self._stats["queries"] += 1
                    refs.append(submission.owner.store.query_commit(op_id))
                self._validate(submission, ops, refs, verify=True)
                with self._view:
                    self._stats["recovered_batches"] += 1
            return _Generation(submission.owner, submission.size,
                               {key: ref for (key, _), ref in zip(submission.items, refs)})
        except Exception as error:
            with self._view:
                self._stats["unconfirmed_batches"] += 1
            raise UnconfirmedWrite(f"unconfirmed snapshot transaction {submission.txn}") from error
        finally:
            with self._view:
                elapsed = perf_counter_ns() - start
                self._stats["write_ns"] += elapsed
                self._stats["max_write_ns"] = max(self._stats["max_write_ns"], elapsed)

    def publish(self, items, *, txn_id=None):
        """Return ordered (private_store, ObjectRef) receipts. Borrow before any physical read."""
        with self._writer:
            if self._closing:
                raise RuntimeError("writer closing")
            frozen = []
            size = 0
            for key, payload in items:
                view = memoryview(payload)
                size += view.nbytes
                if (not view.nbytes or view.nbytes > self._store.window_bytes
                        or size > self._byte_limit or len(frozen) >= self._batch_size):
                    raise ValueError("snapshot exceeds batch, object window or retirement budget")
                frozen.append((key, payload if type(payload) is bytes else bytes(view)))
            frozen = tuple(frozen)
            keys = {key for key, _ in frozen}
            previous = self._current
            if not keys or len(keys) != len(frozen) or (previous and previous.refs.keys() != keys):
                raise ValueError("expected one snapshot per member of a fixed cohort")
            last = self._stats["last_txn_id"]
            if txn_id is None:
                txn_id = self._pending.txn if self._pending else last + 1
            if type(txn_id) is not int or txn_id <= 0 or txn_id < last:
                raise ValueError("invalid or stale transaction id")
            if previous and not self._pool and txn_id != last:
                with self._view:
                    if previous.readers[get_ident()]:
                        raise BufferError("release the current snapshot borrow before synchronous publication")
            if self._pending:
                if self._pending.txn != txn_id or self._pending.items != frozen:
                    raise UnconfirmedWrite("retry the pending transaction with identical inputs")
                with self._view:
                    self._stats["retries"] += 1
            elif txn_id == last:
                if (tuple(previous.refs) != tuple(key for key, _ in frozen)
                        or any(previous.refs[key].digest != sha256(data).hexdigest() for key, data in frozen)):
                    raise ValueError("transaction id reused with different inputs")
                return [(previous.owner.store, ref) for ref in previous.refs.values()]
            else:
                if previous:
                    self._reap(previous.size)
                self._pending = _Submission(txn_id, self._store.private_request(), frozen, size)
            group = self._confirm(self._pending)
            with self._view:
                self._current = group
                self._pending = None
                self._stats["published_batches"] += 1
                self._stats["published_objects"] += len(frozen)
                self._stats["published_bytes"] += size
                self._stats["last_txn_id"] = txn_id
            if previous:
                self._enqueue(previous)
            return [(group.owner.store, ref) for ref in group.refs.values()]

    def _drain(self):
        start = perf_counter_ns()
        try:
            self._reap(0, drain=True)
        finally:
            with self._view:
                self._stats["drain_ns"] += perf_counter_ns() - start

    def drain(self):
        """Wait for retired cohorts. The current published cohort stays readable."""
        with self._writer:
            self._drain()

    def close(self):
        """Stop admission and drain every scope. Retry close after a transient failure."""
        with self._writer:
            if self._closed:
                return
            with self._view:
                self._closing = True
            self._drain()
            if self._pending:
                group = self._confirm(self._pending)
                self._pending = None
                self._enqueue(group)
                self._drain()
            if self._current:
                group, self._current = self._current, None
                self._enqueue(group)
                self._drain()
            if self._pool:
                self._pool.shutdown(wait=True)
            self._closed = True
