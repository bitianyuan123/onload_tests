"""Bounded retirement of obsolete private versions and sealed request scopes."""

from collections import Counter, deque
from concurrent.futures import Future
from dataclasses import dataclass
import os
from threading import Condition, Thread
from time import perf_counter_ns, sleep, thread_time_ns

from .ops import DrainError, _quarantined


@dataclass(slots=True)
class _Work:
    scope: object
    ref: object
    nbytes: int
    objects: int
    action: object = None
    future: Future | None = None
    timestamp: int = 0


class PrivateRetirement:
    """One ordered, single-writer domain. Only submit detached, fully drained references."""

    @classmethod
    def from_env(cls):
        cap = int(os.getenv("HISPARSE_RETIRE_BYTES", "0"))
        if not cap:
            return None
        return cls(cap, batch_size=int(os.getenv("HISPARSE_RETIRE_BATCH", "64")),
                   max_age_us=int(os.getenv("HISPARSE_RETIRE_MAX_US", "2000")),
                   retry_limit=int(os.getenv("HISPARSE_RETIRE_RETRIES", "1")))

    def __init__(self, capacity_bytes, *, batch_size=64, max_age_us=2000, retry_limit=1):
        if any(type(v) is not int for v in (capacity_bytes, batch_size, max_age_us, retry_limit)):
            raise ValueError("integer private retirement parameters required")
        if not (0 < capacity_bytes < 1 << 63 and 1 <= batch_size <= 500 and
                0 <= max_age_us <= 1_000_000 and 0 <= retry_limit <= 8):
            raise ValueError("invalid private retirement capacity, batch, age or retry limit")
        self.capacity = capacity_bytes
        self.batch = batch_size
        self.max_jobs = 4 * batch_size
        self.age_ns = max_age_us * 1000
        self.retries = retry_limit
        self._queue = deque()
        self._pending = Counter()
        self._closing = set()
        self._errors = {}
        self._counts = Counter(dict.fromkeys("""
            submitted_objects completed_objects submitted_bytes completed_bytes submitted_scopes completed_scopes
            superseded_objects discard_batches discard_calls close_calls retries failures pending_bytes
            pending_objects pending_scopes pending_jobs peak_bytes peak_objects peak_scopes peak_jobs oldest_us queue_wait_ns
            backpressure_ns backpressure_events worker_ns thread_cpu_ns discard_ns close_ns drain_ns
            inline_scopes inline_objects quarantined_bytes quarantined_objects quarantined_scopes
        """.split(), 0))
        self._changed = Condition()
        self._flush = self._closed = False
        self._worker = None

    def _check(self, scope):
        if self._closed or scope in self._closing:
            raise RuntimeError("private retirement closed")
        if self._errors:
            raise next(iter(self._errors.values()))

    def _enqueue(self, item):
        scope = item.scope
        with self._changed:
            self._check(scope)
            if self._worker is None:
                worker = Thread(target=self._run, name="kv-retire", daemon=True)
                worker.start()
                self._worker = worker
            counts = self._counts
            if counts["pending_jobs"] >= self.max_jobs or counts["pending_bytes"] + item.nbytes > self.capacity:
                start = perf_counter_ns()
                counts["backpressure_events"] += 1
                self._flush = True
                self._changed.notify_all()
                self._changed.wait_for(lambda: self._closed or self._errors or (
                    counts["pending_jobs"] < self.max_jobs and counts["pending_bytes"] + item.nbytes <= self.capacity))
                counts["backpressure_ns"] += perf_counter_ns() - start
                self._check(scope)
            item.timestamp = perf_counter_ns()
            if item.future is not None:
                self._closing.add(scope)
                self._flush = True
            else:
                counts["superseded_objects"] += 1
            self._pending[scope] += 1
            counts["pending_jobs"] += 1
            counts["peak_jobs"] = max(counts["peak_jobs"], counts["pending_jobs"])
            for name, size in (("bytes", item.nbytes), ("objects", item.objects), ("scopes", int(item.future is not None))):
                counts["submitted_" + name] += size
                counts["pending_" + name] += size
                counts["peak_" + name] = max(counts["peak_" + name], counts["pending_" + name])
            self._queue.append(item)
            if len(self._queue) in (1, self.batch) or self._flush:
                self._changed.notify_all()

    def discard(self, scope, ref):
        if ref.size <= 0:
            raise ValueError("private reference must have a positive size")
        if ref.size > self.capacity:
            self.drain(scope)
            with self._changed:
                self._check(scope)
                self._counts["inline_objects"] += 1
            return scope.discard(ref)
        self._enqueue(_Work(scope, ref, ref.size, 1))

    def finish(self, scope, nbytes, objects, action):
        """Close only after all older discards for this scope. Return the caller's result."""
        if nbytes < 0 or objects < 0:
            raise ValueError("negative private scope accounting")
        future = Future()
        future.set_running_or_notify_cancel()
        if nbytes > self.capacity:
            self.drain(scope)
            with self._changed:
                self._check(scope)
                self._counts["inline_scopes"] += 1
            try:
                future.set_result(action())
            except BaseException as exc:
                future.set_exception(exc)
        else:
            self._enqueue(_Work(scope, None, nbytes, objects, action, future))
        return future

    def _next(self):
        with self._changed:
            self._changed.wait_for(lambda: self._queue or self._closed)
            if not self._queue:
                return None
            if not self._flush and len(self._queue) < self.batch and self.age_ns:
                remaining = self._queue[0].timestamp + self.age_ns - perf_counter_ns()
                if remaining > 0:
                    self._changed.wait_for(lambda: self._flush or len(self._queue) >= self.batch,
                                           timeout=remaining / 1e9)
            first = self._queue.popleft()
            grouped = {first.scope: [first]}
            if first.future is None:
                for _ in range(self.batch - 1):
                    if not self._queue or self._queue[0].future is not None:
                        break
                    other = self._queue.popleft()
                    grouped.setdefault(other.scope, []).append(other)
            if not self._queue:
                self._flush = False
            return grouped

    def _call(self, name, action):
        for attempt in range(self.retries + 1):
            self._counts[name + "_calls"] += 1
            try:
                return action()
            except (OSError, BufferError, RuntimeError) as exc:
                if (attempt == self.retries or isinstance(exc, DrainError) or type(exc).__name__ == "CommitConflict"
                        or getattr(exc, "host_cache_drain_unknown", False)
                        or getattr(exc, "device_gather_drain_unknown", False)):
                    raise
                self._counts["retries"] += 1
                sleep(min(0.0001 * (1 << attempt), 0.005))

    def _process(self, scope, items):
        first = items[0]
        start, cpu = perf_counter_ns(), thread_time_ns()
        error, outcome = self._errors.get(scope), None
        name = "close" if first.future is not None else "discard"
        if error is None:
            try:
                if first.future is not None:
                    outcome = self._call(name, first.action)
                else:
                    self._counts["discard_batches"] += 1
                    discard = getattr(scope, "discard_batch", None)
                    if callable(discard):
                        refs = tuple(item.ref for item in items)
                        self._call(name, lambda: discard(refs))
                    else:
                        for item in items:
                            self._call(name, lambda item=item: scope.discard(item.ref))
            except BaseException as exc:
                error = exc
        elapsed_cpu = thread_time_ns() - cpu
        elapsed = perf_counter_ns() - start
        with self._changed:
            counts = self._counts
            counts[name + "_ns"] += elapsed
            counts["worker_ns"] += elapsed
            counts["thread_cpu_ns"] += elapsed_cpu
            counts["oldest_us"] = max(counts["oldest_us"], (start - first.timestamp) // 1000)
            counts["queue_wait_ns"] += sum(start - i.timestamp for i in items)
            if error is not None:
                if scope not in self._errors:
                    self._errors[scope] = error
                    counts["failures"] += 1
                _quarantined.append((scope, items))
            for key, size in (("bytes", sum(i.nbytes for i in items)), ("objects", sum(i.objects for i in items)),
                              ("scopes", int(first.future is not None))):
                counts["pending_" + key] -= size
                counts[("completed_" if error is None else "quarantined_") + key] += size
            counts["pending_jobs"] -= len(items)
            self._pending[scope] -= len(items)
            if not self._pending[scope]:
                del self._pending[scope]
            if not self._pending:
                self._flush = False
            if first.future is not None:
                self._closing.remove(scope)
            self._changed.notify_all()
        if first.future is not None:
            if error is None:
                first.future.set_result(outcome)
            else:
                first.future.set_exception(error)

    def _run(self):
        while grouped := self._next():
            for scope, items in grouped.items():
                self._process(scope, items)
            del grouped, scope, items

    def drain(self, scope=None):
        def done():
            return not self._pending if scope is None else scope not in self._pending

        with self._changed:
            if not done():
                start = perf_counter_ns()
                self._flush = True
                self._changed.notify_all()
                self._changed.wait_for(done)
                self._counts["drain_ns"] += perf_counter_ns() - start
            error = next(iter(self._errors.values()), None) if scope is None else self._errors.get(scope)
            if error is not None:
                raise error

    def close(self):
        with self._changed:
            if self._closed:
                return
            self._flush = self._closed = True
            self._changed.notify_all()
        try:
            self.drain()
        finally:
            if self._worker:
                self._worker.join()

    def stats(self):
        with self._changed:
            return dict(self._counts, capacity_bytes=self.capacity, batch_size=self.batch, max_jobs=self.max_jobs,
                        max_age_us=self.age_ns // 1000, retry_limit=self.retries)
