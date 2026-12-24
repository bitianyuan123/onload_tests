"""Experimental A-initiated reads from already leased immutable B extents."""

from bisect import bisect_right
from collections import defaultdict, deque
from dataclasses import dataclass
from heapq import heapreplace
from math import isfinite
import os
from threading import Event, Lock
from time import monotonic, perf_counter_ns

from .multirail import Completion, PostRejected
from .ops import DrainError, _quarantined
from .rail_plan import (
    WriteRequest, _bounded_integer, _contiguous_groups, _destination_order, _stripes, _work_requests,
)
from .routing import affinity_rail, current_request


class ReadCompletionError(DrainError):
    def __init__(self, status):
        self.status = status
        super().__init__(f"URMA READ completion failed (status={status})")


@dataclass(frozen=True, slots=True)
class ReadResult:
    nbytes: int
    wrs: int
    sges: int
    posts: int
    completions: int
    by_rail: dict
    native_plan: bool = False
    plan_ns: int = 0
    timing: dict | None = None
    inferred_cqes: int = 0
    inferred_bytes: int = 0
    native_issue: bool = False
    thread_issue: bool = False


def _plan(spans, source_bytes, destination_bytes, rails, max_wr_bytes, max_dst_sge, threshold,
          *, contiguous=False, next_rail=0, fanout=False):
    if not 1 <= len(spans) <= 4096:
        raise ValueError("expected 1..4096 READ spans")
    ordered, total = _destination_order(spans, source_bytes, destination_bytes)
    if total > max_wr_bytes * 65536:
        raise ValueError("READ plan exceeds WR budget")
    # A READ has a contiguous remote source, dual to a WRITE's contiguous remote destination.
    transposed = [(local, remote, size) for remote, local, size in ordered]
    if fanout:
        # Repeating a remote source is safe. Local targets were checked for overlap above.
        runs = sorted(transposed, key=lambda part: part[1])
    else:
        runs, _ = _destination_order(transposed, destination_bytes, source_bytes)
    return _route(runs, total, rails, max_wr_bytes, max_dst_sge, threshold, contiguous, next_rail)


def _route(runs, total, rails, max_wr_bytes, max_dst_sge, threshold, contiguous, next_rail, requests=None):
    count = min(len(rails), total) if total >= threshold else 1
    home = 0
    if contiguous and count == 1 and len(rails) > 1:
        request_id = current_request()
        home = next_rail if request_id is None else affinity_rail(request_id, len(rails))
    if requests is None:
        requests = tuple(_work_requests(home, runs, max_wr_bytes, max_dst_sge))
    elif home:
        requests = tuple(WriteRequest(home, w.dst_offset, w.src_sges, w.nbytes) for w in requests)
    if count > 1:
        requests = _balance(requests, count, total, runs, max_wr_bytes, max_dst_sge, contiguous)
    if len(requests) > 65536:
        raise ValueError("READ plan exceeds WR budget")
    return requests


def _balance(requests, count, total, runs, max_wr_bytes, max_dst_sge, contiguous):
    # Preserve complete scatter lists whenever they already cover balanced byte stripes.
    target = (total + count - 1) // count
    if contiguous and len(requests) >= count:
        groups = tuple(_contiguous_groups((wr.nbytes for wr in requests), count))
        # Keep complete scatter lists in source order within 12.5% of the ideal per-rail load.
        if max(n for _, _, n in groups) <= target + target // 8:
            return tuple(WriteRequest(i, w.dst_offset, w.src_sges, w.nbytes)
                         for i, (start, end, _) in enumerate(groups) for w in requests[start:end])
    if len(requests) >= count and max(w.nbytes for w in requests) <= target:
        loads = [(0, i) for i in range(count)]
        placed = []
        for w in sorted(requests, key=lambda wr: -wr.nbytes):
            load, i = loads[0]
            if load + w.nbytes > target:
                break
            placed.append(WriteRequest(i, w.dst_offset, w.src_sges, w.nbytes))
            heapreplace(loads, (load + w.nbytes, i))
        else:
            return tuple(placed)
    return tuple(wr for rail, parts in _stripes(runs, total, range(count))
                 for wr in _work_requests(rail, parts, max_wr_bytes, max_dst_sge))


class RegisteredReadSession:
    """Dedicated A queues and local destination. One serialized producer, no RPC fallback."""

    def __init__(self, group, *, rails, source_bytes, destination_bytes, generation, is_live,
                 wait_reusable, max_wr_bytes, queue_depth, max_dst_sge=1, post_chain=1,
                 stripe_threshold_bytes=1, timeout_s=30.0, batch_routing="legacy", zero_length_read_cqe=False, _timing=None, native_default=False):
        self._rails = tuple(rails)
        if (isinstance(rails, (str, bytes)) or not 1 <= len(self._rails) <= 256
                or any(type(name) is not str or not name for name in self._rails)
                or len(set(self._rails)) != len(self._rails)):
            raise ValueError("expected distinct READ connections")
        if getattr(group, "read_rails", None) != self._rails:
            raise ValueError("expected a dedicated registered READ group on the same rails")
        if not callable(is_live) or not callable(wait_reusable):
            raise ValueError("local authorization and consumer fences are required")
        if type(timeout_s) not in (int, float) or not isfinite(timeout_s) or timeout_s <= 0:
            raise ValueError("expected positive timeout")
        if batch_routing not in ("legacy", "contiguous"):
            raise ValueError("unknown READ batch_routing")
        if type(zero_length_read_cqe) is not bool:
            raise ValueError("zero_length_read_cqe must be an explicit provider capability")
        self._implicit_length = zero_length_read_cqe
        self._contiguous = batch_routing == "contiguous"
        self._next_rail = 0
        self._starts = None
        if isinstance(source_bytes, tuple):
            if not 1 <= len(source_bytes) <= 64:
                raise ValueError("expected 1..64 imported source objects")
            self._sizes = tuple(_bounded_integer(n, "source size", 1) for n in source_bytes)
            self._starts = []
            end = 0
            for size in self._sizes:
                self._starts.append(end)
                end += size + 1  # A gap prevents coalescing across a registration boundary.
            source_bytes = end - 1
        self._source = _bounded_integer(source_bytes, "source_bytes", 1)
        self._destination = _bounded_integer(destination_bytes, "destination_bytes", 1)
        self._generation = _bounded_integer(generation, "generation", 1)
        self._max_bytes = _bounded_integer(max_wr_bytes, "max_wr_bytes", 1)
        self._depth = _bounded_integer(queue_depth, "queue_depth", 1)
        self._max_sge = _bounded_integer(max_dst_sge, "max_dst_sge", 1)
        self._chain = _bounded_integer(post_chain, "post_chain", 1)
        self._threshold = _bounded_integer(stripe_threshold_bytes, "stripe_threshold_bytes", 1)
        if self._max_sge > 6 or self._chain > 32 or self._max_bytes >= 1 << 32:
            raise ValueError("READ limits exceed the native ABI")
        self._native_plan = None
        planner = os.getenv("HISPARSE_READ_PLANNER", "native" if native_default else "python")
        if planner == "native":
            from _hisparse_read_plan import plan
            self._native_plan = plan
        elif planner != "python":
            raise ValueError("expected python or native READ planner")
        timing = os.getenv("HISPARSE_READ_TIMING", "0") if _timing is None else _timing
        if timing not in ("0", "1"):
            raise ValueError("expected HISPARSE_READ_TIMING=0 or 1")
        self._timing = timing == "1"
        self._issuer = None
        issuer = os.getenv("HISPARSE_READ_ISSUER", "native" if native_default else "python")
        worker = os.getenv("HISPARSE_READ_THREAD", "0")
        if worker not in ("0", "1") or worker == "1" and issuer != "native":
            raise ValueError("READ thread requires a native issuer")
        if issuer == "native":
            from .native_read_issuer import NativeIssuer
            self._issuer = NativeIssuer(group, self._starts, self._depth, self._chain, self._implicit_length, self._timing)
        elif issuer != "python":
            raise ValueError("expected python or native READ issuer")
        self._live = is_live
        self._reuse = wait_reusable
        self._group = group
        self._timeout = timeout_s
        self._next = 1
        self._lock = Lock()
        self._stop = Event()
        self._unsafe = self._closed = False

    def _authorized(self):
        return not self._stop.is_set() and self._live(self._generation) is True

    def _check(self):
        if not self._authorized():
            raise PermissionError("READ grant is no longer live")

    @staticmethod
    def _remaining(deadline):
        left = deadline - monotonic()
        if left <= 0:
            raise TimeoutError("READ deadline expired")
        return left

    def _fence(self, deadline):
        if self._reuse(timeout_s=self._remaining(deadline)) is not None:
            raise DrainError("previous consumer still owns the destination")

    def _quarantine(self):
        self._stop.set()
        self._unsafe = True
        _quarantined.append(self)

    def _indexed_spans(self, spans):
        if not 1 <= len(spans) <= 4096:
            raise ValueError("expected 1..4096 object READ spans")
        flat = []
        for i, offset, dst, n in spans:
            i = _bounded_integer(i, "source index", 0)
            offset = _bounded_integer(offset, "source offset", 0)
            n = _bounded_integer(n, "length", 1)
            if i >= len(self._sizes) or offset + n > self._sizes[i]:
                raise ValueError("READ exceeds one imported source")
            flat.append((self._starts[i] + offset, _bounded_integer(dst, "destination", 0), n))
        return flat

    def _requests(self, spans, fanout):
        self._planned_natively = False
        self._packed_count = 0
        if self._native_plan is not None:
            compact = self._issuer is not None
            routing = ()
            if compact:
                home = self._next_rail
                request_id = current_request() if self._contiguous and len(self._rails) > 1 else None
                if request_id is not None:
                    home = affinity_rail(request_id, len(self._rails))
                routing = len(self._rails), self._threshold, self._contiguous, home
            try:
                runs, total, requests = self._native_plan(
                    spans, self._sizes if self._starts is not None else None, self._source, self._destination,
                    self._max_bytes, self._max_sge, fanout, None if compact else WriteRequest, *routing)
            except NotImplementedError:
                pass
            else:
                self._planned_natively = True
                if compact:
                    self._packed_count = runs
                    return requests
                return _route(runs, total, self._rails, self._max_bytes, self._max_sge, self._threshold,
                              self._contiguous, self._next_rail, requests)
        if self._starts is not None:
            spans = self._indexed_spans(spans)
        return _plan(spans, self._source, self._destination, self._rails, self._max_bytes, self._max_sge,
                     self._threshold, contiguous=self._contiguous, next_rail=self._next_rail, fanout=fanout)

    def read(self, spans, *, generation, fanout=False):
        """Use (src, dst, n) for one extent or (index, src, dst, n) for a tuple of extents."""
        if type(generation) is not int or generation != self._generation or type(fanout) is not bool:
            raise PermissionError("wrong READ generation")
        timing = None
        if self._timing:
            timing = dict(post_ns=0, cq_wait_ns=0, cq_process_ns=0, cq_wait_calls=0)
            lock_start = perf_counter_ns()
        with self._lock:
            if timing is not None:
                timing["session_lock_ns"] = perf_counter_ns() - lock_start
            self._check()
            deadline = monotonic() + self._timeout
            started = perf_counter_ns()
            requests = self._requests(spans, fanout)
            plan_ns = perf_counter_ns() - started
            count = self._packed_count or len(requests)
            if self._next + count > 1 << 64:
                raise OverflowError("rotate exhausted READ session")
            if timing is not None:
                reuse_start = perf_counter_ns()
            self._fence(deadline)
            if timing is not None:
                timing["reuse_ns"] = perf_counter_ns() - reuse_start
            self._check()
            try:
                if self._issuer is not None:
                    result = self._native_transfer(requests, count, deadline, plan_ns, timing)
                else:
                    result = self._transfer(requests, deadline, plan_ns, timing)
            except BaseException as exc:
                self._quarantine()
                raise DrainError("READ could not be confirmed, retain both registrations and source lease") from exc
            if isinstance(result, Exception):
                raise result
            self._check()
            if self._contiguous and len(result.by_rail) == 1 and current_request() is None:
                self._next_rail = (self._next_rail + 1) % len(self._rails)
            return result

    def _native_transfer(self, requests, count, deadline, plan_ns, timing):
        first = self._next
        self._next += count
        (failure, status, moved, calls, completed, sges, inferred, inferred_bytes, polls, nonempty, batches,
         waits, pack_ns, post_ns, wait_ns, process_ns) = self._issuer.run(
            requests, first, deadline, self._authorized, ReadCompletionError)
        if timing is not None:
            start = perf_counter_ns()
        if completed and self._group.wait_visible(timeout_s=self._remaining(deadline)) is not None:
            raise DrainError("READ data visibility unknown")
        if timing is not None:
            timing.update(visible_ns=perf_counter_ns() - start, post_ns=post_ns, cq_wait_ns=wait_ns,
                          cq_process_ns=process_ns, cq_wait_calls=batches, cq_polls=polls,
                          cq_nonempty=nonempty, cq_empty=polls - nonempty, cq_activity_waits=waits,
                          issuer_pack_ns=pack_ns, **self._issuer.stats)
        self._remaining(deadline)
        if failure == 1:
            return PostRejected(f"native READ suffix rejected: {status}")
        if failure == 2:
            return PermissionError("READ grant revoked during submission")
        if failure or completed != count:
            raise DrainError("incomplete native READ")
        by_rail = {name: n for name, n in zip(self._rails, moved, strict=True) if n}
        return ReadResult(sum(moved), count, sges, calls, completed, by_rail,
                          self._planned_natively, plan_ns, timing, inferred, inferred_bytes, native_issue=True,
                          thread_issue=self._issuer.threaded)

    def _queue_snapshot(self):
        snapshot = getattr(self._group, "queue_stats", None)
        if snapshot is not None:
            try:
                counts = snapshot()
            except RuntimeError:  # Group opened without queue statistics.
                return None
            if isinstance(counts, dict):
                return counts

    def _transfer(self, requests, deadline, plan_ns, timing):
        before = self._queue_snapshot() if timing is not None else None
        if len(self._rails) == 1:
            waiting = {self._rails[0]: deque(requests)}
        else:
            waiting = defaultdict(deque)
            for wr in requests:
                waiting[self._rails[wr.rail]].append(wr)
        pending, credits, moved = {}, dict.fromkeys(waiting, 0), {}
        starts = self._starts
        single_source = starts is not None and len(starts) == 1
        posts = completed = sges = inferred = inferred_bytes = 0
        failure = None
        while pending or (waiting and failure is None):
            for rail in tuple(waiting):
                queue = waiting[rail]
                while queue and credits[rail] < self._depth and failure is None:
                    if self._stop.is_set() or self._live(self._generation) is not True:
                        failure = PermissionError("READ grant revoked during submission")
                        break
                    self._remaining(deadline)
                    n = min(len(queue), self._chain, self._depth - credits[rail])
                    batch = []
                    for _ in range(n):
                        wr = queue.popleft()
                        remote = wr.dst_offset
                        if single_source:
                            remote = 0, remote
                        elif starts is not None:
                            index = bisect_right(starts, remote) - 1
                            remote = index, remote - starts[index]
                        pending[self._next] = wr
                        batch.append((rail, self._next, wr.src_sges, remote))
                        self._next += 1
                    if timing is not None:
                        start = perf_counter_ns()
                    try:
                        accepted, reason = self._group.post_chain(batch)
                    except PostRejected as exc:
                        accepted, reason = 0, str(exc)
                    if timing is not None:
                        timing["post_ns"] += perf_counter_ns() - start
                    if (type(accepted) is not int or not 0 <= accepted <= n
                            or (accepted == n and reason is not None)
                            or (accepted < n and type(reason) is not str)):
                        raise DrainError("unknown READ prefix")
                    posts += 1
                    credits[rail] += accepted
                    if accepted < n:
                        for number in range(self._next - n + accepted, self._next):
                            del pending[number]
                        failure = PostRejected(reason)
                if not queue:
                    del waiting[rail]
            if pending:
                if timing is not None:
                    start = perf_counter_ns()
                events = self._group.wait_completions(timeout_s=self._remaining(deadline))
                if timing is not None:
                    received = perf_counter_ns()
                    timing["cq_wait_ns"] += received - start
                    timing["cq_wait_calls"] += 1
                if not events:
                    raise DrainError("empty READ completion batch")
                for event in events:
                    if (not isinstance(event, Completion) or type(event.wr_id) is not int
                            or type(event.status) is not int or type(event.completed_bytes) is not int):
                        raise DrainError("invalid READ completion")
                    if event.status != 0:
                        raise ReadCompletionError(event.status)
                    wr = pending.pop(event.wr_id, None)
                    if wr is None or self._rails[wr.rail] != event.rail:
                        raise DrainError("unexpected READ completion")
                    if event.completed_bytes != wr.nbytes:
                        if event.completed_bytes or not self._implicit_length:
                            raise DrainError("unexpected READ completion length")
                        inferred += 1
                        inferred_bytes += wr.nbytes
                    completed += 1
                    sges += len(wr.src_sges)
                    moved[event.rail] = moved.get(event.rail, 0) + wr.nbytes
                    credits[event.rail] -= 1
                if timing is not None:
                    timing["cq_process_ns"] += perf_counter_ns() - received
        if timing is not None:
            start = perf_counter_ns()
        if completed and self._group.wait_visible(timeout_s=self._remaining(deadline)) is not None:
            raise DrainError("READ data visibility unknown")
        if timing is not None:
            timing["visible_ns"] = perf_counter_ns() - start
            if before is not None:
                after = self._queue_snapshot()
                if after is not None and "poll_calls" in after and "empty_polls" in after:
                    polls = after["poll_calls"] - before.get("poll_calls", 0)
                    empty = after["empty_polls"] - before.get("empty_polls", 0)
                    timing.update(cq_polls=polls, cq_empty=empty, cq_nonempty=polls - empty,
                                  cq_activity_waits=after.get("activity_waits", 0) - before.get("activity_waits", 0))
        self._remaining(deadline)
        return failure or ReadResult(sum(moved.values()), len(requests), sges, posts, completed, moved,
                                     self._planned_natively, plan_ns, timing, inferred, inferred_bytes)

    @property
    def rails(self):
        return self._rails

    def queue_stats(self):
        with self._lock:
            if self._closed or self._unsafe:
                raise RuntimeError("READ queue is unavailable")
            return self._group.queue_stats()

    def close(self):
        self._stop.set()
        with self._lock:
            if self._unsafe:
                raise DrainError("quarantined READ session requires external drain and revocation")
            if self._closed:
                return
            try:
                self._fence(monotonic() + self._timeout)
                if self._group.release() is not None:
                    raise DrainError("READ revocation unconfirmed")
            except BaseException as exc:
                self._quarantine()
                raise DrainError("READ revocation failed") from exc
            self._issuer = None
            self._closed = True


def open_read_session(reg, *, source_bytes, rails, read_library, generation, is_live, wait_reusable,
                      max_wr_bytes, queue_depth, max_dst_sge=1, post_chain=1, cq_batch=16, spin_polls=0,
                      stats=None, stripe_threshold_bytes=1, timeout_s=30.0, batch_routing="legacy",
                      zero_length_read_cqe=False, native_default=False):
    """Take ownership of one site registration, including on failed construction."""
    from collections.abc import Mapping
    from .urma_read_queue import open_registered_read_group

    timing = os.getenv("HISPARSE_READ_TIMING", "0")
    if timing == "1" and stats is None:
        from .urma_owner import OwnerQueueStats
        stats = OwnerQueueStats()
    group = open_registered_read_group(
        reg, source_bytes=source_bytes, rails=rails, read_library=read_library, post_chain=post_chain,
        cq_batch=cq_batch, spin_polls=spin_polls, stats=stats)
    try:
        destination_bytes = reg["destination_bytes"] if isinstance(reg, Mapping) else reg.destination_bytes
        return RegisteredReadSession(
            group, rails=group.read_rails, source_bytes=source_bytes, destination_bytes=destination_bytes,
            generation=generation, is_live=is_live, wait_reusable=wait_reusable, max_wr_bytes=max_wr_bytes,
            queue_depth=queue_depth, max_dst_sge=max_dst_sge, post_chain=post_chain,
            stripe_threshold_bytes=stripe_threshold_bytes, timeout_s=timeout_s, batch_routing=batch_routing,
            zero_length_read_cqe=zero_length_read_cqe, _timing=timing, native_default=native_default)
    except BaseException:
        group.release()
        raise
