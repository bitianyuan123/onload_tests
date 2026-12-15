"""Overlap independent required-mode device writes within a request and layer."""

from contextlib import nullcontext
import os
from threading import Condition, Lock
from time import perf_counter_ns

from .layout import compile_spans
from .ops import DrainError
from .routing import request_scope


def configured_pipeline(store):
    depth = os.getenv("HISPARSE_DIRECT_DEPTH", "1")
    if depth not in ("1", "2", "4", "8"):
        raise ValueError("HISPARSE_DIRECT_DEPTH must be 1, 2, 4 or 8")
    if depth == "1":
        return None
    if os.getenv("HISPARSE_DIRECT_CONCURRENT") != "1":
        raise ValueError("set HISPARSE_DIRECT_CONCURRENT=1 only after verifying nonblocking multi-group "
                         "binding, independent destination exports and isolated or demultiplexed CQs")
    return DirectPipeline(int(depth), store.window_bytes)


def _ranges(tensor, spans):
    if len(spans) > 4096 or not callable(getattr(tensor, "data_ptr", None)):
        return None
    base = tensor.data_ptr()
    if type(base) is not int or base <= 0:
        return None
    return sorted((base + off, base + off + size) for _, off, size in spans.tolist())


def _overlaps(left, right):
    if left is None or right is None:
        return True
    i = j = 0
    while i < len(left) and j < len(right):
        if left[i][1] <= right[j][0]:
            i += 1
        elif right[j][1] <= left[i][0]:
            j += 1
        else:
            return True
    return False


class DirectPipeline:
    """Shared across for_store copies. Never wait for budget while holding undrained work."""

    def __init__(self, depth, window):
        self.depth = depth
        self.window = window
        self._changed = Condition(Lock())
        self._grants = {}
        self._used = 0
        self._active = 0
        self._unsafe = False

    def _reserve(self, size, count, ranges):
        with self._changed:
            while True:
                if self._unsafe:
                    raise DrainError("restart the worker after an unconfirmed direct write")
                if (count <= self.depth - self._active and size <= self.window - self._used and
                        not any(_overlaps(ranges, r) for r in self._grants.values())):
                    key = object()
                    self._grants[key] = ranges
                    self._used += size
                    self._active += count
                    return key
                self._changed.wait()

    def _run(self, transfer, plans, size, ranges, planning, reason, request_id):
        start = perf_counter_ns() if transfer.profile else 0
        key = self._reserve(size, len(plans), ranges)
        pending = []
        failure = None
        try:
            reserved = perf_counter_ns() if transfer.profile else 0
            scope = request_scope(request_id) if request_id is not None and transfer.request_affinity else nullcontext()
            with scope:
                try:
                    for plan in plans:
                        pending.append(transfer._submit_rh2d(plan, perf_counter_ns() if transfer.profile else 0))
                except BaseException as exc:
                    failure = exc
                for ticket in pending:
                    try:
                        transfer._finish_rh2d(ticket, deferred=True)
                    except BaseException as exc:
                        if failure is None or isinstance(exc, DrainError):
                            failure = exc
                if failure is not None:
                    raise failure
        finally:
            with self._changed:
                if isinstance(failure, DrainError):
                    self._unsafe = True
                else:
                    del self._grants[key]
                    self._used -= size
                    self._active -= len(plans)
                self._changed.notify_all()
            if transfer.profile:
                with transfer._lock:
                    counts = transfer._counts
                    counts["read_direct_groups"] += 1
                    counts["read_direct_pages" if len(pending) > 1 else "read_direct_serial_pages"] += len(pending)
                    counts["read_direct_peak_depth"] = max(counts["read_direct_peak_depth"], len(pending))
                    counts["read_direct_plan_ns"] += planning
                    counts["read_direct_reserve_ns"] += reserved - start
                    counts["read_direct_failed_groups"] += int(failure is not None)
                    if reason:
                        counts["read_direct_" + reason] += 1

    def gather(self, transfer, items, stream, request_id):
        depth = self.depth if isinstance(request_id, str) and request_id else 1
        budget = min(self.window, transfer.store.window_bytes)
        plans, size, planning = [], 0, 0
        for item in items:
            ref, tensor, src_layout, dst_layout, pairs = item
            if not len(pairs):
                compile_spans(src_layout, dst_layout, pairs, ref.size, 0)
                continue
            if ref.size > budget:
                raise BufferError("direct read object exceeds the shared pipeline window")
            start = perf_counter_ns() if transfer.profile else 0
            plan = transfer._plan_rh2d(*item, stream)
            current = _ranges(tensor, plan[2])
            reason = None
            if plans:
                if tensor is not target or plan[3] != plans[0][3]:
                    reason = "destination_splits"
                elif size + ref.size > budget:
                    reason = "window_splits"
                elif _overlaps(ranges, current):
                    reason = "overlap_splits"
            elapsed = perf_counter_ns() - start if transfer.profile else 0
            if reason:
                self._run(transfer, plans, size, ranges, planning, reason, request_id)
                plans, size, planning = [], 0, 0
            if not plans:
                target, ranges = tensor, current
            else:
                ranges = sorted(ranges + current)
            plans.append(plan)
            size += ref.size
            planning += elapsed
            if len(plans) >= depth or current is None or size >= budget:
                self._run(transfer, plans, size, ranges, planning, None, request_id)
                plans, size, planning = [], 0, 0
        if plans:
            self._run(transfer, plans, size, ranges, planning, None, request_id)
