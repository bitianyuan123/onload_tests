"""Compact C4 reads for the Lab replay. One consumer owns a session and its CUDA scratch."""

from array import array
from collections import defaultdict
from dataclasses import dataclass
from operator import index
from os import environ
from time import perf_counter_ns

import numpy as np

from . import ops
from .layout import RowLayout, Segment


try:
    from _hisparse_c4_plan import plan as _native_plan
except ModuleNotFoundError as exc:
    if exc.name != "_hisparse_c4_plan":
        raise
    _native_plan = None


def planner_backend():
    mode = environ.get("HISPARSE_LAB_PLAN", "auto")
    if mode == "auto":
        return "native" if _native_plan else "python"
    if mode not in ("python", "native"):
        raise ValueError("expected HISPARSE_LAB_PLAN=auto|python|native")
    if mode == "native" and not _native_plan:
        raise RuntimeError("build with HISPARSE_WITH_LAB_PLAN=ON and add the build directory to PYTHONPATH")
    return mode


C4 = RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8)))
_MAX_ROWS = 513


@dataclass(slots=True)
class C4Plan:
    refs: list
    ranges: list | np.ndarray
    scatter: list | np.ndarray
    payload: int
    selected: int
    useful: int


def plan_c4(groups, destination_bytes, policy, *, overread_bps=500):
    """Deduplicate source rows and preserve fan-out. Span addresses use byte offsets."""
    policies = ("exact", "scale-span", "adaptive")
    overread_bps, destination_bytes = index(overread_bps), index(destination_bytes)
    if policy not in policies or not 0 <= overread_bps <= 10000:
        raise ValueError("invalid C4 range policy")
    slow = environ.get("HISPARSE_LAB_SLOW_SCATTER") == "1"
    if planner_backend() == "native":
        pages, indexed = {}, []
        for ref, pairs in groups:
            if ref.size != C4.page_bytes:
                raise ValueError("wrong C4 object size")
            indexed.append((pages.setdefault(ref, len(pages)), pairs))
        try:
            wire, spans, payload, selected, useful = _native_plan(
                indexed, destination_bytes, policies.index(policy), overread_bps)
        except OverflowError as exc:
            raise ValueError("C4 integer out of range") from exc
        ranges = np.frombuffer(wire, dtype=np.uint32).reshape(-1, 4)
        scatter = np.frombuffer(spans, dtype=np.int64).reshape(-1, 3)
        return C4Plan(list(pages), ranges, scatter.tolist() if slow else scatter, payload, selected, useful)
    by_ref, slots = {}, {}
    for ref, pairs in groups:
        if ref.size != C4.page_bytes:
            raise ValueError("wrong C4 object size")
        by_row = by_ref.setdefault(ref, defaultdict(list))
        for r, slot in pairs:
            r, slot = index(r), index(slot)
            if not (0 <= r < 64 and 0 <= slot < _MAX_ROWS):
                raise ValueError("C4 row or slot out of range")
            if slot in slots:
                if slots[slot] != (ref, r):
                    raise ValueError("conflicting C4 destination")
                continue
            slots[slot] = (ref, r)
            base, i = divmod(slot, 64)
            start = base * C4.page_bytes
            if start + 36864 + 8 * (i + 1) > destination_bytes:
                raise ValueError("C4 destination exceeds buffer")
            by_row[r].append((start + 576 * i, start + 36864 + 8 * i))
    if not slots or not all(by_ref.values()):
        raise ValueError("empty C4 request")

    ordered = [sorted(targets) for targets in by_ref.values()]
    useful = sum(map(len, ordered)) * 584
    bridges = {}
    if policy == "adaptive":
        allowance = useful * overread_bps // 10000
        gaps = sorted(((b-a-1)*8, page, b) for page, rows in enumerate(ordered)
                      for a, b in zip(rows, rows[1:]) if b > a+1)
        for gap, page, row in gaps:
            if gap > allowance:
                break
            bridges[page, row] = gap
            allowance -= gap

    ranges, scatter = [], [] if slow else array("q")
    cursor = 0

    def add(src, length):
        nonlocal cursor
        if ranges and ranges[-1][0] == page and ranges[-1][1] + ranges[-1][3] == src:
            _, start, out, size = ranges[-1]
            ranges[-1] = (page, start, out, size + length)
        else:
            ranges.append((page, src, cursor, length))
        cursor += length

    for page, targets in enumerate(by_ref.values()):
        rows = ordered[page]
        for r in rows:
            for value, _ in targets[r]:
                if slow:
                    scatter.append((cursor, value, 576))
                else:
                    scatter.append(cursor)
                    scatter.append(value)
                    scatter.append(576)
            add(r * 576, 576)
        base = cursor
        for r in rows:
            if policy == "adaptive":
                gap = bridges.get((page, r))
                if gap:
                    add(36864 + r * 8 - gap, gap)
            offset = base + (r - rows[0]) * 8 if policy == "scale-span" else cursor
            for _, scale in targets[r]:
                if slow:
                    scatter.append((offset, scale, 8))
                else:
                    scatter.append(offset)
                    scatter.append(scale)
                    scatter.append(8)
            if policy != "scale-span":
                add(36864 + r * 8, 8)
        if policy == "scale-span":
            add(36864 + rows[0] * 8, (rows[-1] - rows[0] + 1) * 8)
    if not slow:
        scatter = np.frombuffer(scatter, dtype=np.int64).reshape(-1, 3)
    return C4Plan(list(by_ref), ranges, scatter, cursor, len(slots) * 584, useful)


class C4Consumer:
    def __init__(self, device, mapped):
        import torch

        name = "hisparse_copy_pinned" if mapped else "hisparse_copy_device"
        self.kernel = getattr(ops._native(), name, None)
        if self.kernel is None:
            raise NotImplementedError(f"missing {name} in HISPARSE_OPS_LIBRARY")
        self.mapped = mapped
        self.device = device
        self.plan = torch.empty((_MAX_ROWS * 2, 3), dtype=torch.int64, pin_memory=True)
        self.host = self.plan.numpy()
        if not mapped:
            self.device_plan = torch.empty_like(self.plan, device=device)
            self.payload = torch.empty(_MAX_ROWS * (576 + 512), dtype=torch.uint8, device=device)
        self.done = torch.cuda.Event(blocking=True)
        self.timing = None

    def measure(self):
        import torch

        self.timing = (torch.cuda.Event(enable_timing=True), torch.cuda.Event(enable_timing=True))

    def finish(self):
        try:
            self.done.synchronize()
            if self.timing:
                return round(self.timing[0].elapsed_time(self.timing[1]) * 1e6)
        except BaseException as exc:
            raise ops.DrainError("unknown GPU scatter completion") from exc
        return None

    def copy(self, source, dst, plan, stream):
        return self.submit(source, dst, plan, stream, wait=True)

    def submit(self, source, dst, plan, stream, *, wait=False):
        import torch

        if not (source.device.type == "cpu" and source.dtype == torch.uint8 and source.ndim == 1
                and source.numel() == plan.payload and source.is_contiguous() and source.is_pinned()
                and dst.device == self.device):
            raise ValueError("invalid URMA staging view or GPU destination")
        stream = stream if stream is not None else torch.cuda.current_stream(dst.device)
        if stream.device != dst.device:
            raise ValueError("wrong CUDA stream device")
        size = len(plan.scatter)
        start = perf_counter_ns()
        self.host[:size] = plan.scatter
        prepared = perf_counter_ns()
        with torch.cuda.device(dst.device), torch.cuda.stream(stream):
            if torch.cuda.is_current_stream_capturing():
                raise RuntimeError("Lab URMA replay requires eager CUDA")
            try:
                if self.timing:
                    self.timing[0].record(stream)
                if self.mapped:
                    data, descriptors = source, self.plan
                else:
                    data, descriptors = self.payload[:plan.payload], self.device_plan[:size]
                    data.copy_(source, non_blocking=True)
                    descriptors.copy_(self.plan[:size], non_blocking=True)
                status = self.kernel(data.data_ptr(), dst.data_ptr(), descriptors.data_ptr(), size, stream.cuda_stream)
                if status:
                    raise RuntimeError(f"CUDA C4 scatter failed ({status})")
                if self.timing:
                    self.timing[1].record(stream)
                self.done.record(stream)
                posted = perf_counter_ns()
                gpu_ns = self.finish() if wait else None
            except BaseException:
                try:
                    stream.synchronize()
                except BaseException as exc:
                    ops._quarantined.append((self, source, dst, stream))
                    raise ops.DrainError("C4 scatter completion is unknown") from exc
                raise
        counters = dict(gather_submit_ns=posted - prepared, gather_drain_release_ns=perf_counter_ns() - posted,
                        read_direct_descriptors_ns=prepared - start, read_direct_descriptor_bytes=24 * size,
                        read_direct_h2d_bytes=0 if self.mapped else plan.payload + size * 24,
                        read_direct_h2d_calls=0 if self.mapped else 2)
        if gpu_ns is not None:
            counters["read_scatter_gpu_ns"] = gpu_ns
        if self.mapped:
            counters.update(read_lab_mapped_payload_bytes=plan.selected, read_lab_mapped_launches=1)
        return counters


def tiles(plan, pages):
    """Split an already validated plan at page boundaries, preserving a single overread budget."""
    if len(plan.refs) <= pages:
        yield plan
        return
    ranges = np.asarray(plan.ranges, dtype=np.uint32)
    scatter = np.asarray(plan.scatter, dtype=np.int64)
    first = row = 0
    for base in range(0, len(plan.refs), pages):
        end = int(ranges[:, 0].searchsorted(base + pages))
        offset = int(ranges[first, 2])
        stop = plan.payload if end == len(ranges) else int(ranges[end, 2])
        last = int(scatter[:, 0].searchsorted(stop))
        part = ranges[first:end].copy()
        part[:, 0] -= base
        part[:, 2] -= offset
        desc = scatter[row:last].copy()
        desc[:, 0] -= offset
        yield C4Plan(plan.refs[base:base+pages], part, desc, stop-offset, len(desc)//2*584,
                     int((part[part[:, 1] < 36864, 3] // 576).sum()) * 584)
        first, row = end, last


class DirectGather:
    def __init__(self, store, session, consumer, policy, overread_bps=500, *,
                 pipeline="sync", tile_pages=8, second=None):
        if pipeline not in ("sync", "event", "tiled") or tile_pages <= 0:
            raise ValueError("invalid pipeline or tile size")
        if pipeline != "sync" and (second is None or second is consumer):
            raise ValueError("two independent consumers required")
        self.store, self.session, self.consumer = store, session, consumer
        self.policy, self.overread_bps = policy, overread_bps
        self.pipeline, self.tile_pages = pipeline, tile_pages
        self.bindings, self.pending = {}, {}
        self.consumers, self.next_slot = (consumer, second), 0

    def prepare(self, pages):
        self.drain()
        additions = {}
        try:
            for page in pages:
                scope, ref = page.transfer.store, page.ref
                if (getattr(scope, "_parent", None) is not self.store or ref.size != C4.page_bytes
                        or ref.durable or page.users < 1 or page.owner is None):
                    raise ValueError("expected a live private Lab C4 page")
                entry = self.bindings.get(ref) or additions.get(ref)
                if entry is not None:
                    if entry[0] is not scope:
                        raise ValueError("ambiguous private page scope")
                    continue
                additions[ref] = scope, scope.acquire_cached_read_guard(ref)
            if additions:
                if hasattr(self.session, "prepare_scoped"):
                    self.session.prepare_scoped([(scope, ref) for ref, (scope, _) in additions.items()])
                else:
                    self.session.prepare([(scope._source_scope, ref) for ref, (scope, _) in additions.items()])
        except ops.DrainError:
            ops._quarantined.append((self, additions))
            raise
        except BaseException:
            for _, guard in additions.values():
                guard.release()
            raise
        self.bindings.update(additions)

    def retire(self, page):
        if page.users == 1:
            self.drain()
            self.session.retire(page.ref)
            _, guard = self.bindings.pop(page.ref)
            guard.release()

    def _finish(self, slot):
        if slot not in self.pending:
            return
        start = perf_counter_ns()
        offset, source, dst = self.pending[slot]
        try:
            elapsed = self.consumers[slot].finish()
            self.session.release_buffer(offset)
        except BaseException as exc:
            ops._quarantined.append(self)
            raise ops.DrainError("cannot recycle the CUDA staging slot") from exc
        del self.pending[slot]
        self.session.counts.update(slot_wait_ns=perf_counter_ns()-start, slot_completions=1)
        if elapsed is not None:
            self.session.counts["scatter_gpu_ns"] += elapsed

    def drain(self):
        for slot in tuple(self.pending):
            self._finish(slot)

    def close(self):
        try:
            self.drain()
            self.session.close()
        except BaseException as exc:
            ops._quarantined.append(self)
            raise ops.DrainError("owner release has not been confirmed") from exc
        for _, guard in self.bindings.values():
            guard.release()
        self.bindings.clear()

    def _copy(self, plan, dst, stream):
        async_copy = self.pipeline != "sync"
        slot = self.next_slot
        consumer = self.consumers[slot]
        self._finish(slot)
        begin = perf_counter_ns()
        if async_copy:
            capacity = self.session.config["slab_bytes"] // 2
            offset = slot * capacity
            source = self.session.transfer(plan.refs, plan.ranges, offset=offset, capacity=capacity)
        else:
            offset = 0
            source = self.session.transfer(plan.refs, plan.ranges)
        visible = perf_counter_ns()
        try:
            if async_copy and hasattr(consumer, "submit"):
                counters = consumer.submit(source, dst, plan, stream)
                self.pending[slot] = (offset, source, dst)
            else:
                counters = consumer.copy(source, dst, plan, stream)
        except ops.DrainError:
            ops._quarantined.append((self, source, dst))
            raise
        except BaseException:
            self.session.release_buffer(offset)
            raise
        if slot not in self.pending:
            self.session.release_buffer(offset)
        if async_copy:
            self.next_slot ^= 1
        counters.update(read_direct_visible_ns=visible - begin, read_submits=1, read_waits=1)
        return counters

    def gather(self, reads, *, stream):
        import torch
        from collections import Counter
        from .private_tail import PrivateTail

        started = perf_counter_ns()
        dst = reads[0][2][1]
        if dst.ndim != 1 or not dst.is_contiguous() or dst.dtype != torch.uint8:
            raise ValueError("expected a contiguous C4 byte view")
        groups, tails = [], []
        tx = None
        for transfer, request, item in reads:
            ref, destination, src, target, pairs = item
            if request is not None or dst is not destination or src != C4 or target != C4:
                raise ValueError("invalid Lab C4 layout")
            if isinstance(ref, PrivateTail) and transfer is ref and ref.transfer.store._parent is self.store:
                tails.append((ref, item))
                continue
            if ref not in self.bindings or self.bindings[ref][0] is not transfer.store:
                raise ValueError("invalid or retired Lab C4 binding")
            tx = transfer
            groups.append((ref, pairs))
        for ref, item in tails:
            ref.gather_batch([item], stream=stream)
        if not groups:
            return
        plan = plan_c4(groups, dst.numel(), self.policy, overread_bps=self.overread_bps)
        planned = perf_counter_ns()
        counters = Counter()
        parts = tiles(plan, self.tile_pages) if self.pipeline == "tiled" else (plan,)
        split = planned
        for part in parts:
            if self.pipeline == "tiled":
                counters["read_tile_split_ns"] += perf_counter_ns() - split
            counters.update(self._copy(part, dst, stream))
            if self.pipeline == "tiled":
                split = perf_counter_ns()
        counters.update(read_direct_plan_ns=planned - started, read_direct_ranges=len(plan.ranges),
                        read_direct_planned_bytes=plan.payload, read_direct_useful_bytes=plan.useful,
                        read_direct_extra_bytes=plan.payload - plan.useful)
        tx._record("read", started, len(plan.refs) * C4.page_bytes, plan.selected, "direct",
                   counters, pages=len(plan.refs))
