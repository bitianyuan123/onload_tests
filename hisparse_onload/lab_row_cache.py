"""Bounded C4 row residency inside an existing registered Lab staging allocation."""

from collections import Counter, OrderedDict
from itertools import groupby
from operator import itemgetter
from time import perf_counter_ns

import numpy as np

from . import ops

_ROW, _VALUE, _SCALES = 584, 576, 36864


class _Page:
    __slots__ = ("mask", "seen", "slots")

    def __init__(self):
        self.mask = self.seen = 0
        self.slots = [-1] * 64


def _rows(plan):
    """The exact planner emits each page's unique values followed by the same rows' scales."""
    starts = [[] for _ in plan.refs]
    for p, src, pos, size in plan.ranges.tolist() if isinstance(plan.ranges, np.ndarray) else plan.ranges:
        if src < _SCALES:
            end = min(src + size, _SCALES)
            for offset in range(src, end, _VALUE):
                starts[p].append((offset // _VALUE, pos + offset - src))
    if plan.payload != plan.useful or sum(map(len, starts)) * _ROW != plan.payload:
        raise ValueError("row cache requires exact C4 ranges")
    for ref, values in zip(plan.refs, starts):
        scales = values[-1][1] + _VALUE
        for i, (row, value) in enumerate(values):
            yield ref, row, value, scales + 8 * i


class C4RowCache:
    """One issuing thread. A held row cannot be recycled until its consumer event drains."""

    def __init__(self, slab_bytes, budget, windows, *, mapped, admission_hits=1, direct_fill=False, policy="segmented"):
        if (type(budget) is not int or not _ROW <= budget < slab_bytes or windows not in (1, 2)
                or (direct_fill and not mapped) or policy not in ("lru", "segmented") or admission_hits not in (1, 2)):
            raise ValueError("invalid C4 cache budget, policy or direct fill mode")
        self.limit = budget // _ROW
        self.base = slab_bytes - self.limit * _ROW
        self.window = self.base // (windows * 8) * 8
        if self.window < _ROW:
            raise ValueError("leave room for a compact staging window per stream")
        self.direct_fill = direct_fill
        self.mapped = mapped
        self.threshold = admission_hits
        self.protection = self.limit * 3 // 4 if policy == "segmented" else 0
        self.pages = {}
        self.templates = OrderedDict()
        self.queues = (OrderedDict(), OrderedDict())
        self.holds = [set() for _ in range(windows)]
        self.unused = 0
        self.free = []
        self.publication_failed = False
        self.stats = Counter()

    def _touch(self, slot):
        probation, protected = self.queues
        if slot in protected:
            protected.move_to_end(slot)
        elif not self.protection:
            probation.move_to_end(slot)
        else:
            protected[slot] = probation.pop(slot)
            if len(protected) > self.protection:
                i, key = protected.popitem(last=False)
                probation[i] = key

    def _reserve(self):
        if self.free:
            return self.free.pop()
        if self.unused < self.limit:
            self.unused += 1
            return self.unused - 1
        probation = self.queues[0]
        candidate = next((i for i in probation if not any(i in holds for holds in self.holds)), None)
        if candidate is None:
            return None
        self.templates.clear()
        page, row = probation.pop(candidate)
        page.slots[row] = -1
        page.mask &= ~(1 << row)
        self.stats["evicted"] += 1
        return candidate

    def _select(self, plan, slot):
        hot, cold, eligible = [], [], []
        for ref, row, val, scale in _rows(plan):
            page = self.pages.get(ref)
            if page is None:
                page = self.pages[ref] = _Page()
            bit = 1 << row
            if page.mask & bit:
                current = page.slots[row]
                self.holds[slot].add(current)
                self._touch(current)
                hot.append((current, val, scale))
            else:
                cold.append((ref, row, val, scale))
                if self.threshold == 1 or page.seen & bit:
                    eligible.append((page, row, val, scale))
                else:
                    page.seen |= bit
        return hot, cold, eligible

    @staticmethod
    def _cold_plan(cold, interleave):
        refs, ranges, remap = [], [], {}
        cursor = 0

        def add(origin, src, n):
            nonlocal cursor
            remap[origin] = cursor
            if ranges and ranges[-1][0] == index and ranges[-1][1] + ranges[-1][3] == src:
                ranges[-1][3] += n
            else:
                ranges.append([index, src, cursor, n])
            cursor += n

        for ref, items in groupby(cold, itemgetter(0)):
            index = len(refs)
            refs.append(ref)
            group = list(items)
            for _, row, val, scale in group:
                add(val, _VALUE * row, _VALUE)
                if interleave:
                    add(scale, _SCALES + row * 8, 8)
            if not interleave:
                for _, row, _, scale in group:
                    add(scale, _SCALES + row * 8, 8)
        return refs, ranges, remap

    def _publish(self, reservations):
        for i, page, row, _, _ in reservations:
            page.mask |= 1 << row
            page.seen &= ~(1 << row)
            page.slots[row] = i
            self.queues[0][i] = page, row
        self.stats["inserted"] += len(reservations)
        self.stats["peak_rows"] = max(self.stats["peak_rows"], sum(map(len, self.queues)))

    def _reuse(self, template, session, plan, slot, metrics, started):
        from .lab_ranges import C4Plan

        ids, offsets, copies = template
        offset = slot * self.window
        session.reserve_buffer(offset, self.window)
        try:
            for i in ids:
                self._touch(i)
            scatter = plan.scatter.copy()
            scatter[:, 0] = offsets
            ready = perf_counter_ns()
            if self.mapped:
                self.holds[slot].update(ids)
                source = session.slab
            else:
                source = session.slab[offset:offset+plan.payload]
                ops._host_copy(session.slab[self.base:].numpy(), source.numpy(), copies)
            metrics.update(read_submits=0, read_waits=0, row_cache_plan_reuses=1, row_cache_plan_ns=ready-started,
                           row_cache_assemble_ns=perf_counter_ns()-ready, row_cache_tiles=1,
                           row_cache_full_tiles=1, row_cache_hits=len(ids),
                           row_cache_hit_copy_bytes=0 if self.mapped else len(ids) * _ROW)
            return source, C4Plan([], [], scatter, source.numel(), plan.selected, 0), offset
        except BaseException:
            self.release(slot)
            session.release_buffer(offset)
            raise

    def stage(self, session, plan, slot, fused, metrics):
        from .lab_ranges import C4Plan

        started = perf_counter_ns()
        if self.publication_failed:
            raise RuntimeError("incomplete row cache publication; close the session")
        if self.holds[slot] or (not self.mapped and plan.payload + (24 * len(plan.scatter) if fused else 0) > self.window):
            raise BufferError("busy row slots or insufficient C4 staging space")
        key = None
        if (isinstance(plan.ranges, np.ndarray) and isinstance(plan.scatter, np.ndarray)
                and plan.selected == plan.useful):
            key = tuple(plan.refs), plan.ranges.tobytes()
            template = self.templates.get(key)
            if template is not None:
                self.templates.move_to_end(key)
                return self._reuse(template, session, plan, slot, metrics, started)
        hot, cold, eligible = self._select(plan, slot)
        reservations = []
        active = False
        try:
            for row in eligible:
                target = self._reserve()
                if target is None:
                    break
                reservations.append((target, *row))
            direct = bool(cold and self.direct_fill and len(reservations) == len(cold)
                          and all(entry[0] == reservations[0][0] + i for i, entry in enumerate(reservations)))
            offset = self.base + reservations[0][0] * _ROW if direct else slot * self.window
            size = len(cold) * _ROW
            capacity = size if direct else self.window
            if size > capacity:
                raise BufferError("cold C4 rows exceed staging window")
            refs, ranges, remap = self._cold_plan(cold, direct)
            wire = np.asarray(ranges, dtype=np.uint32).reshape(-1, 4)
            ready = perf_counter_ns()
            if cold:
                session.transfer(refs, wire, offset=offset, capacity=capacity)
            else:
                session.reserve_buffer(offset, capacity)
            active = True
            visible = perf_counter_ns()
            slab = session.slab
            scratch = slab[slot * self.window:(slot + 1) * self.window]
            storage = slab[self.base:]
            if direct:
                self.holds[slot].update(r[0] for r in reservations)
            elif reservations:
                spans = [(remap[origin], i * _ROW + delta, length)
                         for i, _, _, val, scale in reservations
                         for origin, delta, length in ((val, 0, _VALUE), (scale, _VALUE, 8))]
                ops._host_copy(scratch.numpy(), storage.numpy(), np.asarray(spans, np.uint64))
            if self.mapped:
                remap = {k: offset + v for k, v in remap.items()}
                source = slab
            else:
                if hot:
                    copies = [(i * _ROW, size + j * _ROW, _ROW) for j, (i, _, _) in enumerate(hot)]
                    copies = np.asarray(copies, np.uint64)
                    ops._host_copy(storage.numpy(), scratch.numpy(), copies)
                source = scratch[:plan.payload]
            for j, (i, val, scale) in enumerate(hot):
                target = self.base + i * _ROW if self.mapped else size + j * _ROW
                remap[val], remap[scale] = target, target + _VALUE
            scatter = plan.scatter.tolist() if isinstance(plan.scatter, np.ndarray) else plan.scatter
            scatter = np.asarray([(remap[s], dst, n) for s, dst, n in scatter], np.int64)
            gpu = C4Plan(refs, wire, scatter, source.numel(), plan.selected, size)
            if key is not None and not cold:
                if len(self.templates) == 8:
                    self.templates.popitem(last=False)
                self.templates[key] = tuple(p[0] for p in hot), scatter[:, 0].copy(), None if self.mapped else copies
            inserted = len(reservations)
            try:
                self._publish(reservations)
                reservations.clear()
            except BaseException:
                self.publication_failed = True
                raise
            if not self.mapped:
                self.release(slot)
            metrics.update(read_direct_visible_ns=visible-ready, read_submits=int(bool(cold)), read_waits=int(bool(cold)),
                           row_cache_plan_ns=ready-started, row_cache_assemble_ns=perf_counter_ns()-visible,
                           row_cache_tiles=1, row_cache_full_tiles=int(not cold), row_cache_hits=len(hot),
                           row_cache_misses=len(cold), row_cache_admissions=inserted, row_cache_direct_rows=len(cold) if direct else 0,
                           row_cache_fill_copy_bytes=0 if direct else inserted * _ROW,
                           row_cache_hit_copy_bytes=0 if self.mapped else len(hot) * _ROW)
            return source, gpu, offset
        except ops.DrainError:
            ops._quarantined.append((self, session))
            raise
        except BaseException:
            if active:
                session.release_buffer(offset)
            self.release(slot)
            if not self.publication_failed:
                self.free.extend(r[0] for r in reversed(reservations))
            raise

    def release(self, slot):
        self.holds[slot].clear()

    def retire(self, ref):
        page = self.pages.pop(ref, None)
        if page is not None:
            for key in tuple(self.templates):
                if ref in key[0]:
                    del self.templates[key]
            for i in page.slots:
                if i >= 0:
                    self.queues[0].pop(i, None)
                    self.queues[1].pop(i, None)
                    self.free.append(i)
                    self.stats["invalidated"] += 1

    def close(self):
        if any(self.holds):
            raise ops.DrainError("C4 cache still visible to a consumer")
        for ref in tuple(self.pages):
            self.retire(ref)
        self.free.clear()

    def snapshot(self):
        return dict(rows=sum(map(len, self.queues)), capacity_rows=self.limit, capacity_bytes=self.limit * _ROW,
                    pages=len(self.pages), held_rows=len(set.union(*self.holds)), window_bytes=self.window,
                    **self.stats)
