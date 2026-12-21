"""Bounded C4 row residency inside an existing registered Lab staging allocation."""

from collections import Counter, OrderedDict
from itertools import groupby
from operator import itemgetter
from os import environ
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


def _switch(name, default):
    value = environ.get("HISPARSE_LAB_ROW_" + name, str(int(default)))
    if value not in ("0", "1"):
        raise ValueError("expected 0 or 1 for row-cache " + name)
    return value == "1"


class C4RowCache:
    """One issuing thread. A held row cannot be recycled until its consumer event drains."""

    fast = False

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
        self.templates_enabled = _switch("TEMPLATES", True)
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
            self.publication_failed = True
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
        if (self.templates_enabled and isinstance(plan.ranges, np.ndarray) and isinstance(plan.scatter, np.ndarray)
                and plan.selected == plan.useful):
            key = tuple(plan.refs), plan.ranges.tobytes()
            template = self.templates.get(key)
            if template is not None:
                self.templates.move_to_end(key)
                return self._reuse(template, session, plan, slot, metrics, started)
        reservations = []
        active = selected = False
        try:
            hot, cold, eligible = self._select(plan, slot)
            for row in eligible:
                target = self._reserve()
                if target is None:
                    break
                reservations.append((target, *row))
            selected = True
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
            self.publication_failed = True
            ops._quarantined.append((self, session))
            raise
        except BaseException:
            if not selected:
                self.publication_failed = True
            self.release(slot)
            if active:
                session.release_buffer(offset)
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
        return dict(engine="python", fill="interleaved", templates_enabled=self.templates_enabled, reuse_enabled=False,
                    rows=sum(map(len, self.queues)), capacity_rows=self.limit, capacity_bytes=self.limit * _ROW,
                    pages=len(self.pages), held_rows=len(set.union(*self.holds)), window_bytes=self.window,
                    **self.stats)


def row_cache(slab_bytes, budget, windows, *, mapped, admission_hits, direct_fill, policy):
    from .lab_ranges import planner_backend

    engine = environ.get("HISPARSE_LAB_ROW_ENGINE", "auto")
    if engine not in ("auto", "python", "native"):
        raise ValueError("unknown Lab row engine")
    native = None
    if engine != "python" and planner_backend() == "native":
        try:
            import _hisparse_c4_rows as native
        except ModuleNotFoundError as exc:
            if exc.name != "_hisparse_c4_rows":
                raise
    if engine == "native" and native is None:
        raise RuntimeError("build both C4 extensions and use the native planner")
    fill = environ.get("HISPARSE_LAB_ROW_FILL", "packed" if native and direct_fill else "interleaved")
    if fill not in ("packed", "interleaved") or (fill == "packed" and (not direct_fill or not native)):
        raise ValueError("packed placement requires native direct fill")
    layout = C4RowCache(slab_bytes, budget, windows, mapped=mapped, admission_hits=admission_hits,
                        direct_fill=direct_fill, policy=policy)
    if native is None:
        if _switch("FAST", False) or int(environ.get("HISPARSE_LAB_ROW_OVERLAP_MIN", "0")):
            raise RuntimeError("fast C4 rows and hot overlap require the native extension")
        return layout
    return NativeRowCache(native, layout, policy, fill)


def overlap_granule():
    granule = int(environ.get("HISPARSE_LAB_ROW_GRANULE", "0"))
    if not 1 <= granule <= 1 << 30 or granule & (granule - 1):
        raise ValueError("mapped overlap requires a verified power-of-two HISPARSE_LAB_ROW_GRANULE")
    return granule


class NativeRowCache:
    """The native transaction publishes immutable rows only after the transfer is visible."""

    def __init__(self, native, layout, policy, fill):
        self.native, self.fill = native, fill
        self.limit, self.window = layout.limit, layout.window
        self.mapped = layout.mapped
        self.templates_enabled = layout.templates_enabled
        self.reuse = not self.mapped and _switch("REUSE", True)
        flags = ((policy == "segmented") | (self.mapped << 1) | (layout.direct_fill << 2)
                 | ((fill == "packed") << 3) | (self.templates_enabled << 4) | (self.reuse << 5))
        self.state = native.create(self.limit, layout.base, self.window, len(layout.holds), layout.threshold, flags)
        self.ids, self.free, self.views = {}, [], {}
        self.recent = []
        self.buffer = self.slab = None
        self.failed = False
        self.fast = _switch("FAST", hasattr(native, "prepare_into"))
        self.overlap = int(environ.get("HISPARSE_LAB_ROW_OVERLAP_MIN", "0"))
        if self.fast and not hasattr(native, "prepare_into"):
            raise RuntimeError("rebuild the native C4 row extension for direct descriptors")
        if not 0 <= self.overlap <= 512 or self.overlap and not (self.fast and self.mapped):
            raise ValueError("C4 overlap requires native mapped rows with direct descriptors")
        self.granule = overlap_granule() if self.overlap else 0
        if self.overlap and not hasattr(native, "separate"):
            raise RuntimeError("rebuild the native C4 row extension for overlap checks")
        self.outputs = [np.empty((1026, 3), np.int64) for _ in layout.holds] if self.fast else []

    def configure(self, route):
        if route not in ("off", "compact", "mapped", "direct", "hybrid"):
            raise ValueError("unknown C4 cache route")
        if self.failed:
            raise RuntimeError("unconfirmed C4 cache state, close the session")
        mapped, direct, reuse = route in ("mapped", "direct", "hybrid"), route == "direct", route == "compact"
        self.native.configure(self.state, mapped, direct, reuse)
        self.mapped, self.reuse = mapped, reuse
        self.fill = "packed" if direct else "interleaved"

    def _page(self, ref):
        uid = self.ids.get(ref)
        if uid is None:
            uid = self.free[-1] if self.free else len(self.ids)
            if uid > 65535:
                raise BufferError("C4 page identifier capacity exceeded")
            self.ids[ref] = uid
            if self.free:
                self.free.pop()
        return uid

    def _mixed(self, session, gpu, hot, consumer, dst, stream, offset, capacity):
        from .lab_ranges import C4Plan

        if not hasattr(consumer, "submit") or getattr(consumer, "hybrid", False):
            raise ValueError("overlap needs a mapped consumer with a completion event")
        size = (hot // 2) * _ROW
        head = C4Plan((), (), gpu.scatter[:hot], gpu.payload, size, 0)
        gpu.scatter = gpu.scatter[hot:]
        gpu.selected -= size
        try:
            submitted = consumer.submit(self.slab, dst, head, stream)
        except BaseException as error:
            ops._quarantined.append((self, session, consumer, dst, stream))
            raise ops.DrainError("unconfirmed hot scatter submission") from error
        start = perf_counter_ns()
        try:
            session.transfer(gpu.refs, gpu.ranges, offset=offset, capacity=capacity)
        finally:
            visible = perf_counter_ns()
            try:
                elapsed = consumer.finish()
            except BaseException as error:
                ops._quarantined.append((self, session, consumer, dst, stream))
                raise ops.DrainError("unconfirmed hot scatter during cold transfer") from error
        return submitted, visible - start, perf_counter_ns() - visible, elapsed

    def stage(self, session, plan, slot, fused, metrics, consumer=None, dst=None, stream=None):
        from .lab_ranges import C4Plan

        started = perf_counter_ns()
        if self.failed:
            raise RuntimeError("unconfirmed C4 cache state, close the session")
        if not self.mapped and plan.payload + (24 * len(plan.scatter) if fused else 0) > self.window:
            raise BufferError("insufficient C4 staging space")
        if self.slab is None:
            self.slab = session.slab
            self.buffer = self.slab.numpy()
        if self.slab is not session.slab or plan.payload != plan.useful:
            raise ValueError("expected the original slab and an exact C4 plan")
        into = self.fast and consumer is not None
        ids = None
        if into:
            for previous, keys in self.recent:
                if previous == plan.refs:
                    ids = keys
                    break
        if ids is None:
            try:
                ids = tuple(map(self.ids.__getitem__, plan.refs))
            except KeyError:
                ids = tuple(self._page(ref) for ref in plan.refs)
            if into:
                self.recent.insert(0, (list(plan.refs), ids))
                if len(self.recent) > 4:
                    self.recent.pop()
        original = np.ascontiguousarray(plan.scatter, np.int64)
        if into:
            n = len(original)
            target = (consumer.descriptor_target(n) if not fused and hasattr(consumer, "descriptor_target")
                      else self.outputs[slot][:n])
            result = self.native.prepare_into(self.state, ids, plan.ranges, original, slot, plan.payload,
                                              target, self.overlap)
        else:
            result = self.native.prepare(self.state, ids, plan.ranges, original, slot, plan.payload)
        active = False
        try:
            indices, wire, desc, offset, cold, admitted, placed, cached, reused = result
            capacity = cold * _ROW if placed else (slot + 1) * self.window - offset
            if cold:
                refs = [plan.refs[i] for i in memoryview(indices).cast("i")]
                ranges = np.frombuffer(wire, np.uint32).reshape(-1, 4)
            else:
                refs, ranges = [], []
            scatter = target if into else np.frombuffer(desc, np.int64).reshape(-1, 3)
            source = self.slab
            if not self.mapped:
                source = self.views.get(offset)
                if source is None or source.numel() != plan.payload:
                    source = self.views[offset] = self.slab[offset:offset+plan.payload]
            gpu = C4Plan(refs, ranges, scatter, source.numel(), plan.selected, cold * _ROW)
            split = bool(into and desc)
            if split:
                split = self.native.separate(self.state, self.buffer, self.granule)
                metrics.update(row_cache_overlap_candidates=1, row_cache_overlap_conflicts=int(not split))
            ready = perf_counter_ns()
            if split:
                prior, transfer_ns, wait_ns, elapsed = self._mixed(
                    session, gpu, desc, consumer, dst, stream, offset, capacity)
                active = True
                metrics.update(prior)
                metrics.update(row_cache_overlap_tiles=1, row_cache_overlap_wait_ns=wait_ns,
                               row_cache_overlap_selected_bytes=(desc // 2) * _ROW)
                if elapsed is not None:
                    metrics["row_cache_hot_gpu_ns"] = elapsed
                visible = perf_counter_ns()
            else:
                if cold:
                    session.transfer(refs, ranges, offset=offset, capacity=capacity)
                else:
                    session.reserve_buffer(offset, capacity)
                active = True
                visible = perf_counter_ns()
                transfer_ns = visible-ready
            self.native.commit(self.state, self.buffer)
            hot = plan.useful // _ROW - cold
            metrics.update(read_direct_visible_ns=transfer_ns, read_submits=int(bool(cold)),
                           read_waits=int(bool(cold)), row_cache_plan_ns=ready-started,
                           row_cache_assemble_ns=perf_counter_ns()-visible, row_cache_tiles=1,
                           row_cache_full_tiles=int(not cold), row_cache_hits=hot, row_cache_misses=cold,
                           row_cache_admissions=admitted, row_cache_direct_rows=cold if placed else 0,
                           row_cache_shape_reuses=cached, row_cache_reused_bytes=reused * _ROW,
                           row_cache_fill_copy_bytes=0 if placed else admitted * _ROW,
                           row_cache_hit_copy_bytes=0 if self.mapped else (hot - reused) * _ROW)
            return source, gpu, offset
        except ops.DrainError:
            self.failed = True
            ops._quarantined.append((self, session))
            raise
        except BaseException:
            self.native.cancel(self.state)
            if active:
                self.failed = True
                self.native.release(self.state, slot)
                session.release_buffer(offset)
            raise

    def release(self, slot):
        self.native.release(self.state, slot)

    def retire(self, ref):
        key = self.ids.get(ref)
        if key is not None:
            self.native.retire(self.state, key)
            self.recent.clear()
            self.free.append(key)
            del self.ids[ref]

    def close(self):
        if self.snapshot()["held_rows"]:
            raise ops.DrainError("C4 cache still visible to a consumer")
        for ref in tuple(self.ids):
            self.retire(ref)
        self.views.clear()
        self.buffer = self.slab = None
        self.free.clear()
        self.failed = True

    def snapshot(self):
        rows, held, peak, inserted, evicted, invalidated, size = self.native.stats(self.state)
        return dict(engine="native", fill=self.fill, templates_enabled=self.templates_enabled,
                    fast_enabled=self.fast, overlap_min=self.overlap, overlap_granule=self.granule,
                    descriptor_scratch_bytes=sum(t.nbytes for t in self.outputs),
                    reuse_enabled=self.reuse, rows=rows, held_rows=held, pages=len(self.ids), peak_rows=peak,
                    capacity_rows=self.limit, capacity_bytes=self.limit * _ROW, window_bytes=self.window,
                    inserted=inserted, evicted=evicted, invalidated=invalidated, native_metadata_bytes=size)
