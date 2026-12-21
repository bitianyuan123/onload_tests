"""Compact C4 reads for the Lab replay. One consumer owns a session and its CUDA scratch."""

from array import array
from collections import Counter, defaultdict
from dataclasses import dataclass
from operator import index
from os import environ
from time import perf_counter_ns

import numpy as np

from . import ops
from .layout import RowLayout, Segment


try:
    import _hisparse_c4_plan as _extension
    _native_plan = _extension.plan
    _native_tiles = getattr(_extension, "plan_tiles", None)
except ModuleNotFoundError as exc:
    if exc.name != "_hisparse_c4_plan":
        raise
    _native_plan = _native_tiles = None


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


_POLICIES = ("exact", "scale-span", "adaptive")


def _unpack(refs, encoded, slow):
    wire, spans, payload, selected, useful = encoded
    ranges = np.frombuffer(wire, dtype=np.uint32).reshape(-1, 4)
    scatter = np.frombuffer(spans, dtype=np.int64).reshape(-1, 3)
    return C4Plan(refs, ranges, scatter.tolist() if slow else scatter, payload, selected, useful)


def _compiled(pages, indexed, capacity, policy, bps, slow, tile_pages=0):
    if policy not in _POLICIES or not 0 <= bps <= 10000:
        raise ValueError("invalid C4 range policy")
    refs = list(pages)
    try:
        if not tile_pages:
            return _unpack(refs, _native_plan(indexed, capacity, _POLICIES.index(policy), bps), slow)
        parts = _native_tiles(indexed, capacity, _POLICIES.index(policy), bps, tile_pages)
    except OverflowError as exc:
        raise ValueError("C4 integer out of range") from exc
    return [_unpack(refs[i:i + tile_pages], item, slow)
            for i, item in zip(range(0, len(refs), tile_pages), parts, strict=True)]


def plan_c4(groups, destination_bytes, policy, *, overread_bps=500):
    """Deduplicate source rows and preserve fan-out. Span addresses use byte offsets."""
    overread_bps, destination_bytes = index(overread_bps), index(destination_bytes)
    if policy not in _POLICIES or not 0 <= overread_bps <= 10000:
        raise ValueError("invalid C4 range policy")
    slow = environ.get("HISPARSE_LAB_SLOW_SCATTER") == "1"
    if planner_backend() == "native":
        pages, indexed = {}, []
        for ref, pairs in groups:
            if ref.size != C4.page_bytes:
                raise ValueError("wrong C4 object size")
            indexed.append((pages.setdefault(ref, len(pages)), pairs))
        return _compiled(pages, indexed, destination_bytes, policy, overread_bps, slow)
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
    hybrid = False

    def __init__(self, device, mapped, *, hybrid=False):
        import torch

        name = "hisparse_copy_pinned" if mapped else "hisparse_copy_device"
        self.kernel = getattr(ops._native(), name, None)
        if self.kernel is None:
            raise NotImplementedError(f"missing {name} in HISPARSE_OPS_LIBRARY")
        self.mapped = mapped
        self.hybrid = mapped and (hybrid or environ.get("HISPARSE_LAB_HYBRID") == "1")
        if self.hybrid:
            import ctypes as C

            self.hybrid_kernel = getattr(ops._native(), "hisparse_copy_hybrid", None)
            if self.hybrid_kernel is None:
                raise NotImplementedError("rebuild HISPARSE_OPS_LIBRARY with hisparse_copy_hybrid")
            ptr, size = C.c_void_p, C.c_size_t
            self.hybrid_kernel.argtypes = [ptr, ptr, ptr, size, ptr, ptr, size, size]
            self.payload = torch.empty(_MAX_ROWS * 584, dtype=torch.uint8, device=device)
            self._cold = None
        self.device = device
        self.plan = torch.empty((_MAX_ROWS * 2, 3), dtype=torch.int64, pin_memory=True)
        self.host = self.plan.numpy()
        self.prepared = None
        if not mapped:
            self.device_plan = torch.empty_like(self.plan, device=device)
            self.payload = torch.empty(_MAX_ROWS * (576 + 512), dtype=torch.uint8, device=device)
        self.done = torch.cuda.Event(blocking=True)
        self.timing = None
        self.window = self.window_words = None

    def descriptor_target(self, count):
        self.prepared = self.host[:count]
        return self.prepared

    def bind_cold(self, offset, nbytes):
        if (not self.hybrid or self._cold is not None or type(offset) is not int or type(nbytes) is not int
                or offset < 0 or offset % 8 or not 0 <= nbytes <= self.payload.numel() or nbytes % 584):
            raise ValueError("invalid or already bound C4 cold prefix")
        self._cold = offset, nbytes

    def bind_slot(self, window):
        if window is None:
            self.window = self.window_words = None
            return
        import torch

        if (self.mapped or window.device.type != "cpu" or window.dtype != torch.uint8
                or window.ndim != 1 or not window.is_contiguous() or not window.is_pinned()
                or window.data_ptr() % 8 or window.numel() % 8):
            raise ValueError("expected an aligned pinned transfer slot")
        self.window, self.window_words = window, window.numpy().view(np.int64)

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

        cold_bytes = 0
        if self.hybrid:
            cold, self._cold = self._cold, None
            if cold is None or cold[1] != plan.useful or sum(cold) > plan.payload:
                raise ValueError("missing or inconsistent C4 cold prefix")
            cold_offset, cold_bytes = cold
        if not (source.device.type == "cpu" and source.dtype == torch.uint8 and source.ndim == 1
                and source.numel() == plan.payload and source.is_contiguous() and source.is_pinned()
                and dst.device == self.device):
            raise ValueError("invalid URMA staging view or GPU destination")
        stream = stream if stream is not None else torch.cuda.current_stream(dst.device)
        if stream.device != dst.device:
            raise ValueError("wrong CUDA stream device")
        size = len(plan.scatter)
        start = perf_counter_ns()
        fused = self.window is not None
        total = plan.payload + size * 24
        if fused:
            delta = source.data_ptr() - self.window.data_ptr()
            if (delta < 0 or delta % 8 or plan.payload % 8
                    or total > min(self.window.numel() - delta, self.payload.numel())):
                raise ValueError("C4 payload and descriptors exceed their reserved slot")
            self.window_words[(delta + plan.payload)//8:(delta + total)//8].reshape(size, 3)[:] = plan.scatter
            source = self.window[delta:delta+total]
        elif plan.scatter is not getattr(self, "prepared", None):
            self.host[:size] = plan.scatter
        prepared = perf_counter_ns()
        with torch.cuda.device(dst.device), torch.cuda.stream(stream):
            if torch.cuda.is_current_stream_capturing():
                raise RuntimeError("Lab URMA replay requires eager CUDA")
            try:
                if self.timing:
                    self.timing[0].record(stream)
                    entered = perf_counter_ns()
                if self.mapped:
                    data, descriptors = source, self.plan
                elif fused:
                    data = self.payload[:total]
                    descriptors = data[plan.payload:]
                else:
                    data, descriptors = self.payload[:plan.payload], self.device_plan[:size]
                if self.timing:
                    viewed = perf_counter_ns()
                if not self.mapped:
                    data.copy_(source, non_blocking=True)
                    if not fused:
                        if self.timing:
                            copied = perf_counter_ns()
                        descriptors.copy_(self.plan[:size], non_blocking=True)
                if self.timing:
                    launch = perf_counter_ns()
                if cold_bytes:
                    status = self.hybrid_kernel(data.data_ptr(), dst.data_ptr(), descriptors.data_ptr(), size,
                                                stream.cuda_stream, self.payload.data_ptr(), cold_offset, cold_bytes)
                else:
                    status = self.kernel(data.data_ptr(), dst.data_ptr(), descriptors.data_ptr(), size, stream.cuda_stream)
                if status:
                    raise RuntimeError(f"CUDA C4 scatter failed ({status})")
                if self.timing:
                    launched = perf_counter_ns()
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
                        read_direct_h2d_calls=0 if self.mapped else (1 if fused else 2))
        if self.hybrid:
            counters.update(read_direct_h2d_calls=int(bool(cold_bytes)), read_direct_h2d_bytes=cold_bytes,
                            read_lab_hybrid_calls=int(bool(cold_bytes)), read_lab_hybrid_cold_bytes=cold_bytes,
                            read_lab_hybrid_tiles=1)
        if fused:
            counters["read_direct_fused_h2d_calls"] = 1
        if self.timing:
            counters.update(gather_context_ns=entered - prepared, gather_views_ns=viewed - entered,
                            gather_event_record_ns=posted - launched)
            if self.mapped:
                counters["gather_mapped_launch_ns"] = launched - viewed
            else:
                counters["gather_kernel_launch_ns"] = launched - launch
                if fused:
                    counters["gather_fused_h2d_ns"] = launch - viewed
                else:
                    counters.update(gather_payload_h2d_ns=copied - viewed,
                                    gather_descriptor_h2d_ns=launch - copied)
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
                 pipeline="sync", tile_pages=8, second=None, row_cache_bytes=0,
                 admission_hits=1, row_cache_policy="segmented", direct_fill=False):
        if pipeline not in ("sync", "event", "tiled") or tile_pages <= 0:
            raise ValueError("invalid pipeline or tile size")
        if pipeline != "sync" and (second is None or second is consumer):
            raise ValueError("two independent consumers required")
        self.store, self.session, self.consumer = store, session, consumer
        self.policy, self.overread_bps = policy, overread_bps
        self.pipeline, self.tile_pages = pipeline, tile_pages
        self.auto = None
        self.row_cache = None
        if row_cache_bytes:
            from .lab_row_cache import row_cache

            if policy != "exact":
                raise ValueError("C4 row caching requires exact reads")
            self.row_cache = row_cache(session.config["slab_bytes"], row_cache_bytes,
                                        1 if pipeline == "sync" else 2, mapped=getattr(consumer, "mapped", False),
                                        admission_hits=admission_hits, direct_fill=direct_fill, policy=row_cache_policy)
        if getattr(consumer, "hybrid", False) and (not self.row_cache or direct_fill):
            raise ValueError("hybrid consumption requires mapped row cache without direct fill")
        self.bindings, self.pending = {}, {}
        self.gpu_hits = None
        self.worker_slots = environ.get("HISPARSE_LAB_WORKER_SLOTS", "0") == "1"
        self.fast_refs = {} if self.worker_slots or (self.row_cache and self.row_cache.fast) else None
        self.consumers, self.next_slot = (consumer, second), 0
        self.trace = None
        self.native = self.fused_tiles = None
        self.slow = environ.get("HISPARSE_LAB_SLOW_SCATTER") == "1"
        self.fuse_h2d = (environ.get("HISPARSE_LAB_FUSE_H2D") == "1"
                         and hasattr(consumer, "bind_slot") and not consumer.mapped)

    def enable_auto(self, policy, mapped=None, hybrid=None):
        from .lab_row_cache import NativeRowCache

        if (self.bindings or self.pending or self.auto or self.consumer is None
                or getattr(self.consumer, "mapped", False) or self.policy != "exact"):
            raise ValueError("configure automatic routes before binding exact C4 pages")
        if len(policy.routes) > 1 and (not isinstance(self.row_cache, NativeRowCache)
                                       or not hasattr(self.row_cache.native, "configure")):
            raise ValueError("automatic routing requires the current native row cache")
        self._routes = {"off": self.consumers, "compact": self.consumers, "mapped": mapped,
                        "direct": mapped, "hybrid": hybrid}
        for name in policy.routes:
            pair = self._routes[name]
            if not pair or pair[0] is None or self.pipeline != "sync" and (pair[1] is None or pair[0] is pair[1]):
                raise ValueError("missing consumer for the requested C4 route")
            for consumer in pair:
                if consumer is None:
                    continue
                if (bool(getattr(consumer, "mapped", False)) != (name not in ("off", "compact"))
                        or bool(getattr(consumer, "hybrid", False)) != (name == "hybrid")):
                    raise ValueError("incorrect GPU consumer for automatic route")
        self.auto = policy

    def complete_step(self, onload_ns, through_ns):
        if self.pending:
            raise ops.DrainError("drain both C4 consumers before changing routes")
        old = self.auto.current
        route = self.auto.complete(onload_ns, through_ns)
        if route != old:
            self.row_cache.configure(route)
            self.consumers = self._routes[route]

    def prepare(self, pages):
        self.drain()
        if self.native is None:
            self.native = planner_backend() == "native"
            if self.worker_slots and (not self.native or not hasattr(_extension, "worker_plan")):
                raise ValueError("rebuild the native C4 planner for Worker slots")
            self.fused_tiles = (self.pipeline == "tiled" and self.native and _native_tiles is not None
                                and environ.get("HISPARSE_LAB_FUSED_TILES", "1") == "1")
        if self.fuse_h2d and self.consumer.window is None:
            count = 1 if self.pipeline == "sync" else 2
            capacity = self.row_cache.window if self.row_cache else self.session.config["slab_bytes"] // count
            for i in range(count):
                self.consumers[i].bind_slot(self.session.slab[i * capacity:(i + 1) * capacity])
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
                additions[ref] = scope, scope.acquire_cached_read_guard(ref), ref
            if additions:
                if hasattr(self.session, "prepare_scoped"):
                    self.session.prepare_scoped([(scope, ref) for ref, (scope, _, _) in additions.items()])
                else:
                    self.session.prepare([(scope._source_scope, ref) for ref, (scope, _, _) in additions.items()])
        except ops.DrainError:
            ops._quarantined.append((self, additions))
            raise
        except BaseException:
            for _, guard, _ in additions.values():
                guard.release()
            raise
        self.bindings.update(additions)
        if self.fast_refs is not None:
            for ref, binding in additions.items():
                self.fast_refs[id(ref)] = binding

    def retire(self, page):
        if self.gpu_hits and any(page is p for p, _ in self.gpu_hits.scope):
            raise RuntimeError("cannot retire immutable history before the GPU directory closes")
        if page.users == 1:
            self.drain()
            if self.row_cache:
                self.row_cache.retire(page.ref)
            self.session.retire(page.ref)
            _, guard, original = self.bindings.pop(page.ref)
            if self.fast_refs is not None:
                self.fast_refs.pop(id(original), None)
            guard.release()

    def _finish(self, slot):
        if slot not in self.pending:
            return
        start = perf_counter_ns()
        offset, source, dst = self.pending[slot]
        try:
            elapsed = self.consumers[slot].finish()
            self.session.release_buffer(offset)
            if self.row_cache:
                self.row_cache.release(slot)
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
            if self.gpu_hits:
                self.gpu_hits.close()
            if self.fuse_h2d:
                for consumer in (self._routes["off"] if self.auto else self.consumers):
                    if consumer is not None:
                        consumer.bind_slot(None)
            if self.row_cache:
                self.row_cache.close()
            self.session.close()
        except BaseException as exc:
            ops._quarantined.append(self)
            raise ops.DrainError("owner release has not been confirmed") from exc
        for _, guard, _ in self.bindings.values():
            guard.release()
        self.bindings.clear()
        if self.fast_refs is not None:
            self.fast_refs.clear()

    def _copy(self, plan, dst, stream):
        async_copy = self.pipeline != "sync"
        slot = self.next_slot
        consumer = self.consumers[slot]
        self._finish(slot)
        begin = perf_counter_ns()
        caching = self.row_cache and (not self.auto or self.auto.current != "off")
        if caching and self.row_cache.fast:
            metrics = {}
            source, plan, offset = self.row_cache.stage(self.session, plan, slot, self.fuse_h2d, metrics,
                                                        consumer, dst, stream)
        elif caching:
            metrics = Counter()
            source, plan, offset = self.row_cache.stage(self.session, plan, slot, self.fuse_h2d, metrics)
        elif async_copy or self.row_cache:
            capacity = self.row_cache.window if self.row_cache else self.session.config["slab_bytes"] // 2
            if self.fuse_h2d and plan.payload + 24 * len(plan.scatter) > capacity:
                raise BufferError("fused C4 plan exceeds bypass capacity")
            offset = slot * capacity
            source = self.session.transfer(plan.refs, plan.ranges, offset=offset, capacity=capacity)
        elif self.gpu_hits:
            if self.gpu_hits.cuda and stream is not None and stream != self.gpu_hits.stream:
                raise ValueError("C4 refill and native copy must share the directory stream")
            offset = 0
            source = self.session.transfer(plan.refs, plan.ranges, capacity=self.gpu_hits.scratch)
        else:
            offset = 0
            source = self.session.transfer(plan.refs, plan.ranges)
        visible = perf_counter_ns()
        refill = None
        try:
            if getattr(consumer, "hybrid", False):
                consumer.bind_cold(offset, plan.useful)
            if async_copy and hasattr(consumer, "submit"):
                counters = consumer.submit(source, dst, plan, stream)
                self.pending[slot] = (offset, source, dst)
            else:
                counters = consumer.copy(source, dst, plan, stream)
                if self.gpu_hits and self.gpu_hits.pending:
                    refill = self.gpu_hits.install(source, plan, counters)
        except ops.DrainError:
            ops._quarantined.append((self, source, dst))
            raise
        except BaseException:
            self.session.release_buffer(offset)
            if self.row_cache:
                self.row_cache.release(slot)
            raise
        if slot not in self.pending:
            self.session.release_buffer(offset)
            if self.row_cache:
                self.row_cache.release(slot)
        if async_copy:
            self.next_slot ^= 1
        if self.trace is not None:
            self.trace.append(("direct_visible", begin, visible))
            self.trace.append(("scatter_host", visible, refill[0] if refill else perf_counter_ns()))
            if refill:
                self.trace.append(("gpu_refill", *refill))
        if caching:
            if "row_cache_overlap_tiles" in metrics:
                for name, value in counters.items():
                    metrics[name] = metrics.get(name, 0) + value
                counters = metrics
            else:
                counters.update(metrics)
            counters.update(read_direct_ranges=len(plan.ranges), read_direct_planned_bytes=plan.useful,
                            read_direct_useful_bytes=plan.useful)
        else:
            counters.update(read_direct_visible_ns=visible - begin, read_submits=1, read_waits=1)
        return counters

    def gather_slots(self, layer, destination, pairs, stream):
        """Consume the Worker's physical slots before building Python per-page reads."""
        from .private_tail import PrivateTail

        started = perf_counter_ns()
        if self.fast_refs is None or layer.layout != C4 or layer._tensor_layout(destination) != C4:
            raise ValueError("unbound C4 Worker layout")
        dst = layer._raw(destination)
        tile = self.tile_pages if self.fused_tiles else 0
        required, encoded = _extension.worker_plan(pairs, dst.numel(), _POLICIES.index(self.policy),
                                                    self.overread_bps, tile)
        refs, seen = [], set()
        for block, mask in required:
            layer._check_page(block)
            page = layer.pages[block]
            if page.users <= 0 or (mask & page.valid) != mask:
                raise ValueError("unwritten or released Worker C4 rows")
            ref, tx = page.ref, page.transfer
            if isinstance(ref, PrivateTail):
                return False
            binding = self.fast_refs.get(id(ref)) or self.bindings.get(ref)
            if binding is None or binding[0] is not tx.store:
                raise ValueError("invalid or retired Lab C4 binding")
            key = id(binding[2])
            if key in seen:
                return False  # The general path deduplicates shared CoW sources.
            seen.add(key)
            refs.append(binding[2])
        if tile:
            plan = [_unpack(refs[i:i + tile], part, self.slow)
                    for i, part in zip(range(0, len(refs), tile), encoded, strict=True)]
        else:
            plan = _unpack(refs, encoded, self.slow)
        planned = perf_counter_ns()
        if self.trace is not None:
            self.trace.append(("c4_plan", started, planned))
        self._execute(tx, dst, plan, stream, started, planned, worker=True)
        return True

    def gather(self, reads, *, stream):
        import torch
        from .private_tail import PrivateTail

        started = perf_counter_ns()
        dst = reads[0][2][1]
        if dst.ndim != 1 or not dst.is_contiguous() or dst.dtype != torch.uint8:
            raise ValueError("expected a contiguous C4 byte view")
        groups, tails, pages = [], [], {}
        tx = None
        checked_src = checked_target = C4
        fast = self.fast_refs
        refs = []
        for transfer, request, item in reads:
            ref, destination, src, target, pairs = item
            if request is not None or dst is not destination:
                raise ValueError("invalid Lab C4 layout")
            if src is not checked_src or target is not checked_target:
                if src != C4 or target != C4:
                    raise ValueError("invalid Lab C4 layout")
                checked_src, checked_target = src, target
            if isinstance(ref, PrivateTail) and transfer is ref and ref.transfer.store._parent is self.store:
                tails.append((ref, item))
                continue
            binding = fast.get(id(ref)) if fast is not None else None
            if binding is None:
                binding = self.bindings.get(ref)
            if binding is None or binding[0] is not transfer.store:
                raise ValueError("invalid or retired Lab C4 binding")
            tx = transfer
            if fast is not None:
                idx = pages.setdefault(id(binding[2]), len(pages))
                if idx == len(refs):
                    refs.append(binding[2])
                groups.append((idx, pairs))
            else:
                groups.append((pages.setdefault(ref, len(pages)) if self.native else ref, pairs))
        if fast is not None:
            pages = refs
        if groups:
            if self.native:
                plan = _compiled(pages, groups, dst.numel(), self.policy, self.overread_bps, self.slow,
                                 self.tile_pages if self.fused_tiles else 0)
            else:
                plan = plan_c4(groups, dst.numel(), self.policy, overread_bps=self.overread_bps)
        planned = perf_counter_ns()
        if self.trace is not None:
            self.trace.append(("c4_plan", started, planned))
        if tails:
            for ref, item in tails:
                ref.gather_batch([item], stream=stream)
            if self.trace is not None:
                self.trace.append(("private_tail", planned, perf_counter_ns()))
        if not groups:
            return
        self._execute(tx, dst, plan, stream, started, planned)

    def _execute(self, tx, dst, plan, stream, started, planned, *, worker=False):
        counters = Counter()
        if worker:
            counters["read_worker_slot_batches"] = 1
        split_tiles = self.pipeline == "tiled" and not self.fused_tiles
        if self.fused_tiles:
            parts = plan
            counters["read_direct_native_tiles"] = len(parts)
        else:
            parts = tiles(plan, self.tile_pages) if split_tiles else (plan,)
        split = perf_counter_ns() if split_tiles else 0
        payload = useful = selected = ranges = page_count = 0
        for part in parts:
            if split_tiles:
                counters["read_tile_split_ns"] += perf_counter_ns() - split
            counters.update(self._copy(part, dst, stream))
            payload += part.payload
            useful += part.useful
            selected += part.selected
            ranges += len(part.ranges)
            page_count += len(part.refs)
            if split_tiles:
                split = perf_counter_ns()
        counters.update(read_direct_plan_ns=planned - started, read_direct_extra_bytes=payload - useful)
        if self.auto and len(self.auto.routes) > 1:
            mode = self.auto.current
            counters["row_auto_" + mode + "_tiles"] = counters["row_cache_tiles"] or counters["read_submits"]
            if mode == "off":
                counters["row_auto_bypass_rows"] = useful // 584
            self.auto.note(counters, useful // 584)
        if self.row_cache and (not self.auto or self.auto.current != "off"):
            counters.update(row_cache_batches=1, row_cache_full_batches=int(not counters["row_cache_misses"]))
        else:
            counters.update(read_direct_ranges=ranges, read_direct_planned_bytes=payload, read_direct_useful_bytes=useful)
        tx._record("read", started, page_count * C4.page_bytes, selected, "direct",
                   counters, pages=page_count)
