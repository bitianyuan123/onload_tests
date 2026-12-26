"""Translate verified logical row plans to compact, fixed-stride DRAM slots."""

from collections import Counter
from contextlib import ExitStack
from functools import lru_cache
from time import perf_counter_ns

import numpy as np

from . import ops
from .extents import ExtentLayout
from .layout import RowLayout, Segment, _small_pairs, compile_spans, row_pairs
from .row_directory import Page
from .sparse_reads import RangeMap, cold_union


@lru_cache(maxsize=128)
def slot_layout(source, stride):
    segments, offset = [], 0
    for s in source.segments:
        segments.append(Segment(offset, stride, s.length))
        offset += s.length
    if offset > stride:
        raise ValueError("cache slot is smaller than one complete KV row")
    return RowLayout(1, stride, tuple(segments)), offset


class NativeOutputs(list):
    def __init__(self, engine):
        super().__init__()
        self.engine = engine
        self.records = []
        self.targets = {}


class PageBindings:
    """Small direct-mapped identity cache. The reader serializes lookup and discard."""

    def __init__(self):
        self.clear()

    def clear(self):
        self._pages = [None] * 128

    def bind(self, store, ref, src):
        version = store.cached_read_version(ref)
        addr = id(ref)
        index = ((addr >> 4) ^ (addr >> 12)) & 127
        page = self._pages[index]
        if (page is None or page.scope is not store or page.ref is not ref or page.layout is not src
                or page.version != version):
            page = self._pages[index] = Page(store, ref, version, src)
        return page


@lru_cache(maxsize=128)
def _slot_segments(source, physical, target):
    if tuple(s.length for s in source.segments) != tuple(s.length for s in physical.segments):
        raise ValueError("cache planes must match the stored segments")
    if tuple(s.length for s in source.segments) != tuple(s.length for s in target.segments):
        raise ValueError("logical segment lengths do not match")
    return tuple((a.offset, a.stride, b.offset, b.stride, a.length)
                 for a, b in zip(physical.segments, target.segments))


def plane_layout(widths, slots, stride):
    if (type(widths) not in (tuple, list) or not widths or any(type(n) is not int or n <= 0 for n in widths)
            or sum(widths) > stride):
        raise ValueError("expected positive slot segments within one row")
    segments, base = [], 0
    for n in widths:
        segments.append(Segment(base, n, n))
        base += slots * n
    return RowLayout(slots, slots * stride, tuple(segments))


def _pairs(pairs):
    if type(pairs) is np.ndarray and pairs.ndim == 2 and pairs.shape[1] == 2 and pairs.dtype.kind in "iu":
        return pairs.tolist()
    if type(pairs) in (list, tuple) and all(type(p) in (list, tuple) and len(p) == 2
                                            and type(p[0]) is int and type(p[1]) is int for p in pairs):
        return pairs
    return row_pairs(pairs).tolist()


def _bind_page(store, ref, src, bindings):
    if bindings is not None:
        return bindings.bind(store, ref, src)
    return Page(store, ref, store.cached_read_version(ref), src)


def plan(store, items, stride, planes=None, engine=None, slab=None, bindings=None, *, scopes=None):
    pages, consumers = {}, {}
    outputs = NativeOutputs(engine) if engine is not None else []
    buffers, intervals = {}, []
    raw_pairs = getattr(engine, "PAIR_BUFFER", False)
    last_src = last_target = None
    for ref, dst, src, target, pairs in items:
        if id(dst) not in buffers:
            buf = ops._bytes(dst, True)
            device = str(buf.device) if ops._tensor(buf) else "cpu"
            if device == "cpu" and slab is not None and np.shares_memory(buf, ops._bytes(slab, False)):
                raise ValueError("cache destinations must not alias the row slab")
            if buffers and device != next(iter(buffers.values()))[0]:
                raise ValueError("mixed row destination devices")
            buffers[id(dst)] = device, buf.data_ptr() if ops._tensor(buf) else buf.ctypes.data, len(buf)
            if engine is not None:
                outputs.targets[id(dst)] = buf
        _, base, bound = buffers[id(dst)]
        if engine is not None:
            if raw_pairs and (type(pairs) in (list, tuple) or
                              (type(pairs) is np.ndarray and pairs.ndim == 2 and pairs.shape[1] == 2
                               and pairs.dtype.kind in "iu" and pairs.dtype.isnative
                               and pairs.flags.c_contiguous)):
                rows = pairs
            else:
                rows = _pairs(pairs)
            if not len(rows):
                continue
        else:
            spans = compile_spans(src, target, pairs, ref.size, bound)
            if not len(spans):
                continue
            intervals.extend((base + offset, base + offset + n) for _, offset, n in spans.tolist())
        if (ref.durable or not isinstance(src, RowLayout) or ref.size != src.page_bytes
                or not isinstance(target, RowLayout)):
            raise ValueError("row residency requires one volatile immutable page per object")
        key = (ref, src) if isinstance(src, ExtentLayout) else ref
        page = pages.get(key)
        if page is None:
            page = pages[key] = _bind_page(scopes[ref][0].store if scopes is not None else store,
                                           ref, src, bindings)
        elif page.layout != src:
            raise ValueError("inconsistent source layout in one row demand")
        if src is not last_src or target is not last_target:
            physical = planes or slot_layout(src, stride)[0]
            if engine is not None or planes is not None:
                segments = _slot_segments(src, physical, target)
            last_src, last_target = src, target
        group = len(outputs)
        outputs.append((page, dst, target, physical, page.width))
        if engine is not None:
            outputs.records.append((page, rows, src.page_rows, target.page_rows, target.page_bytes,
                                    segments, base, bound, id(dst)))
            continue
        rows = _small_pairs(pairs)
        if rows is None or len(rows) * len(src.segments) != len(spans):
            rows = row_pairs(pairs).tolist()
        for source, index in rows:
            consumers.setdefault((page, source), []).append((group, index))
    if engine is not None:
        try:
            consumers = engine.plan(outputs.records)
        except TypeError:
            # Nested array-likes and NumPy scalars use the full compatibility parser.
            outputs.records = [(r[0], _pairs(r[1]), *r[2:]) for r in outputs.records]
            consumers = engine.plan(outputs.records)
        return pages, consumers, outputs
    intervals.sort()
    if any(end > lower for (_, end), (lower, _) in zip(intervals, intervals[1:])):
        raise ValueError("overlapping cache row destinations")
    return pages, consumers, outputs


def transfers(slots, stride, planes=None):
    if planes is None:
        for (page, row), slot in slots.items():
            base = slot * stride
            for s in page.layout.segments:
                yield page.ref, s.offset + row * s.stride, base, s.length
                base += s.length
        return
    for i, plane in enumerate(planes.segments):
        previous = None
        for (page, row), slot in slots.items():
            s = page.layout.segments[i]
            src = s.offset + row * s.stride
            dst = plane.offset + slot * plane.stride
            if previous is page and src == start + length and dst == target + length:
                length += s.length
            else:
                if previous is not None:
                    yield previous.ref, start, target, length
                previous, start, target, length = page, src, dst, s.length
        if previous is not None:
            yield previous.ref, start, target, length


def transfer_list(slots, stride, planes=None, engine=None):
    if engine is not None and hasattr(engine, "transfers"):
        return engine.transfers(slots, stride, planes)
    return list(transfers(slots, stride, planes))


def fill_packed(tx, slab, parts, unpack=None):
    grouped = {}
    for ref, start, dst, n in parts:
        grouped.setdefault(ref, []).append((start, dst, n))
    requests = [(ref, cold_union((s, n) for s, _, n in entries)) for ref, entries in grouped.items()]
    if any(tx.store.sparse_read_granularity(ref) != 1 for ref, _ in requests):
        raise ValueError("packed row fill requires byte-granularity reads")
    size = sum(n for _, _, _, n in parts)
    if size > tx.store.window_bytes and len(parts) > 1:
        mid = len(parts) // 2
        return fill_packed(tx, slab, parts[:mid], unpack) + fill_packed(tx, slab, parts[mid:], unpack)
    output = memoryview(ops._bytes(slab, True)).cast("B")
    started = perf_counter_ns()
    with ExitStack() as cleanup:
        leases, _ = tx.store.acquire_sparse_reads(requests)
        for lease in leases:
            cleanup.callback(tx._release_read, lease)
        received = perf_counter_ns()
        moved, packed = 0, []
        for (ref, ranges), lease in zip(requests, leases, strict=True):
            if tuple(lease.ranges) != ranges:
                raise ValueError("inexact or incomplete packed READ")
            if unpack is not None:
                packed.append((lease.view, ref.size, ranges, grouped[ref]))
                continue
            src = memoryview(lease.view).cast("B")
            mapping = RangeMap(ranges, len(src), ref.size)
            for offset, dest, size in grouped[ref]:
                pos = mapping.offset(offset, size)
                output[dest:dest+size] = src[pos:pos+size]
                moved += size
        if unpack is not None:
            moved = unpack(output, packed)
            if moved != sum(part[-1] for part in parts):
                raise ValueError("short native row unpack")
    return Counter(row_native_unpack_calls=int(unpack is not None), read_sparse_raw_cold_bytes=moved, read_sparse_planned_bytes=moved,
                   row_sdk_copy_bytes=moved, row_sdk_get_ns=received-started,
                   row_sdk_copy_release_ns=perf_counter_ns()-received)


def _scatter_groups(slab, slots, consumers, outputs):
    if isinstance(outputs, NativeOutputs):
        spans = outputs.engine.remap(outputs.records, slots, consumers, len(slab))
        return [(slab, outputs.targets[i], np.frombuffer(data, dtype=np.int64).reshape(-1, 3))
                for i, data in spans.items()]
    groups = {}
    for key, slot in slots.items():
        for i, dst in consumers[key]:
            _, target, layout, physical, _ = outputs[i]
            index = (id(target), layout, physical)
            if index not in groups:
                groups[index] = (slab, target, physical, layout, [])
            groups[index][-1].append((slot, dst))
    return list(groups.values())


def _submit_hot(copies, stream, outputs, counts):
    if getattr(outputs, "scatter", None) is not None:
        return outputs.scatter.submit_rows(copies, stream, counts)
    if len(copies[0]) == 3:
        return ops._gather_planned(copies, stream)
    return ops.gather_cached_batch(copies, stream=stream)


def _separate_granules(hits, consumers, outputs, granule):
    # plan() already proved byte disjointness. Only the two boundary granules can be shared.
    if granule == 1:
        return True
    if isinstance(outputs, NativeOutputs) and hasattr(outputs.engine, "separate_targets"):
        return outputs.engine.separate_targets(outputs.records, consumers, hits, granule)
    edges = {}
    for key, rows in consumers.items():
        hot = key in hits
        for i, dst in rows:
            _, target, layout, _, _ = outputs[i]
            base = target.data_ptr()
            for segment in layout.segments:
                end = base + layout.end(dst, segment)
                for edge in ((end - segment.length) // granule, (end - 1) // granule):
                    if edges.setdefault(edge, hot) != hot:
                        return False
    return True


def separate_slots(slab, hits, cold, stride, planes, granule, engine=None):
    if granule == 1:
        return True
    base = slab.data_ptr() if ops._tensor(slab) else slab.ctypes.data
    if engine is not None and hasattr(engine, "separate_slots"):
        return engine.separate_slots(engine.transfers(hits, stride, planes), cold, base, granule)
    edges = set()
    for _, _, offset, length in transfers(hits, stride, planes):
        edges.add((base + offset) // granule)
        edges.add((base + offset + length - 1) // granule)
    return all((base + offset) // granule not in edges and
               (base + offset + length - 1) // granule not in edges
               for _, _, offset, length in cold)


class HotScatter:
    """One side stream per serialized reader. The enclosing guard outlives both writers."""

    def __init__(self, granule):
        self.granule = granule
        self.stream = None

    def _select_stream(self, target, consumer):
        import torch

        if consumer is None:
            consumer = torch.cuda.current_stream(target.device)
        if consumer.device != target.device:
            raise ValueError("row consumer stream belongs to a different device")
        with torch.cuda.stream(consumer):
            if torch.cuda.is_current_stream_capturing():
                raise RuntimeError("overlapped row reads require eager execution")
        if self.stream is None or self.stream.device != target.device or self.stream == consumer:
            self.stream = torch.cuda.Stream(device=target.device)
        if self.stream == consumer:
            return None
        self.stream.wait_stream(consumer)
        return self.stream

    def submit(self, slab, hits, consumers, outputs, stream, counts):
        start = perf_counter_ns()
        target = outputs[0][1]
        if not ops._tensor(target) or not target.is_cuda:
            counts["row_overlap_cpu_skips"] += 1
            return None
        if not _separate_granules(hits, consumers, outputs, self.granule):
            counts["row_overlap_conflicts"] += 1
            counts["row_overlap_conflict_ns"] = perf_counter_ns() - start
            return None
        side = self._select_stream(target, stream)
        if side is None:
            counts["row_overlap_stream_skips"] += 1
            return None
        copies = _scatter_groups(slab, hits, consumers, outputs)
        ready = perf_counter_ns()
        done = _submit_hot(copies, side, outputs, counts)
        submitted = perf_counter_ns()
        counts["row_overlap_prepare_ns"] = ready - start
        counts["host_cache_submit_ns"] = submitted - ready
        return done, start, submitted

    @staticmethod
    def finish(ticket, counts, returned):
        done, start, submitted = ticket
        try:
            done.wait()
        except BaseException as exc:
            ops._quarantined.append(ticket)
            raise ops.DrainError("hot row completion unconfirmed") from exc
        if done.copied_bytes != counts["row_hit_bytes"]:
            raise ops.DrainError("unexpected hot row completion length")
        drained = perf_counter_ns()
        counts.update(getattr(done, "mapped_stats", {}))
        counts.update(row_overlap_batches=1, row_overlap_cold_ns=returned - submitted,
                      row_overlap_wall_ns=drained - start, host_cache_drain_release_ns=drained - returned,
                      row_scatter_ns=counts["host_cache_submit_ns"] + drained - returned)
        return submitted - start


def scatter(slab, slots, consumers, outputs, stream):
    if not slots:
        return Counter()
    prepare = perf_counter_ns()
    copies = _scatter_groups(slab, slots, consumers, outputs)
    started = perf_counter_ns()
    counters = Counter(row_remap_ns=started - prepare)
    if ops._tensor(copies[0][1]) and copies[0][1].is_cuda:
        done = _submit_hot(copies, stream, outputs, counters)
        submitted = perf_counter_ns()
        done.wait()
        counters.update(getattr(done, "mapped_stats", {}))
        counters["host_cache_submit_ns"] = submitted - started
        counters["host_cache_drain_release_ns"] = perf_counter_ns() - submitted
    elif isinstance(outputs, NativeOutputs):
        src = ops._bytes(slab, False)
        for _, dst, spans in copies:
            ops._host_copy(src, dst, spans)
    else:
        for item in copies:
            ops.gather_rows(*item, stream=stream).wait()
    counters["row_scatter_ns"] = perf_counter_ns() - started
    return counters


def split(consumers, outputs, hits, stride):
    if isinstance(outputs, NativeOutputs) and not hits:
        _, misses, _, totals = outputs.engine.partition(consumers, {}, {}, {}, 0, False)
        return split_result(consumers, outputs, hits, misses, totals)
    misses = {}
    hit_bytes = hit_unique = hit_requests = selected = unique = requests = 0
    for key, rows in consumers.items():
        width = key[0].width
        size = len(rows) * width
        requests += len(rows)
        selected += size
        unique += width
        if key in hits:
            hit_bytes += size
            hit_unique += width
            hit_requests += len(rows)
        else:
            for group, dst in rows:
                misses.setdefault(group, []).append((key[1], dst))
    return split_result(consumers, outputs, hits, misses, (selected, unique, requests, hit_bytes, hit_unique, hit_requests))


def split_result(consumers, outputs, hits, misses, totals):
    selected, unique, requests, hit_bytes, hit_unique, hit_requests = totals
    cold = [(outputs[i][0].ref, outputs[i][1], outputs[i][0].layout, outputs[i][2], rows)
            for i, rows in misses.items()]
    counts = Counter(row_requests=requests, row_hits=hit_requests, row_unique=len(consumers),
                     row_unique_hits=len(hits), row_batches=1, row_full_hit_batches=int(not cold),
                     row_selected_bytes=selected, row_hit_bytes=hit_bytes, row_unique_bytes=unique,
                     row_unique_hit_bytes=hit_unique, row_partial_batches=int(bool(cold and hits)),
                     read_host_cache_selected_bytes=hit_bytes)
    return cold, counts
