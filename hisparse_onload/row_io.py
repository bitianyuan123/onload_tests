"""Translate verified logical row plans to compact, fixed-stride DRAM slots."""

from collections import Counter
from contextlib import ExitStack
from functools import lru_cache
from time import perf_counter_ns

from . import ops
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


def plan(store, items, stride):
    pages, consumers, outputs = {}, {}, []
    buffers, intervals = {}, []
    for ref, dst, src, target, pairs in items:
        if id(dst) not in buffers:
            buf = ops._bytes(dst, True)
            device = str(buf.device) if ops._tensor(buf) else "cpu"
            if buffers and device != next(iter(buffers.values()))[0]:
                raise ValueError("mixed row destination devices")
            buffers[id(dst)] = device, buf.data_ptr() if ops._tensor(buf) else buf.ctypes.data, len(buf)
        _, base, bound = buffers[id(dst)]
        spans = compile_spans(src, target, pairs, ref.size, bound)
        if not len(spans):
            continue
        intervals.extend((base + offset, base + offset + n) for _, offset, n in spans.tolist())
        if ref.durable or not isinstance(src, RowLayout) or ref.size != src.page_bytes:
            raise ValueError("row residency requires one volatile immutable page per object")
        page = pages.get(ref)
        if page is None:
            page = pages[ref] = Page(store, ref, store.cached_read_version(ref), src)
        elif page.layout != src:
            raise ValueError("inconsistent source layout in one row demand")
        physical, width = slot_layout(src, stride)
        group = len(outputs)
        outputs.append((page, dst, target, physical, width))
        rows = _small_pairs(pairs)
        if rows is None or len(rows) * len(src.segments) != len(spans):
            rows = row_pairs(pairs).tolist()
        for source, index in rows:
            consumers.setdefault((page, source), []).append((group, index))
    intervals.sort()
    if any(end > lower for (_, end), (lower, _) in zip(intervals, intervals[1:])):
        raise ValueError("overlapping cache row destinations")
    return pages, consumers, outputs


def transfers(slots, stride):
    for (page, row), slot in slots.items():
        base = slot * stride
        for s in page.layout.segments:
            yield page.ref, s.offset + row * s.stride, base, s.length
            base += s.length


def fill_packed(tx, slab, parts):
    grouped = {}
    for ref, start, dst, n in parts:
        grouped.setdefault(ref, []).append((start, dst, n))
    requests = [(ref, cold_union((s, n) for s, _, n in entries)) for ref, entries in grouped.items()]
    if any(tx.store.sparse_read_granularity(ref) != 1 for ref, _ in requests):
        raise ValueError("packed row fill requires byte-granularity reads")
    size = sum(n for _, _, _, n in parts)
    if size > tx.store.window_bytes and len(parts) > 1:
        mid = len(parts) // 2
        return fill_packed(tx, slab, parts[:mid]) + fill_packed(tx, slab, parts[mid:])
    output = memoryview(ops._bytes(slab, True)).cast("B")
    started = perf_counter_ns()
    with ExitStack() as cleanup:
        leases, _ = tx.store.acquire_sparse_reads(requests)
        for lease in leases:
            cleanup.callback(tx._release_read, lease)
        received = perf_counter_ns()
        moved = 0
        for (ref, ranges), lease in zip(requests, leases, strict=True):
            if tuple(lease.ranges) != ranges:
                raise ValueError("inexact or incomplete packed READ")
            src = memoryview(lease.view).cast("B")
            mapping = RangeMap(ranges, len(src), ref.size)
            for offset, dest, size in grouped[ref]:
                pos = mapping.offset(offset, size)
                output[dest:dest+size] = src[pos:pos+size]
                moved += size
    return Counter(read_sparse_raw_cold_bytes=moved, read_sparse_planned_bytes=moved,
                   row_sdk_copy_bytes=moved, row_sdk_get_ns=received-started,
                   row_sdk_copy_release_ns=perf_counter_ns()-received)


def scatter(slab, slots, consumers, outputs, stream):
    if not slots:
        return Counter()
    groups = {}
    for key, slot in slots.items():
        for i, dst in consumers[key]:
            _, target, layout, physical, _ = outputs[i]
            index = (id(target), layout, physical)
            if index not in groups:
                groups[index] = (slab, target, physical, layout, [])
            groups[index][-1].append((slot, dst))
    copies = list(groups.values())
    started = perf_counter_ns()
    counters = Counter()
    if ops._tensor(copies[0][1]) and copies[0][1].is_cuda:
        done = ops.gather_cached_batch(copies, stream=stream)
        submitted = perf_counter_ns()
        done.wait()
        counters.update(getattr(done, "mapped_stats", {}))
        counters["host_cache_submit_ns"] = submitted - started
        counters["host_cache_drain_release_ns"] = perf_counter_ns() - submitted
    else:
        for item in copies:
            ops.gather_rows(*item, stream=stream).wait()
    counters["row_scatter_ns"] = perf_counter_ns() - started
    return counters


def split(consumers, outputs, hits, stride):
    misses = {}
    hit_bytes = hit_unique = hit_requests = selected = unique = requests = 0
    for key, rows in consumers.items():
        width = slot_layout(key[0].layout, stride)[1]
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
    cold = [(outputs[i][0].ref, outputs[i][1], outputs[i][0].layout, outputs[i][2], rows)
            for i, rows in misses.items()]
    counts = Counter(row_requests=requests, row_hits=hit_requests, row_unique=len(consumers),
                     row_unique_hits=len(hits), row_batches=1, row_full_hit_batches=int(not cold),
                     row_selected_bytes=selected, row_hit_bytes=hit_bytes, row_unique_bytes=unique,
                     row_unique_hit_bytes=hit_unique, row_partial_batches=int(bool(cold and hits)),
                     read_host_cache_selected_bytes=hit_bytes)
    return cold, counts
