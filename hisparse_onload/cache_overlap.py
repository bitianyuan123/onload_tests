"""Issue independent cache hits before fetching the cold part of a demand group."""

from collections import Counter
from contextlib import ExitStack
from itertools import groupby
from operator import itemgetter
from time import perf_counter_ns

from . import ops
from .layout import compile_spans


def _independent(entries):
    intervals = []
    buffers = {}
    device = None
    for _, _, (ref, dst, src, target, pairs) in entries:
        key = id(dst)
        if key not in buffers:
            buf = ops._bytes(dst, True)
            if ops._tensor(buf):
                if device is not None and device != buf.device:
                    return False
                device = buf.device
                buffers[key] = buf.data_ptr(), buf.numel()
            else:
                buffers[key] = buf.ctypes.data, buf.size
        base, limit = buffers[key]
        spans = compile_spans(src, target, pairs, ref.size, limit)
        if not len(spans) or len(intervals) + len(spans) > 4096:
            return False
        intervals.extend((base + dst_off, base + dst_off + length) for _, dst_off, length in spans.tolist())
    intervals.sort()
    return all(a[1] <= b[0] for a, b in zip(intervals, intervals[1:]))


def _ordered(entries, stream):
    for (tx, request), group in groupby(entries, key=itemgetter(0, 1)):
        tx._cached_chunk([entry[2] for entry in group], stream, request)


def _finish_hot(tx, done, hot, start, issued, counts):
    wait_start = perf_counter_ns() if tx.profile else 0
    try:
        done.wait()
    except ops.DrainError:
        ops._quarantined.append((hot, done))
        raise
    finally:
        if tx.profile:
            counts["cache_hot_wait_ns"] += perf_counter_ns() - wait_start
    if tx.profile:
        counts.update(getattr(done, "mapped_stats", {}))
        counts.update(host_cache_batch_fences=1, host_cache_batch_pages=len(hot),
                      read_host_cache_selected_bytes=done.copied_bytes, host_cache_submit_ns=issued-start,
                      host_cache_drain_release_ns=perf_counter_ns()-wait_start)
        # The cold service interval is charged separately, even if DMA covered all of it.
        tx._record("read", start + (wait_start - issued), sum(o[2][0].size for o in hot),
                   done.copied_bytes, "host_cache", {}, pages=len(hot))


def _fetch_cold(tx, cold, stream, admissions, counts):
    if tx.rh2d_mode != "staged" or tx.host_cache.fill_path == "dualreg":
        for (owner, request), group in groupby(cold, key=itemgetter(0, 1)):
            items = [entry[2] for entry in group]
            owner._cached_chunk(items, stream, request,
                                preclassified={i[0]: None for i in items if i[0] in admissions})
        return
    todo = []
    for owner, request, item in cold:
        begin = perf_counter_ns() if tx.profile else 0
        loan = owner._cached_read(item[0], join=True)
        if tx.profile:
            counts["host_cache_pending_lookup_ns"] += perf_counter_ns() - begin
        if loan is None:
            todo.append((owner, request, item))
        else:
            owner._copy_cached(loan, item, stream, True)
    if not todo:
        return
    if tx.scoped_reads:
        tx._gather_scoped_chunk(todo, stream, admissions)
    elif tx.batch_acquire and callable(getattr(tx.store, "acquire_reads", None)):
        tx._gather_chunk([entry[2] for entry in todo], stream, todo[0][1], admissions)
    else:
        for owner, request, item in todo:
            owner._gather_source(item, stream, request, item[0] in admissions)


def gather_mixed(tx, entries, stream):
    counts = Counter()
    start = perf_counter_ns() if tx.profile else 0
    if not _independent(entries):
        if tx.profile:
            with tx._lock:
                tx._counts["cache_ordered_groups"] += 1
        return _ordered(entries, stream)
    if tx.profile:
        counts["cache_range_check_ns"] += perf_counter_ns() - start
    hot, cold, admissions = [], [], set()
    loans = []
    try:
        start = perf_counter_ns() if tx.profile else 0
        for entry in entries:
            owner, _, item = entry
            ref, _, src, _, pairs = item
            loan, admit = owner._observe_cache(ref)
            if loan is None:
                cold.append(entry)
                if admit:
                    admissions.add(ref)
            else:
                loans.append(loan)
                hot.append(entry)
            if tx.profile:
                kind = "host_cache_hit" if loan is not None else "host_cache_miss"
                counts[kind + "_pages"] += 1
                counts[kind + "_selected_bytes"] += len(pairs) * sum(s.length for s in src.segments)
        if tx.profile:
            counts["host_cache_lookup_ns"] += perf_counter_ns() - start
            counts.update(cache_mixed_groups=int(bool(hot and cold)), cache_group_hot_pages=len(hot),
                          cache_group_cold_pages=len(cold))
        done = None
        if hot and all(ops._tensor(e[2][1]) and e[2][1].is_cuda and l.lease.tensor is not None
                       for e, l in zip(hot, loans)):
            start = perf_counter_ns() if tx.profile else 0
            try:
                done = ops.gather_cached_batch(((l.lease.tensor, *e[2][1:]) for e, l in zip(hot, loans)), stream=stream)
            except ops.DrainError:
                ops._quarantined.append(loans)
                loans = []
                raise
            issued = perf_counter_ns() if tx.profile else 0
        elif hot:
            for i, (owner, _, item) in enumerate(hot):
                loan, loans[i] = loans[i], None
                owner._copy_cached(loan, item, stream, False)
        try:
            if cold:
                begin = perf_counter_ns() if tx.profile else 0
                _fetch_cold(tx, cold, stream, admissions, counts)
                if tx.profile:
                    counts["cache_cold_service_ns"] += perf_counter_ns() - begin
                    if done is not None:
                        counts["cache_hot_deferred_groups"] += 1
        finally:
            if done is not None:
                try:
                    _finish_hot(tx, done, hot, start, issued, counts)
                except ops.DrainError:
                    ops._quarantined.append(loans)
                    loans = []
                    raise
    finally:
        if tx.profile:
            with tx._lock:
                tx._counts.update(counts)
        with ExitStack() as releases:
            for loan in loans:
                if loan is not None:
                    releases.callback(tx._release_read, loan)
