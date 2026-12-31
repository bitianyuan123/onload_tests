"""Bounded native receive windows shared by compatible targets of one forward call."""

from contextlib import ExitStack
from time import perf_counter_ns
from types import SimpleNamespace

import numpy as np

from . import cpu_plan, ops
from .layout import CompactSource
from .private_tail import PrivateTail


def _layout(layout):
    return (layout.page_rows, layout.page_bytes, tuple((s.offset, s.stride, s.length) for s in layout.segments))


def _decline(tx, reason):
    if tx.profile:
        with tx._lock:
            tx._counts["read_row_decline_" + reason] += 1
    return False


class RowIndex:
    def __init__(self, tx, layout):
        self._lock = tx._lock
        self._layout = layout
        self.sdk = tx.store.new_row_index(layout.page_rows)
        self.tails = {}

    @property
    def batch_history(self):
        return getattr(self.sdk, "batch_history", False)

    def install_history(self, owner, entries):
        if (not self.batch_history or getattr(owner, "_lock", None) is not self._lock
                or not owner.scoped_reads):
            return False
        pages, refs, masks = [], [], []
        for block, page in entries:
            if (page.transfer is not owner or block in self.tails or not page.valid
                    or getattr(page.ref, "size", None) != self._layout.page_bytes):
                return False
            pages.append(block)
            refs.append(page.ref)
            masks.append(page.valid)
        return self.sdk.install_history(pages, owner.store, refs, masks)

    def set(self, page_id, owner, ref, valid_mask):
        self.tails.pop(page_id, None)
        if (getattr(owner, "_lock", None) is not self._lock or not owner.scoped_reads
                or not valid_mask):
            self.sdk.erase(page_id)
            return False
        if isinstance(ref, PrivateTail):
            if not owner.merge_tails or valid_mask & ~ref.mask:
                self.sdk.erase(page_id)
                return False
            self.sdk.set_local(page_id, valid_mask)
            self.tails[page_id] = ref
            return True
        if getattr(ref, "size", None) != self._layout.page_bytes:
            self.sdk.erase(page_id)
            return False
        return self.sdk.set(page_id, owner.store, ref, valid_mask)

    def append_local(self, blocks, refs):
        """Publish a completed append without replacing any backing storage or grant."""
        append = getattr(self.sdk, "append_local", None)
        if append is None or not 1 < len(blocks) == len(refs):
            return False
        masks = []
        for block, ref in zip(blocks, refs):
            old = self.tails.get(block)
            if (old is None or not isinstance(ref, PrivateTail) or old.complete or ref.complete
                    or ref.transfer is not old.transfer or ref.data is not old.data
                    or ref.transfer._lock is not self._lock or not ref.transfer.scoped_reads
                    or not ref.transfer.merge_tails):
                return False
            masks.append(ref.mask)
        if not append(blocks, masks):
            return False
        self.tails.update(zip(blocks, refs))
        return True

    def erase(self, page_id):
        self.tails.pop(page_id, None)
        self.sdk.erase(page_id)

    def clear(self):
        self.tails.clear()
        self.sdk.clear()


def _indexed(tx, slots, targets, layout, dst, indexes, bounds, capacity, tail_reads):
    tables = []
    for layer in indexes:
        if any(not isinstance(t, RowIndex) or t._layout != layout or t._lock is not tx._lock
               for t in layer.values()):
            return None
        tables.append({slot: t.sdk for slot, t in layer.items()})

    def prepare_local(selected):
        for layer, (tensor, _) in zip(indexes, targets, strict=True):
            for slot, page, pairs in selected:
                tail = layer[slot].tails.get(page)
                if tail is None or any(not (tail.mask >> row) & 1 for row, _ in pairs):
                    raise ValueError("missing or unwritten indexed tail")
                tail.transfer.store.check_local_access()
                tail_reads.append((tail, tensor, layout, dst, pairs))
        return True

    return tx.store.acquire_indexed_rows(slots, tables, _layout(layout), _layout(dst), bounds, capacity,
                                         prepare_local=prepare_local)


def _slots(rows):
    if rows.shape[1] == 3:
        return np.ascontiguousarray(rows, dtype=np.int64)
    slots = np.empty((len(rows), 3), dtype=np.int64)
    slots[:, 0] = 0
    slots[:, 1:] = rows
    return slots


def _stripe(rows, chunk, width):
    if not width or len(rows) <= chunk or width > chunk:
        return rows, chunk
    chunk -= chunk % width
    windows = (len(rows) + chunk - 1) // chunk
    blocks, tail = divmod(len(rows), width)
    source = rows[:blocks*width].reshape(blocks,width,-1)
    order = np.arange(blocks).reshape(-1)
    if not blocks % windows:
        order = order.reshape(-1,windows).T.ravel()
    else:
        height = (blocks + windows - 1) // windows
        grid = np.arange(height * windows).reshape(height, windows).T.ravel()
        order = grid[grid < blocks]
    ordered = np.empty_like(rows)
    np.take(source, order, axis=0, out=ordered[:blocks*width].reshape(source.shape))
    if tail:
        ordered[-tail:] = rows[-tail:]
    return ordered, ((blocks + bool(tail) + windows - 1) // windows) * width


def _pipeline(tx, rows, chunk, depth, targets, layout, indexes, submit, finish, pending):
    # CUDA stays on the caller. A native lease returns to its reader after the CUDA fence.
    bounds = [t.numel() * t.element_size() if ops._tensor(t) and t.is_contiguous() else len(ops._bytes(t, True))
              for t, _ in targets]
    dst = targets[0][1]
    capacity = ((min(bounds) + dst.page_bytes - 1) // dst.page_bytes) * dst.page_rows
    ready = []
    cursor = 0
    defer = getattr(tx, "index_defer_last", 0)
    lone_close = defer_last = defer_ready = 0
    eager = getattr(tx, "index_ready_first", False)
    reserve = min(depth, getattr(tx, "index_workers", depth))
    clock = perf_counter_ns if tx.profile else None
    stages = getattr(tx, "read_stages", None)

    pipeline = stages.pipeline() if stages else None

    def read(part, stamp, window):
        begin = clock() if clock else 0
        start = stages.start() if stages else None
        slots = _plan_slots(tx, part, True)
        tails = []
        held = _indexed(tx, slots, targets, layout, dst, indexes, bounds, capacity, tails)
        if window is not None:
            window.update(reader_start_ns=begin, reader_end_ns=clock())
        if stages:
            stages.finish("reader", start)
        return held, slots, tails, begin - stamp, (clock() - begin if clock else 0)

    native = getattr(tx.store, "submit_indexed_rows", None)
    if (not callable(native) or getattr(tx.store, "async_indexed_rows", False) is not True
            or len(indexes) != 1 or not getattr(tx, "indexed_pairs", False)
            or rows.shape[1] != 2 or rows.dtype != np.int32 or len(layout.segments) != 1
            or any(not isinstance(t, RowIndex) or t._layout != layout or t._lock is not tx._lock
                   for t in indexes[0].values())):
        native = None
    windows = (len(rows) + chunk - 1) // chunk
    if native and windows < getattr(tx, "index_native_min", 1):
        native = None
        if clock:
            with tx._lock:
                tx._counts["read_row_small_pipeline"] += 1
                tx._counts["read_row_small_windows"] += windows
    if native:
        tables = [{slot: t.sdk for slot, t in indexes[0].items()}]
        source, target = _layout(layout), _layout(dst)

    def discard(future, direct):
        if direct:
            future.close()
        elif not future.cancel():
            lease = future.result()[0]
            if lease is not None:
                tx._release_read(lease)

    # The READ currently being consumed still owns its destination until the GPU fence.
    def fill(consuming=0):
        nonlocal cursor
        while cursor < len(rows) and len(ready) < reserve and len(ready) + len(pending) + consuming < depth:
            part = rows[cursor:cursor + chunk]
            cursor += len(part)
            stamp = clock() if clock else 0
            window = stages.window(pipeline, len(part), stamp) if pipeline else None
            posting = stages.start() if stages else None
            ticket = native(part, tables, source, target, bounds, capacity) if native else None
            if ticket is not None:
                ready.append((part, ticket, True, stamp, window))
            else:
                ready.append((part, tx.index_readers.submit(read, part, stamp, window), False, stamp, window))
            if window is not None:
                window.update(issue_end_ns=clock(), native=ticket is not None)
            if stages:
                stages.finish("issue", posting)
            if clock and consuming:
                with tx._lock:
                    tx._counts["read_row_early_refills"] += 1

    try:
        fill()
        while ready:
            # Destinations are disjoint. Consume a ready job without spinning or changing CUDA streams.
            head = next((i for i, (_, f, _, _, _) in enumerate(ready)
                         if getattr(f, "done", lambda: False)()), 0) if eager else 0
            part, future, direct, stamp, window = ready[head]
            start = clock() if clock else 0
            if window is not None:
                window["result_start_ns"] = start
            result = stages.call("future", future.result) if stages else future.result()
            if window is not None:
                window["result_end_ns"] = clock()
            if direct:
                lease, slots, tails = result, part, []
                begin, end = lease.async_times_ns if clock and lease is not None else (stamp, stamp)
                delay, active = begin - stamp, end - begin
                if window is not None and lease is not None:
                    window.update(reader_start_ns=begin, reader_end_ns=end)
                    if hasattr(lease, "async_cpu_ns"):
                        window["reader_cpu_ns"] = lease.async_cpu_ns
            else:
                lease, slots, tails, delay, active = result
            wait = clock() - start if clock else 0
            if clock:
                with tx._lock:
                    tx._counts.update(read_row_prefetch_calls=1, read_row_prefetch_queue_ns=delay,
                                      read_row_prefetch_native=int(direct), read_row_prefetch_ready_first=int(head != 0),
                                      read_row_prefetch_rows=len(part), read_row_prefetch_width=len(ready),
                                      read_row_prefetch_active_ns=active, read_row_prefetch_wait_ns=wait,
                                      read_row_prefetch_declines=int(lease is None))
            ready.pop(head)
            if lease is None:
                # Only this window declined before transport. Keep the other successful READs.
                while pending:
                    finish(pending.pop(0))
                if direct:
                    tx.store.drain_indexed_rows()
                if not submit(part):
                    return False
            else:
                if depth > reserve and getattr(tx, "index_lookahead", 0):
                    try:
                        fill(consuming=1)
                    except BaseException:
                        tx._release_read(lease)
                        raise
                prepared = (lease, slots, tails, bounds, wait)
                if window is not None:
                    window["submit_start_ns"] = clock()
                    prepared += (window,)
                if not submit(part, prepared):
                    raise RuntimeError("indexed read declined after acquisition")
                if window is not None:
                    window["submit_end_ns"] = clock()
            if len(ready) + len(pending) >= depth:
                # No credit is needed to consume a READ that owns its window already.
                if defer and ready and cursor == len(rows):
                    defer_last += 1
                    continue
                if (defer == 2 and len(pending) == 1 and ready
                        and any(getattr(f, "done", lambda: False)()
                                for _, f, _, _, _ in (ready if eager else ready[:1]))):
                    defer_ready += 1
                    continue
                group = getattr(pending[0], "_stream_group", None)
                if group is not None and group.accepting() and ready:
                    continue
                lone_close += len(pending) == 1
                finish(pending.pop(0))
                while group is not None and pending and getattr(pending[0], "_stream_group", None) is group:
                    finish(pending.pop(0))
            fill()
        return True
    finally:
        if clock:
            with tx._lock:
                tx._counts.update(read_row_prefetch_lone_close=lone_close,
                                  read_row_prefetch_defer_last=defer_last, read_row_prefetch_defer_ready=defer_ready)
        with ExitStack() as drain:
            for _, future, direct, _, _ in ready:
                drain.callback(discard, future, direct)


def _plan_slots(tx, rows, attempted):
    if (attempted and rows.shape[1] == 2 and getattr(tx, "indexed_pairs", False) is True
            and rows.dtype in (np.int32, np.int64) and rows.flags.c_contiguous and rows.flags.aligned
            and rows.strides == (2 * rows.itemsize, rows.itemsize)):
        return rows
    return _slots(rows)


def _chunks(tx, rows, targets, lookup, stream, layout, indexes, chunk, depth):
    capacity = min(t.numel() * t.element_size() if ops._tensor(t) else len(ops._bytes(t, True))
                   for t, _ in targets)
    dst = targets[0][1]
    if rows.ndim != 2 or rows.shape[1] not in (2, 3) or rows.dtype.kind != "i":
        raise ValueError("invalid indexed batch")
    slots = rows[:, -1]
    bound = ((capacity + dst.page_bytes - 1) // dst.page_bytes) * dst.page_rows
    stages = getattr(tx, "read_stages", None)
    checking = stages.start() if stages else None
    if not cpu_plan.disjoint(rows, bound):
        if slots.min() < 0 or slots.max() >= bound or (slots.max() < 4 * len(rows) and np.bincount(slots).max() != 1
                                    or slots.max() >= 4 * len(rows) and len(np.unique(slots)) != len(slots)):
            raise ValueError("indexed windows require disjoint destinations")
    if stages:
        stages.finish("slot_check", checking)
    start = perf_counter_ns() if tx.profile else 0
    rows, chunk = _stripe(rows, chunk, getattr(tx, "index_stripe", 0))
    if tx.profile:
        with tx._lock:
            tx._counts["read_row_stripe_ns"] += perf_counter_ns() - start
    windows = (len(rows) + chunk - 1) // chunk
    workers = getattr(tx, "index_workers", 0)
    if (workers and windows >= getattr(tx, "index_native_min", 1)
            and getattr(tx, "index_lookahead", 0) and tx.native_index):
        # Bound outstanding READs plus GPU-held windows by the actual byte quota.
        row_bytes = len(targets) * sum(s.length for s in layout.segments)
        limit = tx.store.window_bytes // (chunk * row_bytes)
        depth = max(depth, min(windows, workers + tx.index_lookahead, limit))
    fences = None
    width = min(depth, getattr(tx, "index_gpu_group", 1))
    if width > 1 and len(targets) == 1:
        from .window_fences import WindowFences
        fences = WindowFences(width)
    pending = []
    issued = 0

    def finish(job):
        start = perf_counter_ns() if tx.profile else 0
        if stages:
            window = getattr(job, "_read_window", None)
            if window is not None:
                window["close_start_ns"] = start
            stages.call("window_close", job.close)
            if window is not None:
                window["close_end_ns"] = perf_counter_ns()
        else:
            job.close()
        if tx.profile:
            elapsed = perf_counter_ns() - start
            with tx._lock:
                tx._counts["read_row_window_wait_release_ns"] += elapsed

    def submit(part, prepared=None):
        nonlocal issued
        if len(pending) == depth:
            finish(pending.pop(0))
        job = ExitStack()
        pending.append(job)
        if fences is not None:
            job._window_fences = fences
        if prepared is not None:
            from functools import partial
            window = None
            if len(prepared) == 6:
                prepared, window = prepared[:5], prepared[5]
                job._read_window = window
            job.push(partial(_release, tx, prepared[0], window=window))
        if _gather(tx, part, targets, lookup, stream, layout, indexes, pending=job, prepared=prepared):
            issued += 1
            return True
        pending.pop().close()
        if len(part) > 256:
            cut = len(part) // 2
            return submit(part[:cut]) and submit(part[cut:])
        if issued:
            raise RuntimeError("indexed batch declined after submission")
        return False

    try:
        if (getattr(tx, "index_readers", None) is not None and depth > 1
                and len(rows) > chunk * (tx.index_min_windows - 1) and tx.native_index
                and len(rows) * len(targets) * sum(s.length for s in layout.segments) >= getattr(tx, "index_min_bytes", 0)
                and len(indexes) == len(targets) and all(t == dst for _, t in targets)):
            if tx.profile:
                with tx._lock:
                    tx._counts["read_row_pipeline_batches"] += 1
            return _pipeline(tx, rows, chunk, depth, targets, layout, indexes, submit, finish, pending)
        return all(submit(rows[i:i + chunk]) for i in range(0, len(rows), chunk))
    finally:
        with ExitStack() as drain:
            if fences is not None:
                drain.callback(fences.finish, tx)
            reap = getattr(tx.store, "drain_indexed_rows", None)
            if callable(reap):
                def drain_jobs():
                    start = perf_counter_ns() if tx.profile else 0
                    if stages:
                        stages.call("reap", reap)
                    else:
                        reap()
                    if tx.profile:
                        with tx._lock:
                            tx._counts["read_row_window_drain_ns"] += perf_counter_ns() - start
                drain.callback(drain_jobs)
            for job in reversed(pending):
                drain.callback(finish, job)


def gather(tx, rows, targets, lookup, stream, layout, indexes=None):
    chunk = getattr(tx, "index_chunk", 0)
    if chunk and targets and indexes and len(rows) > 0:
        depth = tx.index_stages
        width = len(targets) * sum(s.length for s in layout.segments)
        if getattr(tx, "index_dynamic", False):
            # Do not split a small batch just to populate every reader.
            usable = min(chunk, 10000 // (len(layout.segments) * len(targets)), tx.store.window_bytes // width)
            if usable and len(rows) <= usable:
                if tx.profile:
                    with tx._lock:
                        tx._counts["read_row_single_windows"] += 1
                if tx.native_index and getattr(tx, "ds_map_bytes", 0) and len(indexes) == len(targets):
                    return _chunks(tx, np.asarray(rows), targets, lookup, stream, layout, indexes, usable, 1)
                return _gather(tx, rows, targets, lookup, stream, layout, indexes)
            if usable:
                depth = min(depth, (len(rows) + usable - 1) // usable)
        window = tx.store.window_bytes // (depth * width)
        limit = min(window, chunk, 10000 // (len(layout.segments) * len(targets)))
        if limit > 0 and len(rows) > min(limit, 256):
            return _chunks(tx, np.asarray(rows), targets, lookup, stream, layout, indexes, limit, depth)
    return _gather(tx, rows, targets, lookup, stream, layout, indexes)


def _tails_only(tx, rows, targets, layout, dst, indexes, stream):
    # The SDK intentionally declines a batch with no remote parent.
    if not getattr(tx, "merge_tails", False) or not indexes:
        return False
    slots = _slots(rows)
    groups = {}
    for slot, logical, target in slots.tolist():
        page, row = divmod(logical, layout.page_rows)
        groups.setdefault((slot, page), []).append((row, target))
    pending = []
    for layer, (tensor, _) in zip(indexes, targets, strict=True):
        for (slot, page), pairs in groups.items():
            table = layer.get(slot)
            tail = table.tails.get(page) if isinstance(table, RowIndex) and table._lock is tx._lock else None
            if tail is None:
                return False
            pending.append((tail,tensor,layout,dst,pairs))
    for item in pending:
        item[0].gather_batch([item], stream=stream)
    return True


def _return_lease(tx, lease):
    stages = getattr(tx, "read_stages", None)
    if stages:
        stages.call("lease", tx._release_read, lease)
    else:
        tx._release_read(lease)


def _release(tx, lease, kind, error, trace, *, window=None):
    if isinstance(error, ops.DrainError):
        ops._quarantined.append(lease)
    else:
        if window is not None:
            window["lease_start_ns"] = perf_counter_ns()
        _return_lease(tx, lease)
        if window is not None:
            window["lease_end_ns"] = perf_counter_ns()


def _gather(tx, rows, targets, lookup, stream, layout, indexes, pending=None, prepared=None):
    stages = getattr(tx, "read_stages", None)
    clock = perf_counter_ns if tx.profile else None
    start = clock() if clock else 0
    if not targets or len(rows) > 10000 or any(t != targets[0][1] for _, t in targets):
        return _decline(tx, "shape")
    dst = targets[0][1]
    if prepared is not None:
        lease, slots, tail_reads, bounds, waited = prepared
        start -= waited
        selected = resolved = start
    else:
        bounds = [t.numel() * t.element_size() if ops._tensor(t) and t.is_contiguous() else len(ops._bytes(t, True))
                  for t, _ in targets]
        capacity = ((min(bounds) + dst.page_bytes - 1) // dst.page_bytes) * dst.page_rows
        rows = np.asarray(rows)
        if rows.ndim != 2 or rows.shape[1] not in (2, 3) or rows.dtype.kind != "i":
            raise ValueError("expected signed row addresses")
        attempted = tx.native_index and indexes is not None and len(indexes) == len(targets)
        slots = _plan_slots(tx, rows, attempted)
        pairs = slots.shape[1] == 2
        lease = None
        tail_reads = []
        if attempted:
            selected = resolved = clock() if clock else 0
            if stages:
                lease = stages.call("sync_read", _indexed, tx, slots, targets, layout, dst, indexes,
                                    bounds, capacity, tail_reads)
            else:
                lease = _indexed(tx, slots, targets, layout, dst, indexes, bounds, capacity, tail_reads)
    indexed = lease is not None
    if not indexed and pending is not None:
        if attempted and all(isinstance(t, RowIndex) and t._layout == layout and t.tails
                             for layer in indexes for t in layer.values()):
            if _tails_only(tx, slots, targets, layout, dst, indexes, stream):
                return True
        return _decline(tx, "window")
    if indexed:
        count = lease.indexed_count
        page_count = lease.indexed_pages
        unique = count + sum(len(t[-1]) for t in tail_reads) // len(targets)
    else:
        if attempted:
            _decline(tx, "index")
        if pairs:
            slots = _slots(rows)
        selection = tx.store.select_native_rows(slots, layout.page_rows, capacity)
        keys = selection.pages
        selected = clock() if clock else 0
        pages, local = [], []
        unique = selection.count
        for layer in range(len(targets)):
            tails = {}
            for index, key in enumerate(keys):
                item = lookup(layer, *key)
                if item is None:
                    return _decline(tx, "page")
                owner, ref = item
                if getattr(owner, "_lock", None) is not tx._lock or not owner.scoped_reads:
                    return _decline(tx, "scope")
                if isinstance(ref, PrivateTail):
                    tails[index] = ref
                else:
                    pages.append((owner.store, ref))
            if local and tails.keys() != local[0].keys():
                return _decline(tx, "mixed_layers")
            local.append(tails)
        tail_reads = []
        if local[0]:
            if not pages or not tx.merge_tails or not hasattr(selection, "split"):
                return _decline(tx, "tail")
            selection, pairs = selection.split(list(local[0]))
            for (tensor, _), tails in zip(targets, local):
                for tail, selected_rows in zip(tails.values(), pairs, strict=True):
                    if any(not (tail.mask >> row) & 1 for row, _ in selected_rows):
                        raise ValueError("invalid or unwritten private tail row")
                    tail.transfer.store.check_local_access()
                    tail_reads.append((tail, tensor, layout, dst, selected_rows))
        resolved = clock() if clock else 0
        lease = tx.store.acquire_native_rows(selection, pages, _layout(layout), _layout(dst), bounds)
        if lease is None:
            return _decline(tx, "sdk")
        count = selection.count
        page_count = len(pages)
    if pending is not None and prepared is None:
        from functools import partial
        pending.push(partial(_release, tx, lease))
    received = clock() if clock else 0
    try:
        spans = np.frombuffer(lease.spans, dtype=np.int64).reshape(len(targets), count * len(layout.segments), 3)
        mapping = SimpleNamespace(packed_size=len(lease.view))
        mapped = 0
        copied = lease.copied
        for layer, (tensor, _) in enumerate(targets):
            src = CompactSource._native(layout, mapping, dst, slots, bounds[layer], spans[layer])
            if tx.ds_map_bytes and ops._tensor(tensor) and tensor.is_cuda:
                from .mapped_read import gather_registered

                options = {} if pending is None else {"pending": pending}
                if gather_registered(tx, [lease], [(None, tensor, src, dst, slots)], stream, **options) is not None:
                    mapped += 1
                    continue
            elif tx.ds_map_required:
                raise RuntimeError("DS mapped gather requires a CUDA destination")
            ticket = ops.gather_rows(lease.view, tensor, src, dst, slots, stream=stream, mapped=tx.mapped)
            if pending is None:
                if stages:
                    stages.wait(ticket)
                else:
                    ticket.wait()
            elif stages:
                pending.callback(stages.wait, ticket, window=getattr(pending, "_read_window", None))
            else:
                pending.callback(ticket.wait)
        drained = clock() if clock else 0
    except ops.DrainError as error:
        if pending is None:
            ops._quarantined.append(lease)
            lease = None
        else:
            pending.__exit__(type(error), error, error.__traceback__)
        raise
    finally:
        if lease is not None and pending is None:
            _return_lease(tx, lease)
    if clock:
        times = dict(read_row_batches=1, read_index_batches=int(indexed), read_row_misses=len(slots), read_row_unique=unique,
                     read_row_tails=len(tail_reads),
                     read_row_layers=len(targets), read_row_mapped_layers=mapped, read_row_select_ns=selected - start,
                     read_row_lookup_ns=resolved - selected, acquire_ns=waited if prepared is not None else received - resolved,
                     read_row_gather_ns=drained - received, read_row_release_ns=clock() - drained)
        tx._record("read", start, layout.page_bytes * page_count, copied, "native_rows", times, pages=page_count)
    for item in tail_reads:
        item[0].gather_batch([item], stream=stream)
    return True
