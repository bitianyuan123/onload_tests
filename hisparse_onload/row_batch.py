"""A single native receive window for all selected rows and layers of a forward call."""

from time import perf_counter_ns
from types import SimpleNamespace

import numpy as np

from . import ops
from .layout import CompactSource
from .private_tail import PrivateTail


def _layout(layout):
    return (layout.page_rows, layout.page_bytes, tuple((s.offset, s.stride, s.length) for s in layout.segments))


def _decline(tx, reason):
    if tx.profile:
        with tx._lock:
            tx._counts["read_row_decline_" + reason] += 1
    return False


def gather(tx, rows, targets, lookup, stream, layout):
    clock = perf_counter_ns if tx.profile else None
    start = clock() if clock else 0
    if not targets or len(rows) > 10000 or any(t != targets[0][1] for _, t in targets):
        return _decline(tx, "shape")
    dst = targets[0][1]
    bounds = [t.numel() * t.element_size() if ops._tensor(t) and t.is_contiguous() else len(ops._bytes(t, True))
              for t, _ in targets]
    capacity = ((min(bounds) + dst.page_bytes - 1) // dst.page_bytes) * dst.page_rows
    rows = np.asarray(rows)
    if rows.ndim != 2 or rows.shape[1] not in (2, 3) or rows.dtype.kind != "i":
        raise ValueError("expected signed row addresses")
    if rows.shape[1] == 2:
        slots = np.empty((len(rows), 3), dtype=np.int64)
        slots[:, 0] = 0
        slots[:, 1:] = rows
    else:
        slots = np.ascontiguousarray(rows, dtype=np.int64)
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
    received = clock() if clock else 0
    try:
        spans = np.frombuffer(lease.spans, dtype=np.int64).reshape(len(targets), selection.count * len(layout.segments), 3)
        mapping = SimpleNamespace(packed_size=len(lease.view))
        mapped = 0
        copied = lease.copied
        for layer, (tensor, _) in enumerate(targets):
            src = CompactSource._native(layout, mapping, dst, slots, bounds[layer], spans[layer])
            if tx.ds_map_bytes and ops._tensor(tensor) and tensor.is_cuda:
                from .mapped_read import gather_registered

                if gather_registered(tx, [lease], [(None, tensor, src, dst, slots)], stream) is not None:
                    mapped += 1
                    continue
            elif tx.ds_map_required:
                raise RuntimeError("DS mapped gather requires a CUDA destination")
            ops.gather_rows(lease.view, tensor, src, dst, slots, stream=stream, mapped=tx.mapped).wait()
        drained = clock() if clock else 0
    except ops.DrainError:
        ops._quarantined.append(lease)
        lease = None
        raise
    finally:
        if lease is not None:
            tx._release_read(lease)
    if clock:
        times = dict(read_row_batches=1, read_row_misses=len(slots), read_row_unique=unique,
                     read_row_tails=len(tail_reads),
                     read_row_layers=len(targets), read_row_mapped_layers=mapped, read_row_select_ns=selected - start,
                     read_row_lookup_ns=resolved - selected, acquire_ns=received - resolved,
                     read_row_gather_ns=drained - received, read_row_release_ns=clock() - drained)
        tx._record("read", start, layout.page_bytes * len(pages), copied, "native_rows", times, pages=len(pages))
    for item in tail_reads:
        item[0].gather_batch([item], stream=stream)
    return True
