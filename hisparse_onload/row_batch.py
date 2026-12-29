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


class RowIndex:
    def __init__(self, tx, layout):
        self._lock = tx._lock
        self._layout = layout
        self.sdk = tx.store.new_row_index(layout.page_rows)
        self.tails = {}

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


def gather(tx, rows, targets, lookup, stream, layout, indexes=None):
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
    attempted = tx.native_index and indexes is not None and len(indexes) == len(targets)
    pairs = (attempted and rows.shape[1] == 2 and getattr(tx, "indexed_pairs", False) is True
             and rows.dtype in (np.int32, np.int64) and rows.flags.c_contiguous and rows.flags.aligned
             and rows.strides == (2 * rows.itemsize, rows.itemsize))
    slots = rows if pairs else _slots(rows)
    lease = None
    tail_reads = []
    if attempted:
        selected = resolved = clock() if clock else 0
        lease = _indexed(tx, slots, targets, layout, dst, indexes, bounds, capacity, tail_reads)
    indexed = lease is not None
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
        times = dict(read_row_batches=1, read_index_batches=int(indexed), read_row_misses=len(slots), read_row_unique=unique,
                     read_row_tails=len(tail_reads),
                     read_row_layers=len(targets), read_row_mapped_layers=mapped, read_row_select_ns=selected - start,
                     read_row_lookup_ns=resolved - selected, acquire_ns=received - resolved,
                     read_row_gather_ns=drained - received, read_row_release_ns=clock() - drained)
        tx._record("read", start, layout.page_bytes * page_count, copied, "native_rows", times, pages=page_count)
    for item in tail_reads:
        item[0].gather_batch([item], stream=stream)
    return True
