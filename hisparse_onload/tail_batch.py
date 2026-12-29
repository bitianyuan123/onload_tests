"""Coalesce one new row per exclusive, unsealed page in a worker step."""

from time import perf_counter_ns

from .layout import RowLayout
from .ops import write_blocks
from .private_tail import PrivateTail


def write_tail_batch(tx, source, layout, target, updates, stream=None):
    """Caller owns every page exclusively and publishes the new masks together."""
    if len(updates) < 2 or tx.rh2d_mode != "staged" or tx.tail_pool is None:
        return None
    width = target.segments[0].length
    if target != RowLayout.linear(target.page_rows, width) or len(updates) * width > tx.store.window_bytes:
        return None
    start = perf_counter_ns() if tx.profile else 0
    full = (1 << target.page_rows) - 1
    seen, plans, result = set(), [], []
    for tail, owner, valid, dst, src in updates:
        if (
            not isinstance(tail, PrivateTail)
            or tail.transfer is not owner
            or tail.complete
            or owner.tail_pool is not tx.tail_pool
            or owner.rh2d_mode != "staged"
            or getattr(owner.store, "durable", True)
            or tail.mask != valid
            or len(tail.data) != target.page_bytes
            or not 0 <= dst < target.page_rows
            or valid & (1 << dst)
            or valid | (1 << dst) >= full
        ):
            return None
        if id(tail.data) in seen:
            raise ValueError("duplicate private destination")
        seen.add(id(tail.data))
        owner.store.check_local_access()
        plans.append((src, len(plans)))
        result.append(PrivateTail(owner, tail.data, valid | (1 << dst)))
    dense = bytearray(width * len(plans))
    done = write_blocks(source, dense, layout, RowLayout.linear(len(plans), width), plans, stream=stream)
    done.wait()
    received = perf_counter_ns() if tx.profile else 0
    rows = memoryview(dense)
    for i, (tail, _, _, dst, _) in enumerate(updates):
        tail.data[dst * width : (dst + 1) * width] = rows[i * width : (i + 1) * width]
    if tx.profile:
        tx._record(
            "write",
            start,
            0,
            len(dense),
            "tail",
            {
                "write_tail_batches": 1,
                "write_tail_batch_rows": len(plans),
                "write_tail_batch_receive_ns": received - start,
                "write_tail_batch_scatter_ns": perf_counter_ns() - received,
            },
            pages=len(plans),
        )
    return result
