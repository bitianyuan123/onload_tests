"""Coalesce one new row per exclusive private page in a worker step."""

from time import perf_counter_ns

import numpy as np

from . import ops
from .layout import RowLayout, compile_spans
from .ops import DrainError, _quarantined, write_blocks
from .private_tail import PrivateTail


def write_tail_batch(tx, source, layout, target, updates, stream=None, *, boundaries=False):
    """Caller owns every page exclusively and publishes all new masks after a successful wait."""
    pool = tx.tail_pool
    n = len(updates)
    if n < 2 or tx.rh2d_mode != "staged" or pool is None:
        return None
    width = target.segments[0].length
    if target != RowLayout.linear(target.page_rows, width) or n * width > tx.store.window_bytes:
        return None
    start = perf_counter_ns() if tx.profile else 0
    stages = getattr(tx, "write_stages", None)
    planning = stages.start() if stages else None
    full = (1 << target.page_rows) - 1
    seen = set()
    fresh = complete = 0
    for tail, owner, valid, dst, _ in updates:
        if (
            owner.tail_pool is not pool
            or owner.rh2d_mode != "staged"
            or getattr(owner.store, "durable", True)
            or not 0 <= dst < target.page_rows
            or valid & (1 << dst)
            or not 0 <= valid < full
        ):
            return None
        if tail is None:
            if not boundaries or valid or full == 1:
                return None
            fresh += 1
        else:
            if (not isinstance(tail, PrivateTail) or tail.transfer is not owner or tail.complete
                    or tail.mask != valid or len(tail.data) != target.page_bytes):
                return None
            if id(tail.data) in seen:
                raise ValueError("duplicate private destination")
            seen.add(id(tail.data))
        if valid | (1 << dst) == full:
            if not boundaries:
                return None
            complete += 1
        owner.store.check_local_access()

    size = target.page_bytes
    slab = None
    if fresh == n and n <= pool.slab_pages:
        slab = pool.reserve(n * size, pinned=pool.pinned and ops._tensor(source) and source.is_cuda)
        if slab is None:
            return None
    elif not fresh and updates[0][0].slab_page is not None:
        candidate = updates[0][0].data.obj
        if all(t.slab_page is not None and t.data.obj is candidate for t, *_ in updates):
            slab = candidate

    plans, result = [], []
    for i, (tail, owner, valid, dst, src) in enumerate(updates):
        if tail is not None:
            data, page = tail.data, tail.slab_page
        elif slab is not None:
            data, page = memoryview(slab)[i * size : (i + 1) * size], i
        else:
            data, page = pool.reserve(size), None
            if data is None:
                return None
        ref = PrivateTail(owner, data, valid | (1 << dst), slab_page=page)
        ref.complete = ref.mask == full
        result.append(ref)
        plans.append((src, page * target.page_rows + dst if slab is not None else i))

    out = slab if slab is not None else bytearray(width * n)
    out_layout = target if slab is not None else RowLayout.linear(n, width)
    issued = perf_counter_ns() if tx.profile else 0
    if stages:
        stages.finish("tail_plan", planning)
        submitting = stages.start()
    try:
        done = None
        if isinstance(slab, np.ndarray) and ops._tensor(source) and source.is_cuda and source.is_contiguous():
            from .packed_reads import _MappedPlan, _submit
            import torch

            kernel = getattr(ops._native(), "hisparse_write_pinned", None)
            if kernel is not None:
                stream = stream if stream is not None else torch.cuda.current_stream(source.device)
                if stream.device != source.device:
                    raise ValueError("tail stream belongs to another device")
                spans = compile_spans(layout, out_layout, plans, source.numel() * source.element_size(), slab.nbytes)
                plan = _MappedPlan(spans, n * width, kernel, source=slab.ctypes.data, owners=slab)
                done = _submit(plan, source, stream, None, None, pool.reuse, stages=stages, stage="tail")
        pinned = done is not None
        if done is None:
            done = write_blocks(source, out, layout, out_layout, plans, stream=stream)
        submitted = perf_counter_ns() if tx.profile else 0
        if stages:
            try:
                stages.finish("tail_submit", submitting)
            finally:
                stages.wait(done, name="tail_wait")
        else:
            done.wait()
    except DrainError:
        _quarantined.append((source, out, result))
        raise
    received = perf_counter_ns() if tx.profile else 0
    if slab is None:
        scattering = stages.start() if stages else None
        rows = memoryview(out)
        for i, (_, _, _, dst, _) in enumerate(updates):
            result[i].data[dst * width : (dst + 1) * width] = rows[i * width : (i + 1) * width]
        if stages:
            stages.finish("tail_scatter", scattering)
    if tx.profile:
        tx._record(
            "write",
            start,
            0,
            n * width,
            "tail",
            {
                "write_tail_batches": 1,
                "write_tail_batch_rows": n,
                "write_tail_new_pages": fresh,
                "write_tail_full_pages": complete,
                "write_tail_slab_batches": int(slab is not None),
                "write_tail_pinned_rows": n if pinned else 0,
                "write_tail_slab_rows": n if slab is not None else 0,
                "write_tail_batch_plan_ns": issued - start,
                "write_tail_batch_receive_ns": received - issued,
                "write_tail_batch_submit_ns": submitted - issued,
                "write_tail_batch_wait_ns": received - submitted,
                "write_tail_batch_scatter_ns": perf_counter_ns() - received if slab is None else 0,
            },
            pages=n,
        )
    return result
