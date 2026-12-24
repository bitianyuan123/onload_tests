"""Gather exact leased rows from a read-only, long-lived CUDA address table."""

import triton
import triton.language as tl


@triton.jit
def _gather(pages, layout, plan, hot, BLOCK: tl.constexpr):
    entry = tl.program_id(0) * 3
    segment = tl.program_id(1) * 6
    base = tl.load(plan + entry)
    row = tl.load(plan + entry + 1)
    slot = tl.load(plan + entry + 2)
    shard = tl.load(layout + segment)
    start = tl.load(layout + segment + 1) + row * tl.load(layout + segment + 2)
    target = tl.load(layout + segment + 3) + slot * tl.load(layout + segment + 4)
    size = tl.load(layout + segment + 5)
    alias = tl.load(pages + base + shard).to(tl.pointer_type(tl.uint8))
    offsets = tl.program_id(2) * BLOCK + tl.arange(0, BLOCK)
    valid = offsets < size
    values = tl.load(alias + start + offsets, valid, 0)
    tl.store(hot + target + offsets, values, valid)


def gather(pages, layout, plan, hot, width):
    tile = min(1024, triton.next_power_of_2(width))
    grid = (plan.size(0), layout.size(0), triton.cdiv(width, tile))
    _gather[grid](pages, layout, plan, hot, tile, num_warps=1 if tile <= 256 else 4)
