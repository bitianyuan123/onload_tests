"""Graph-capturable gather for DeviceRowPlan. Imported only on the GPU route."""

import triton
import triton.language as tl

from . import device_plan

_BAD_COUNT = tl.constexpr(device_plan.BAD_COUNT)
_BAD_SOURCE = tl.constexpr(device_plan.BAD_SOURCE)
_UNBOUND = tl.constexpr(device_plan.UNBOUND)
_BAD_DESTINATION = tl.constexpr(device_plan.BAD_DESTINATION)
_CONFLICT = tl.constexpr(device_plan.CONFLICT)


@triton.jit
def _clear(owners, targets, counts, n, dst_size, K: tl.constexpr, TILE: tl.constexpr):
    pos = tl.program_id(0) * TILE + tl.arange(0, TILE)
    count = tl.load(counts + pos // K, pos < n, 0)
    active = (pos % K < count) & (count <= K)
    dst = tl.load(targets + pos, active, -1).to(tl.int64)
    tl.atomic_xchg(owners + dst, -1, (dst >= 0) & (dst < dst_size), sem="relaxed")


@triton.jit
def _validate(
    owners,
    status,
    sources,
    targets,
    counts,
    mapping,
    n,
    base,
    end,
    src_size,
    dst_size,
    K: tl.constexpr,
    HAS_MAP: tl.constexpr,
    UNIT: tl.constexpr,
    TILE: tl.constexpr,
):
    pos = tl.program_id(0) * TILE + tl.arange(0, TILE)
    count = tl.load(counts + pos // K, pos < n, 0)
    bad_count = (count < 0) | (count > K)
    active = (pos % K < count) & ~bad_count
    src = tl.load(sources + pos, active, -1).to(tl.int64)
    dst = tl.load(targets + pos, active, -1).to(tl.int64)
    valid_src = (src >= base) & (src < end)
    valid_dst = (dst >= 0) & (dst < dst_size)
    error = tl.where(bad_count, _BAD_COUNT, 0)
    error |= tl.where(active & ~valid_src, _BAD_SOURCE, 0)
    error |= tl.where(active & ~valid_dst, _BAD_DESTINATION, 0)
    selected = active & valid_src & valid_dst
    if HAS_MAP:
        block = tl.where(valid_src, src - base, 0) // UNIT
        physical = tl.load(mapping + block, valid_src, -1).to(tl.int64)
        bound = (physical >= 0) & (physical < src_size // UNIT)
        error |= tl.where(valid_src & ~bound, _UNBOUND, 0)
        selected &= bound
    old = tl.atomic_xchg(owners + dst, pos, selected, sem="relaxed")
    duplicate = selected & (old >= 0)
    previous = tl.load(sources + old, duplicate, -1).to(tl.int64)
    error |= tl.where(duplicate & (previous != src), _CONFLICT, 0)
    tl.atomic_or(status + pos * 0, error, error != 0, sem="relaxed")


@triton.jit
def _copy(
    source,
    destination,
    owners,
    status,
    sources,
    targets,
    counts,
    mapping,
    base,
    src_stride,
    src_step,
    dst_stride,
    dst_step,
    K: tl.constexpr,
    HAS_MAP: tl.constexpr,
    UNIT: tl.constexpr,
    SRC_BLOCK: tl.constexpr,
    DST_BLOCK: tl.constexpr,
    WIDTH: tl.constexpr,
    TILE: tl.constexpr,
    GROUP: tl.constexpr,
):
    if tl.load(status) != 0:
        return
    parts: tl.constexpr = tl.cdiv(K, GROUP)
    block = tl.program_id(0)
    batch = block // parts
    start = (block % parts) * GROUP
    stop = tl.minimum(tl.load(counts + batch), start + GROUP)
    for col in range(start, stop):
        pos = batch * K + col
        dst = tl.load(targets + pos).to(tl.int64)
        if tl.load(owners + dst) == pos:
            src = tl.load(sources + pos).to(tl.int64) - base
            if HAS_MAP:
                mapped = tl.load(mapping + src // UNIT).to(tl.int64)
                src = mapped * UNIT + src % UNIT
            read = (src // SRC_BLOCK) * src_stride + (src % SRC_BLOCK) * src_step
            write = (dst // DST_BLOCK) * dst_stride + (dst % DST_BLOCK) * dst_step
            offsets = tl.arange(0, TILE)
            payload = tl.load(source + read + offsets, offsets < WIDTH, 0)
            tl.store(destination + write + offsets, payload, offsets < WIDTH)


@triton.jit
def _mask(status, indices, n, TILE: tl.constexpr):
    if tl.load(status) != 0:
        pos = tl.program_id(0).to(tl.int64) * TILE + tl.arange(0, TILE)
        tl.store(indices + pos, -1, pos < n)


def gather(plan):
    src, dst = plan._src, plan._dst
    batch, k = plan._sources.shape
    n = batch * k
    mapped = plan._map is not None
    mapping = plan._map if mapped else plan._sources
    grid = (triton.cdiv(n, 128),)
    _clear[grid](plan._owners, plan._targets, plan._counts, n, dst.count, k, 128)
    args = (plan._owners, plan.status, plan._sources, plan._targets, plan._counts, mapping)
    _validate[grid](*args, n, plan._base, plan._end, src.count, dst.count, k, mapped, plan._unit, 128)
    group = min(8, triton.next_power_of_2(max(1, n // 4096)))
    _copy[(batch * triton.cdiv(k, group),)](
        src.raw,
        dst.raw,
        *args,
        plan._base,
        src.block_stride,
        src.row_stride,
        dst.block_stride,
        dst.row_stride,
        k,
        mapped,
        plan._unit,
        src.per_block,
        dst.per_block,
        src.width,
        triton.next_power_of_2(src.width),
        group,
    )


def mask(status, indices):
    n = indices.numel()
    _mask[(triton.cdiv(n, 256),)](status, indices, n, 256)
