from bisect import bisect_left
from collections import deque
from dataclasses import dataclass
from itertools import accumulate
from operator import index, itemgetter

import numpy as np

_INT64_MAX = (1 << 63) - 1


@dataclass(frozen=True, slots=True)
class WriteRequest:
    rail: int
    dst_offset: int
    src_sges: tuple[tuple[int, int], ...]
    nbytes: int


def _bounded_integer(value, name, minimum):
    if isinstance(value, (bool, np.bool_)):
        raise ValueError(f"{name} must be an integer")
    try:
        value = index(value)
    except TypeError as exc:
        raise ValueError(f"{name} must be an integer") from exc
    if not minimum <= value <= _INT64_MAX:
        raise ValueError(f"{name} is out of range")
    return value


def _destination_order(spans, source_bytes, destination_bytes):
    spans = np.asarray(spans)
    if spans.ndim != 2 or spans.shape[1] != 3 or spans.dtype.kind not in "iu":
        raise ValueError("expected an integer array of source offset, destination offset, length")
    rows = spans.tolist()
    rows.sort(key=itemgetter(1))
    runs = []
    total = src_end = dst_end = 0
    for row in rows:
        src, dst, length = row
        if src < 0 or dst < 0 or length <= 0 or src + length > source_bytes or dst + length > destination_bytes:
            raise ValueError("span outside source or destination bounds")
        if dst < dst_end:
            raise ValueError("overlapping destination spans")
        if runs and dst == dst_end and src == src_end:
            runs[-1][2] += length
        else:
            runs.append(row)
        total += length
        src_end = src + length
        dst_end = dst + length
    return runs, total


def _contiguous_groups(weights, count):
    """Assign whole items in order, cutting at the nearest cumulative byte target."""
    prefix = tuple(accumulate(weights, initial=0))
    n = len(prefix) - 1
    if not 1 <= count <= n:
        raise ValueError("each rail needs at least one item")
    start = 0
    for lane in range(1, count):
        goal = prefix[-1] * lane
        last = n - (count - lane)
        end = bisect_left(prefix, (goal + count - 1) // count, start + 1, last)
        if end > start + 1 and (prefix[end - 1] + prefix[end]) * count >= 2 * goal:
            end -= 1
        yield start, end, prefix[end] - prefix[start]
        start = end
    yield start, n, prefix[-1] - prefix[start]


def _stripes(spans, total, rails):
    base, extra = divmod(total, len(rails))
    rail_index = 0
    room = base + (rail_index < extra)
    parts = []
    for src, dst, length in spans:
        while length:
            take = min(room, length)
            parts.append((src, dst, take))
            length -= take
            src += take
            dst += take
            room -= take
            if room == 0:
                yield rails[rail_index], parts
                parts = []
                rail_index += 1
                room = base + (rail_index < extra)


def _work_requests(rail, spans, max_wr_bytes, max_src_sge):
    sges = []
    write_dst = size = 0
    for src, dst, length in spans:
        while length:
            if sges and (
                dst != write_dst + size or size == max_wr_bytes or len(sges) == max_src_sge
            ):
                yield WriteRequest(rail, write_dst, tuple(sges), size)
                sges = []
                size = 0
            if not sges:
                write_dst = dst
            take = min(length, max_wr_bytes - size)
            sges.append((src, take))
            src += take
            dst += take
            size += take
            length -= take
    if sges:
        yield WriteRequest(rail, write_dst, tuple(sges), size)


def plan_writes(spans, *, source_bytes, destination_bytes, rails, max_wr_bytes, max_src_sge):
    """Stripe disjoint destination bytes over the selected rails, interleaving their WRs."""
    source_bytes = _bounded_integer(source_bytes, "source_bytes", 0)
    destination_bytes = _bounded_integer(destination_bytes, "destination_bytes", 0)
    max_wr_bytes = _bounded_integer(max_wr_bytes, "max_wr_bytes", 1)
    max_src_sge = _bounded_integer(max_src_sge, "max_src_sge", 1)
    rails = tuple(_bounded_integer(rail, "rail", 0) for rail in rails)
    if not rails or len(set(rails)) != len(rails):
        raise ValueError("rails must be non-empty and distinct")

    spans, total = _destination_order(spans, source_bytes, destination_bytes)
    if total == 0:
        return ()
    if len(rails) == 1:
        return tuple(_work_requests(rails[0], spans, max_wr_bytes, max_src_sge))
    streams = deque(
        _work_requests(rail, parts, max_wr_bytes, max_src_sge)
        for rail, parts in _stripes(spans, total, rails[:total])
    )
    writes = []
    while streams:
        stream = streams.popleft()
        wr = next(stream, None)
        if wr is not None:
            writes.append(wr)
            streams.append(stream)
    return tuple(writes)
