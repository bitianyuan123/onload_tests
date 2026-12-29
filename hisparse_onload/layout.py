import os
from dataclasses import dataclass, field
from operator import index

import numpy as np

_MAX_OFFSET = (1 << 63) - 1
_SMALL_PLAN = os.environ.get("HISPARSE_SMALL_PLAN", "1") != "0"


@dataclass(frozen=True)
class Segment:
    offset: int
    stride: int
    length: int


@dataclass(frozen=True)
class RowLayout:
    page_rows: int
    page_bytes: int
    segments: tuple[Segment, ...]

    @classmethod
    def linear(cls, page_rows, row_bytes, page_bytes=None):
        return cls(
            page_rows,
            page_rows * row_bytes if page_bytes is None else page_bytes,
            (Segment(0, row_bytes, row_bytes),),
        )

    def __post_init__(self):
        rows, size = index(self.page_rows), index(self.page_bytes)
        object.__setattr__(self, "page_rows", int(rows))
        object.__setattr__(self, "page_bytes", int(size))
        segments = tuple(
            Segment(*(int(index(v)) for v in (s.offset, s.stride, s.length)))
            for s in self.segments
        )
        object.__setattr__(self, "segments", segments)
        if not (0 < rows <= _MAX_OFFSET and 0 < size <= _MAX_OFFSET and segments):
            raise ValueError("invalid page layout")
        for i, s in enumerate(segments):
            if (
                s.offset < 0
                or s.length <= 0
                or s.stride < s.length
                or s.offset + (rows - 1) * s.stride + s.length > size
            ):
                raise ValueError("segment exceeds page or overlaps adjacent rows")
            for other in segments[:i]:
                if _overlap(s, other, rows):
                    raise ValueError("logical segments overlap")

    def end(self, row, segment):
        page, offset = divmod(int(row), self.page_rows)
        return (
            page * self.page_bytes
            + offset * segment.stride
            + segment.offset
            + segment.length
        )


@dataclass(frozen=True)
class C4Storage:
    device: RowLayout
    storage: RowLayout
    identity: str

    @classmethod
    def create(cls, device, mode):
        if device.page_rows != 64 or device.segments != (
            Segment(0, 576, 576), Segment(64 * 576, 8, 8)
        ):
            raise ValueError("C4 requires 64 rows with separate 576-byte value and 8-byte scale planes")
        if mode == "native":
            storage = device
        elif mode in ("interleaved", "stride640", "stride1024"):
            stride = 584 if mode == "interleaved" else int(mode[6:])
            storage = RowLayout(64, 64 * stride, (Segment(0, stride, 576), Segment(576, stride, 8)))
        else:
            raise ValueError("C4 storage must be native, interleaved, stride640 or stride1024")
        return cls(device, storage, f"c4-{mode}-{storage.page_bytes}-v1")


def _overlap(a, b, rows):
    i = j = 0
    while i < rows and j < rows:
        x, y = a.offset + i * a.stride, b.offset + j * b.stride
        if x + a.length <= y:
            i += (y - x - a.length) // a.stride + 1
        elif y + b.length <= x:
            j += (x - y - b.length) // b.stride + 1
        else:
            return True
    return False


def row_pairs(pairs):
    arr = np.asarray(pairs)
    if arr.shape in ((0,), (0, 2)):
        return np.empty((0, 2), dtype=np.int64)
    if arr.ndim != 2 or arr.shape[1] != 2 or arr.dtype.kind not in "iu":
        raise ValueError("expected integer (source row, destination row) pairs")
    if arr.min() < 0 or int(arr.max()) > _MAX_OFFSET:
        raise ValueError("row index out of range")
    arr = np.ascontiguousarray(arr, dtype=np.int64)
    if len(arr) > 1 and not np.all(arr[1:, 1] > arr[:-1, 1]):
        _, first, inverse = np.unique(arr[:, 1], return_index=True, return_inverse=True)
        if len(first) != len(arr):
            if not np.array_equal(arr[first[inverse], 0], arr[:, 0]):
                raise ValueError("distinct sources write the same destination")
            arr = arr[np.sort(first)]
    return arr


def _small_pairs(pairs):
    if type(pairs) is np.ndarray:
        if pairs.ndim == 2 and 0 < len(pairs) <= 4 and pairs.shape[1] == 2 and pairs.dtype.kind in "iu":
            return pairs.tolist()
    elif type(pairs) in (list, tuple) and 0 < len(pairs) <= 4:
        for pair in pairs:
            if (type(pair) not in (list, tuple) or len(pair) != 2
                    or type(pair[0]) is not int or type(pair[1]) is not int):
                return None
        return pairs
    return None


def _compile_small_spans(src, dst, pairs, src_size, dst_size):
    destinations = {}
    for source, target in pairs:
        if not (0 <= source <= _MAX_OFFSET and 0 <= target <= _MAX_OFFSET):
            raise ValueError("row index out of range")
        if destinations.setdefault(target, source) != source:
            raise ValueError("distinct sources write the same destination")
    if len(src.segments) != len(dst.segments):
        raise ValueError("logical segment lengths do not match")
    src_limit, dst_limit = min(src_size, _MAX_OFFSET), min(dst_size, _MAX_OFFSET)
    spans = []
    for target, source in destinations.items():
        sp, si = divmod(source, src.page_rows)
        dp, di = divmod(target, dst.page_rows)
        src_base, dst_base = sp * src.page_bytes, dp * dst.page_bytes
        for a, b in zip(src.segments, dst.segments):
            if a.length != b.length:
                raise ValueError("logical segment lengths do not match")
            src_offset = src_base + si * a.stride + a.offset
            dst_offset = dst_base + di * b.stride + b.offset
            if src_offset + a.length > src_limit or dst_offset + b.length > dst_limit:
                raise ValueError("row exceeds bound storage")
            spans.append((src_offset, dst_offset, a.length))
    return np.array(spans, dtype=np.int64)


@dataclass(frozen=True, slots=True)
class CompactSource:
    layout: RowLayout
    mapping: object
    _prepared: tuple = field(default=(), init=False, compare=False, repr=False)

    @classmethod
    def _native(cls, layout, mapping, dst, pairs, dst_size, spans):
        result = cls(layout, mapping)
        object.__setattr__(result, "_prepared", (dst, pairs, dst_size, spans))
        return result

    def _bind(self, dst, pairs, dst_size, spans):
        # A single submission owns this snapshot, including the validated destination offsets.
        for span in spans:
            span[0] = self.mapping.offset(int(span[0]), int(span[2]))
        object.__setattr__(self, "_prepared", (dst, pairs, dst_size, spans))

    @property
    def segments(self):
        return self.layout.segments


def compile_spans(src, dst, pairs, src_size, dst_size):
    if type(src) is CompactSource:
        mapping = src.mapping
        if src_size != mapping.packed_size:
            raise ValueError("compact source changed after read")
        if src._prepared:
            target, rows, limit, spans = src._prepared
            if dst is target and pairs is rows and dst_size == limit:
                return spans
        spans = compile_spans(src.layout, dst, pairs, mapping.logical_size, dst_size)
        for span in spans:
            offset = mapping.offset(int(span[0]), int(span[2]))
            if type(offset) is not int or offset < 0 or offset + int(span[2]) > src_size:
                raise ValueError("invalid compact span")
            span[0] = offset
        return spans
    if _SMALL_PLAN:
        small = _small_pairs(pairs)
        if small is not None:
            return _compile_small_spans(src, dst, small, src_size, dst_size)
    pairs = row_pairs(pairs)
    lengths = tuple(s.length for s in src.segments)
    if lengths != tuple(s.length for s in dst.segments):
        raise ValueError("logical segment lengths do not match")
    count = len(pairs)
    spans = np.empty((count, len(lengths), 3), dtype=np.int64)
    if count:
        for axis, layout, limit in [(0, src, src_size), (1, dst, dst_size)]:
            rows = pairs[:, axis]
            last = int(rows.max())
            for seg in layout.segments:
                if layout.end(last, seg) > min(limit, _MAX_OFFSET):
                    raise ValueError("row exceeds bound storage")
            page, within = np.divmod(rows, layout.page_rows)
            for i, seg in enumerate(layout.segments):
                spans[:, i, axis] = (
                    page * layout.page_bytes + within * seg.stride + seg.offset
                )
        spans[:, :, 2] = lengths
    return spans.reshape(-1, 3)


def compact_by_mask(src, dst, mask):
    src, dst, mask = map(np.asarray, (src, dst, mask))
    if src.shape != dst.shape or src.shape != mask.shape or mask.dtype.kind != "b":
        raise ValueError("mask must be boolean and match both plans")
    selected = np.column_stack((src[mask], dst[mask]))
    row_pairs(selected)
    return selected


def merge_adjacent_spans(spans):
    """Combine runs only when both byte ranges are contiguous in plan order."""
    if len(spans) < 2:
        return spans
    adjacent = np.all(spans[1:, :2] == spans[:-1, :2] + spans[:-1, 2:3], axis=1)
    if not adjacent.any():
        return spans
    starts = np.r_[0, np.flatnonzero(~adjacent) + 1]
    runs = spans[starts]
    runs[:, 2] = np.add.reduceat(spans[:, 2], starts)
    return runs


def compact_by_reach(pairs, local):
    arr, local = np.asarray(pairs), np.asarray(local)
    row_pairs(arr)
    arr = arr.reshape(-1, 2)
    if local.dtype.kind != "b" or local.shape != (len(arr),):
        raise ValueError("expected one reach decision per plan position")
    return (np.flatnonzero(local), arr[local]), (np.flatnonzero(~local), arr[~local])


@dataclass(frozen=True)
class ShardLayout:
    """Address-free storage layout. The model and prefix identity are separate."""

    role: str
    encoding: str
    row_shape: tuple[int, ...]
    layout: RowLayout

    def __post_init__(self):
        if not all(isinstance(name, str) and name.strip() for name in (self.role, self.encoding)):
            raise ValueError("expected a role and explicit storage encoding")
        if not isinstance(self.layout, RowLayout):
            raise TypeError("expected a RowLayout")
        if not self.row_shape or any(type(n) is not int or not 0 < n <= _MAX_OFFSET for n in self.row_shape):
            raise ValueError("invalid logical row shape")
        object.__setattr__(self, "row_shape", tuple(self.row_shape))

    def to_dict(self):
        return dict(version=1, role=self.role, encoding=self.encoding, row_shape=list(self.row_shape),
                    page_rows=self.layout.page_rows, page_bytes=self.layout.page_bytes,
                    segments=[[s.offset, s.stride, s.length] for s in self.layout.segments])

    @classmethod
    def from_dict(cls, record):
        fields = {"version", "role", "encoding", "row_shape", "page_rows", "page_bytes", "segments"}
        if (not isinstance(record, dict) or record.keys() != fields
                or type(record["version"]) is not int or record["version"] != 1
                or not isinstance(record["row_shape"], list)
                or any(type(record[k]) is not int for k in ("page_rows", "page_bytes"))):
            raise ValueError("unsupported KV shard layout")
        parts = record["segments"]
        if (not isinstance(parts, list) or any(not isinstance(s, list) or len(s) != 3
                                              or any(type(n) is not int for n in s) for s in parts)):
            raise ValueError("expected ordered byte segments")
        layout = RowLayout(record["page_rows"], record["page_bytes"], tuple(Segment(*s) for s in parts))
        return cls(record["role"], record["encoding"], record["row_shape"], layout)
