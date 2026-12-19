"""Versioned page identity and address-free row relocation, independent of the transport."""

import hashlib
import json
import math
import re
from types import MappingProxyType
from collections.abc import Mapping
from dataclasses import dataclass, field

from .layout import RowLayout, Segment, ShardLayout


_MAX = (1 << 63) - 1
_DENSE_BYTES = {"u8": 1, "int8": 1, "uint8": 1, "float16-le": 2, "bfloat16-le": 2, "float32-le": 4}

_MIXED_ROWS = {
    "ascend-c8-int8-le-v1": ((576,), 656),
    "ascend-c8-e4m3fn-le-v1": ((576,), 656),
    "dsv4-e4m3-ue8m0-le-v1": ((512,), 584),
}


def _digest(record):
    payload = json.dumps(record, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("ascii")).hexdigest()


def _row_bytes(shard):
    return sum(segment.length for segment in shard.layout.segments)


def _align(src, dst, object_bytes):
    """Refine the two ordered byte streams at the union of their segment boundaries."""
    if type(object_bytes) is not int or object_bytes != src.page_bytes:
        raise ValueError("object size differs from the stored page")
    if tuple(s.length for s in src.segments) == tuple(s.length for s in dst.segments):
        return src, dst
    left, right = [], []
    i = j = used_a = used_b = 0
    while i < len(src.segments):
        a, b = src.segments[i], dst.segments[j]
        n = min(a.length - used_a, b.length - used_b)
        left.append(Segment(a.offset + used_a, a.stride, n))
        right.append(Segment(b.offset + used_b, b.stride, n))
        used_a += n
        used_b += n
        if used_a == a.length:
            i += 1
            used_a = 0
        if used_b == b.length:
            j += 1
            used_b = 0
    return RowLayout(src.page_rows, src.page_bytes, left), RowLayout(dst.page_rows, dst.page_bytes, right)


@dataclass(frozen=True, slots=True)
class PageSchema:
    """One fully populated logical page of one layer and TP rank."""

    model_digest: str
    tp_rank: int
    tp_size: int
    layer: int
    compression: int
    shards: tuple[ShardLayout, ...]
    fingerprint: str = field(init=False)

    def __post_init__(self):
        if not isinstance(self.model_digest, str) or not re.fullmatch("[0-9a-f]{64}", self.model_digest):
            raise ValueError("expected a lowercase SHA-256 model compatibility digest")
        if (any(type(n) is not int for n in (self.tp_rank, self.tp_size, self.layer, self.compression))
                or not 0 <= self.tp_rank < self.tp_size <= _MAX or not 0 <= self.layer <= _MAX
                or not 0 < self.compression <= _MAX):
            raise ValueError("invalid TP rank, layer or compression")
        if not isinstance(self.shards, (list, tuple)) or not self.shards:
            raise ValueError("expected one or more KV shards")
        if any(not isinstance(s, ShardLayout) for s in self.shards):
            raise TypeError("expected ShardLayout entries")
        if len({s.role for s in self.shards}) != len(self.shards):
            raise ValueError("duplicate shard role")
        rows = self.shards[0].layout.page_rows
        if rows * self.compression > _MAX or any(s.layout.page_rows != rows for s in self.shards):
            raise ValueError("inconsistent page geometry")
        for shard in self.shards:
            if any(text.strip() != text for text in (shard.role, shard.encoding)):
                raise ValueError("noncanonical role or encoding")
            if any(s.stride > _MAX for s in shard.layout.segments):
                raise ValueError("stride exceeds signed address range")
            elements = math.prod(shard.row_shape)
            width = _DENSE_BYTES.get(shard.encoding)
            mixed = _MIXED_ROWS.get(shard.encoding)
            if (elements > _MAX or (width and elements * width != _row_bytes(shard))
                    or (mixed and (shard.row_shape, _row_bytes(shard)) != mixed)):
                raise ValueError("invalid encoded row shape or byte count")
        object.__setattr__(self, "shards", tuple(sorted(self.shards, key=lambda s: s.role)))
        object.__setattr__(self, "fingerprint", _digest(self.to_dict()))

    @property
    def page_tokens(self):
        return self.shards[0].layout.page_rows * self.compression

    def to_dict(self):
        return dict(version=1, model_digest=self.model_digest, tp_rank=self.tp_rank, tp_size=self.tp_size,
                    layer=self.layer, compression=self.compression, shards=[s.to_dict() for s in self.shards])

    @classmethod
    def from_dict(cls, record):
        fields = {"version", "model_digest", "tp_rank", "tp_size", "layer", "compression", "shards"}
        if (not isinstance(record, dict) or record.keys() != fields or type(record["version"]) is not int
                or record["version"] != 1 or not isinstance(record["shards"], list)):
            raise ValueError("unsupported page schema")
        return cls(record["model_digest"], record["tp_rank"], record["tp_size"], record["layer"],
                   record["compression"], tuple(ShardLayout.from_dict(s) for s in record["shards"]))

    def page_key(self, prefix):
        if not isinstance(prefix, str) or not prefix.strip():
            raise ValueError("expected a cumulative prefix identity")
        return "hp1." + _digest([self.fingerprint, prefix])

    def bind_manifest(self, destination, refs):
        if not isinstance(refs, Mapping) or set(refs) != {s.role for s in self.shards}:
            raise ValueError("manifest does not cover exactly the expected roles")
        return {role: _align(src, dst, getattr(refs[role], "size", None))
                for role, (src, dst) in self._compatible_layouts(destination).items()}

    def bind_manifests(self, destination, manifests):
        """Share immutable geometry within an admission, checking every page's roles and length."""
        layouts = None
        for refs in manifests:
            if layouts is None:
                layouts = MappingProxyType(self.bind_manifest(destination, refs))
            else:
                if not isinstance(refs, Mapping) or refs.keys() != layouts.keys():
                    raise ValueError("manifest does not cover exactly the expected roles")
                for role, (src, _) in layouts.items():
                    size = getattr(refs[role], "size", None)
                    if type(size) is not int or size != src.page_bytes:
                        raise ValueError("object size differs from the stored page")
            yield refs, layouts

    def read_layouts(self, destination, role, object_bytes):
        """Validate the whole page contract before binding one source object to a destination."""
        layouts = self._compatible_layouts(destination)
        if role not in layouts:
            raise ValueError("unknown shard role")
        return _align(*layouts[role], object_bytes)

    def _compatible_layouts(self, destination):
        if not isinstance(destination, PageSchema):
            raise TypeError("expected a destination PageSchema")
        for attr in ("model_digest", "tp_rank", "tp_size", "layer", "compression", "page_tokens"):
            if getattr(self, attr) != getattr(destination, attr):
                raise ValueError(f"incompatible page {attr}")
        if len(self.shards) != len(destination.shards):
            raise ValueError("incompatible shard roles")
        layouts = {}
        for src, dst in zip(self.shards, destination.shards):
            if (src.role != dst.role or src.encoding != dst.encoding or src.row_shape != dst.row_shape
                    or _row_bytes(src) != _row_bytes(dst)):
                raise ValueError(f"incompatible shard semantics for {src.role}")
            layouts[src.role] = src.layout, dst.layout
        return layouts
