"""Plan an authenticated WRITE batch without changing its exact source or destination coverage."""

from collections import Counter, defaultdict
from dataclasses import dataclass

from .rail_plan import WriteRequest


@dataclass(frozen=True, slots=True)
class Aggregation:
    mode: str
    pack_bytes: int = 0
    min_saved_wrs: int = 1

    def __post_init__(self):
        if self.mode not in ("vector", "pack", "adaptive"):
            raise ValueError("expected vector, pack or adaptive WRITE mode")
        if (type(self.pack_bytes) is not int or not 0 <= self.pack_bytes <= 64 << 20
                or (self.mode == "vector") != (self.pack_bytes == 0)):
            raise ValueError("pack and adaptive require a bounded scratch budget, vector uses none")
        if type(self.min_saved_wrs) is not int or self.min_saved_wrs < 1:
            raise ValueError("expected a positive WR savings threshold")

    def signature(self):
        return [self.mode, self.pack_bytes, self.min_saved_wrs]


@dataclass(frozen=True, slots=True)
class VectorWrite:
    rail: int
    dst_offset: int
    src_sges: tuple[tuple[tuple[int, int], int], ...]
    nbytes: int


@dataclass(frozen=True, slots=True)
class Batch:
    writes: tuple
    packed: bool
    nbytes: int
    original_wrs: int
    vector_wrs: int

    def expected(self, rails):
        result = {}
        for wr in self.writes:
            name = rails[wr.rail]
            if name not in result:
                result[name] = Counter()
            counts = result[name]
            counts["posted_bytes"] += wr.nbytes
            counts["posted_wrs"] += 1
            counts["posted_sges"] += 1 if self.packed else len(wr.src_sges)
        return result

    def materialize(self, sources, scratch, *, routed_rails=None):
        views = tuple(s.view for s in sources)
        indices = defaultdict(dict) if routed_rails is not None and not self.packed else None
        target = memoryview(scratch)[:self.nbytes] if self.packed else None
        output = []
        cursor = 0
        for wr in self.writes:
            start = cursor
            sges = []
            route = indices[routed_rails[wr.rail]] if indices is not None else None
            for (i, offset), n in wr.src_sges:
                mapping = sources[i].mapping
                local = mapping.offset(offset, n) if mapping is not None else offset
                if local < 0 or local + n > views[i].nbytes:
                    raise ValueError("source range outside verified lease")
                if self.packed:
                    target[cursor:cursor+n] = views[i][local:local+n]
                    cursor += n
                else:
                    slot = i if route is None else route.setdefault(i, len(route))
                    sges.append(((slot, local), n))
            if self.packed:
                output.append(WriteRequest(wr.rail, wr.dst_offset, ((start, cursor-start),), wr.nbytes))
            else:
                output.append(VectorWrite(wr.rail, wr.dst_offset, tuple(sges), wr.nbytes))
        if self.packed and cursor != self.nbytes:
            raise ValueError("short owner packing plan")
        if indices is not None:
            return {name: tuple(views[i] for i in slots) for name, slots in indices.items()}, tuple(output)
        return (target.toreadonly() if self.packed else views), tuple(output)


def _merge(parts, limits, packed):
    sges = []
    size = 0
    rail = start = 0
    for lane, dst, i, offset, length in parts:
        cap, count = limits[lane]
        if sges and (lane != rail or start + size != dst or size + length > cap
                     or (not packed and len(sges) >= count)):
            yield VectorWrite(rail, start, tuple(sges), size)
            sges = []
            size = 0
        if not sges:
            rail, start = lane, dst
        sges.append(((i, offset), length))
        size += length
    if sges:
        yield VectorWrite(rail, start, tuple(sges), size)


def aggregate(provider, plans):
    policy = provider.owner_aggregation
    limits = [(min(provider.max_wr_bytes, lim.max_wr_bytes), min(provider.max_src_sge, lim.max_src_sge, 255))
              for lim in provider.limits]
    parts = []
    original = total = 0
    for i, (_, writes) in enumerate(plans):
        original += len(writes)
        for wr in writes:
            pos = wr.dst_offset
            for offset, length in wr.src_sges:
                parts.append((wr.rail, pos, i, offset, length))
                pos += length
                total += length
    parts.sort()
    vector = tuple(_merge(parts, limits, False))
    packed = False
    selected = vector
    if policy.mode == "pack" and total > policy.pack_bytes:
        raise BufferError("owner packing budget exceeded")
    if total <= policy.pack_bytes and (policy.mode == "pack" or len(vector) > policy.min_saved_wrs):
        candidate = tuple(_merge(parts, limits, True))
        if policy.mode == "pack" or len(vector) - len(candidate) >= policy.min_saved_wrs:
            selected, packed = candidate, True
    if len(selected) > 65536:
        raise ValueError("aggregated WRITE plan exceeds WR budget")
    return Batch(selected, packed, total, original, len(vector))
