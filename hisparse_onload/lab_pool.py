"""Session-local read-only DMA mappings of a dedicated DataSystem shared-memory pool."""

from bisect import bisect_right
from mmap import PAGESIZE
import sys
from time import perf_counter_ns

import numpy as np

from .lab_fabric import READ
from .ops import DrainError, _quarantined
from .urma_host_cache import _WIRE


def pool_settings(cfg):
    limit = cfg.get("pool_bytes")
    if cfg.get("pool_isolated") is not True:
        raise PermissionError("pool READ requires a dedicated single-trust-domain worker")
    if type(limit) is not int or not 0 < limit <= 1 << 48 or limit % PAGESIZE:
        raise ValueError("pool_bytes must be a positive, page-aligned registration budget")
    chunk = cfg.get("pool_chunk_bytes", 0)
    if type(chunk) is not int or not 0 <= chunk <= limit or chunk % PAGESIZE:
        raise ValueError("pool_chunk_bytes must be zero or page-aligned within the registration budget")
    result = dict(pool_bytes=limit, pool_isolated=True, pool_chunk_bytes=chunk)
    split = cfg.get("pool_split_bindings", False)
    if type(split) is not bool or (split and not chunk):
        raise ValueError("pool_split_bindings requires chunked READ registration")
    if split:
        result["pool_split_bindings"] = True
    return result


def _validate_page(lease, pitch):
    method = getattr(lease, "shm_region", None)
    if method is None:
        raise ValueError("DataSystem SDK lacks SHM lease support")
    try:
        base, length, offset, guard = method()
    except (NotImplementedError, RuntimeError, AttributeError) as exc:
        raise ValueError("lease is not backed by supported DataSystem SHM") from exc
    if (any(type(n) is not int for n in (base, length, offset))
            or base <= 0 or base % PAGESIZE or length <= 0
            or length > (1 << 64) - 1 - base or not 0 <= offset <= length - pitch
            or not lease.view.readonly or lease.view.nbytes != pitch or not lease.view.c_contiguous
            or np.frombuffer(lease.view, dtype=np.uint8).ctypes.data != base + offset
            or getattr(guard, "base", None) != base or getattr(guard, "size", None) != length):
        raise ValueError("source payload outside its leased SHM mapping")
    return base, length, offset, guard


def _account(sizes):
    return sum((n + PAGESIZE - 1) // PAGESIZE * PAGESIZE for n in sizes)


def _disjoint(spans):
    end = 0
    for start, size in sorted(spans):
        if start < end:
            raise ValueError("overlapping live SHM ranges")
        end = start + size


class PoolExports:
    """Hold each mmap guard until deregistration, and each content lease until retire."""

    def __init__(self, endpoint, cfg):
        self.endpoint = endpoint
        self.limit = cfg["pool_bytes"]
        self.max_segments = cfg["max_pages"]
        self.regions = {}
        self.size = 0
        self.chunk = cfg.get("pool_chunk_bytes", 0)
        self.split = cfg.get("pool_split_bindings", False)

    def _plan(self, pages, pitch):
        if self.split and pitch > self.chunk:
            raise ValueError("split pool chunks must fit one logical object")
        groups = {}
        addresses = []
        for base, length, offset, guard in pages:
            size, _, spans = groups.setdefault(base, (length, guard, []))
            if size != length:
                raise ValueError("live SHM mapping length changed")
            unit = self.chunk or size
            start = offset // unit * unit
            end = min(size, ((offset + pitch - 1) // unit + 1) * unit)
            if self.split and start + unit < end:
                spans.append((start, start + unit))
                start += unit
            spans.append((start, end))
            addresses.append(base + offset)
        missing = {}
        sizes = {base: r.size for base, (_, r) in self.regions.items()}
        starts = sorted(sizes)
        for base, (length, guard, spans) in groups.items():
            current = None
            for start, end in sorted(spans):
                left, right = base + start, base + end
                prev = bisect_right(starts, left) - 1
                if prev >= 0 and left < starts[prev] + sizes[starts[prev]]:
                    old = self.regions[starts[prev]][1].backing
                    if old.base != base or old.size != length:
                        raise ValueError("live SHM mapping changed")
                    if right > starts[prev] + sizes[starts[prev]]:
                        raise BufferError("new object straddles a live segment boundary")
                    continue
                if prev + 1 < len(starts) and right > starts[prev + 1]:
                    raise BufferError("new object straddles a live segment boundary")
                if current is None or left > current + sizes[current]:
                    current = left
                    sizes[current] = right - current
                else:
                    sizes[current] = max(sizes[current], right - current)
                missing[current] = (sizes[current], guard)
        cost = _account(sizes.values())
        if cost > self.limit or len(sizes) > self.max_segments:
            print(f"POOL_LIMIT segments={len(sizes)} required_bytes={cost} limit={self.limit}",
                  file=sys.stderr, flush=True)
            raise BufferError("SHM registration budget exceeded")
        _disjoint(sizes.items())
        starts = sorted(sizes)
        slots = []
        for addr in addresses:
            start = starts[bisect_right(starts, addr) - 1]
            end = start + sizes[start]
            tail = None
            if not start <= addr < end:
                raise ValueError("object outside registered segment")
            if addr + pitch > end:
                if not self.split or addr + pitch - end > sizes.get(end, 0):
                    raise ValueError("object outside registered segments")
                tail = end
            slots.append((start, addr - start, tail))
        return missing, slots

    def install(self, leases, pitch, live):
        started = perf_counter_ns()
        pages = [_validate_page(lease, pitch) for lease in leases]
        starts = {id(r): base for base, (_, r) in self.regions.items()}
        _disjoint([(starts[id(b.region)] + b.offset, b.size) for b in live]
                  + [(base + offset, pitch) for base, _, offset, _ in pages])
        missing, slots = self._plan(pages, pitch)
        validated = perf_counter_ns()
        added = {}
        try:
            for base, (length, guard) in missing.items():
                segment_id = len(self.regions) + len(added) + 1
                register = self.endpoint.register_pool_slice if self.chunk else self.endpoint.register_pool
                region = register(base, length, guard)
                added[base] = (segment_id, region)
                if region.size != length or not region.wire:
                    raise ValueError("bad pool registration")
            descriptors = [[idx, r.size, r.wire] for idx, r in added.values()]
            bindings = [(*(self.regions.get(base) or added[base]), offset) for base, offset, _ in slots]
            extra = {}
            if self.split:
                extra["pool_tails"] = [(self.regions.get(tail) or added[tail])[0] if tail else 0
                                       for _, _, tail in slots]
        except BaseException:
            try:
                for _, region in reversed(added.values()):
                    region.close()
            except BaseException as exc:
                _quarantined.append(added)
                raise DrainError("pool rollback failed") from exc
            raise
        self.regions.update(added)
        self.size += sum(r.size for _, r in added.values())
        return bindings, dict(segments=descriptors, pool_register_ns=perf_counter_ns() - validated,
                              pool_resolve_ns=validated - started, **extra)

    def close(self):
        for _, region in self.regions.values():
            region.close()
        self.regions.clear()
        self.size = 0


class PoolImports:
    """Identifiers belong to this authenticated connection and are never recycled."""

    def __init__(self, endpoint, cfg):
        self.endpoint = endpoint
        self.limit = cfg["pool_bytes"]
        self.max_segments = cfg["max_pages"]
        self.regions = {}
        self.bases = {}
        self.size = self.high_ticket = 0
        self.split = cfg.get("pool_split_bindings", False)
        self.chunk = cfg.get("pool_chunk_bytes", 0)

    def install(self, response, refs, live, counts, binding_type):
        links, segments = response["bindings"], response["segments"]
        if (not isinstance(links, list) or len(links) != len(refs) or not isinstance(segments, list)
                or len(segments) > len(links) or len(self.regions) + len(segments) > self.max_segments
                or response["source_copy_bytes"] != 0):
            raise ValueError("invalid pool prepare response")
        tails = response.get("pool_tails") if self.split else [0] * len(links)
        if (not isinstance(tails, list) or len(tails) != len(links)
                or (not self.split and "pool_tails" in response)):
            raise ValueError("invalid split binding list")
        sizes = {i: r.size for i, r in self.regions.items()}
        bases = self.bases.copy()
        for idx, size, wire in segments:
            if (type(idx) is not int or idx != len(sizes) + 1
                    or type(size) is not int or size <= 0 or not isinstance(wire, str)):
                raise ValueError("invalid new pool segment")
            raw = bytes.fromhex(wire)
            if len(raw) != _WIRE.size:
                raise ValueError("invalid segment description")
            _, _, _, base, length, _, _ = _WIRE.unpack(raw)
            if not base or base % PAGESIZE or length != size or base + size >= 1 << 64:
                raise ValueError("remote SHM segment bounds")
            bases[idx], sizes[idx] = base, size
        _disjoint((base, sizes[i]) for i, base in bases.items())
        if _account(sizes.values()) > self.limit:
            raise BufferError("remote pool exceeds configured limit")
        slots = {id(r): i for i, r in self.regions.items()}
        spans = [(bases[slots[id(b.region)]] + b.offset, b.size) for b in live]
        last = self.high_ticket
        used = set()
        reused = 0
        for ref, (ticket, offset, idx), tail in zip(refs, links, tails, strict=True):
            if (type(ticket) is not int or not last < ticket < 1 << 64
                    or type(idx) is not int or idx not in sizes or type(offset) is not int
                    or not 0 <= offset < sizes[idx] or type(tail) is not int or ref.size <= 0
                    or (self.split and ref.size > self.chunk)):
                raise ValueError("invalid pool object binding")
            rest = offset + ref.size - sizes[idx]
            if rest > 0:
                if (not self.split or tail not in sizes or bases[idx] + sizes[idx] != bases[tail]
                        or rest > sizes[tail]):
                    raise ValueError("invalid pool continuation")
                used.add(tail)
            elif tail:
                raise ValueError("unexpected pool continuation")
            reused += idx in self.regions and (not tail or tail in self.regions)
            last = ticket
            used.add(idx)
            spans.append((bases[idx] + offset, ref.size))
        if any(idx not in used for idx, _, _ in segments):
            raise ValueError("unreferenced pool descriptor")
        _disjoint(spans)
        for key in ("pool_resolve_ns", "pool_register_ns"):
            if type(response[key]) is not int or response[key] < 0:
                raise ValueError("invalid pool setup metrics")
        start = perf_counter_ns()
        added = {}
        try:
            for idx, size, wire in segments:
                added[idx] = self.endpoint.imported(wire, size, READ)
            result = {}
            for ref, (ticket, offset, idx), tail in zip(refs, links, tails, strict=True):
                region = self.regions.get(idx) or added[idx]
                binding = binding_type(ticket, region, offset, ref.size)
                if tail:
                    first_size = sizes[idx] - offset
                    binding.parts = (binding_type(ticket, region, offset, first_size),
                                     binding_type(ticket, self.regions.get(tail) or added[tail],
                                                  0, ref.size - first_size))
                    binding.native = None
                result[ref] = binding
        except BaseException:
            try:
                for region in reversed(added.values()):
                    region.close()
            except BaseException as exc:
                _quarantined.append(added)
                raise DrainError("pool import rollback failed") from exc
            raise
        self.regions.update(added)
        self.size = sum(sizes.values())
        self.high_ticket = last
        self.bases = bases
        counts.update(pool_import_ns=perf_counter_ns() - start, pool_register_ns=response["pool_register_ns"],
                      pool_resolve_ns=response["pool_resolve_ns"], pool_hits=len(refs) - len(added),
                      imports=len(added), owner_registrations=len(added))
        if self.split:
            counts.update(pool_split_pages=sum(bool(i) for i in tails), pool_reused_bindings=reused)
        counts["pool_registered_bytes"] = self.size
        counts["pool_accounted_bytes"] = _account(sizes.values())
        return result

    def close(self):
        for region in self.regions.values():
            region.close()
        self.regions.clear()
        self.size = 0
        self.bases.clear()
