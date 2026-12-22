"""Session-scoped READ capabilities for an isolated DataSystem SHM pool."""

from bisect import bisect_left, bisect_right, insort
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
from mmap import PAGESIZE
from secrets import randbits
from threading import Lock
from time import perf_counter_ns

import numpy as np

from .ops import DrainError, _quarantined
from .owner_metadata import OwnerMetadata
from .registered_transport import BindRejected, BindUnsupported, _confirm_release
from .urma_read_segments import NativeReadPoolExporter, NativeReadPoolImporter


__all__ = ("OwnerReadPool", "ReadPoolImports", "NativeReadPoolExporter", "NativeReadPoolImporter")


@dataclass(frozen=True, slots=True)
class ReadSlice:
    region: object
    offset: int
    size: int
    generation: int
    index: int


def _charge(size):
    return (size + PAGESIZE - 1) // PAGESIZE * PAGESIZE


def _check_segments(items):
    end = 0
    for start, size in sorted(items):
        if start < end:
            raise ValueError("overlapping READ extents")
        end = start + size


def _mapping(lease, size):
    base, length, offset, guard = lease.shm_region()
    view = lease.view
    if (any(type(x) is not int for x in (base, length, offset))
            or base <= 0 or base % PAGESIZE or not 0 <= offset <= length - size
            or base + length >= 1 << 64 or guard.base != base or guard.size != length
            or not view.readonly or not view.c_contiguous or view.nbytes != size
            or np.frombuffer(view, dtype=np.uint8).ctypes.data != base + offset):
        raise ValueError("READ source must be an entire immutable SHM-backed payload")
    return base, length, offset, guard


class _Pool:
    def __init__(self, *, max_bytes, max_registered_bytes, max_entries, max_segments, isolated, overlap_segments=False):
        if type(overlap_segments) is not bool:
            raise ValueError("overlap_segments must be explicitly negotiated")
        self._overlap = overlap_segments
        if isolated is not True:
            raise PermissionError("pool READ requires a dedicated isolated single-trust-domain mapping")
        if any(type(v) is not int or not 0 < v < 1 << 63 for v in (
                max_bytes, max_registered_bytes, max_entries, max_segments)):
            raise ValueError("positive bounded READ limits required")
        self._max_bytes, self._max_registered = max_bytes, max_registered_bytes
        self._max_entries, self._max_segments = max_entries, max_segments
        self._lock = Lock()
        self._used = self._registered = 0
        self._closed = self._unsafe = False
        self._counts = Counter()
        self._segments = []
        self._sizes = []
        self._live = {}
        self._keys, self._ranges = set(), {}

    def check_capacity(self, objects, payload_bytes):
        if objects > self._max_entries or payload_bytes > self._max_bytes:
            raise BufferError("increase the authorized READ object or payload limit before replay")

    def _check_extents(self, spans):
        for index, batch in spans.items():
            current = self._ranges.get(index, ())
            end = 0
            batch.sort()
            for pos, size in batch:
                left = bisect_left(current, (pos,))
                if (pos < end or (left and sum(current[left - 1]) > pos)
                        or (left < len(current) and current[left][0] < pos + size)):
                    raise ValueError("overlapping READ extents")
                end = pos + size

    def _add_extents(self, refs, spans):
        self._keys.update(r.key for r in refs)
        for index, batch in spans.items():
            current = self._ranges.setdefault(index, [])
            if not current or current[-1] < batch[0]:
                current.extend(batch)
            elif len(batch) * 8 > len(current):
                current.extend(batch)
                current.sort()
            else:
                for extent in batch:
                    insort(current, extent)

    def _remove_extents(self, spans):
        for index, batch in spans.items():
            current = self._ranges[index]
            if len(batch) == len(current):
                del self._ranges[index]
            elif len(batch) * 8 > len(current):
                removed = set(batch)
                self._ranges[index] = [entry for entry in current if entry not in removed]
            else:
                for extent in batch:
                    del current[bisect_left(current, extent)]

    def _check(self):
        if self._unsafe:
            raise DrainError("READ pool requires an external drain")
        if self._closed:
            raise PermissionError("closed READ pool")

    def _limit(self, refs):
        self._check()
        if not refs or any(type(r.size) is not int or r.size < 1 or r.durable for r in refs):
            raise ValueError("expected nonempty immutable in-memory READ objects")
        keys = {r.key for r in refs}
        if len(keys) != len(refs) or not keys.isdisjoint(self._keys):
            raise ValueError("prepare each object only once")
        if len(refs) + len(self._live) > self._max_entries or sum(r.size for r in refs) + self._used > self._max_bytes:
            raise BufferError("live READ payload limit exceeded")

    def _quarantine(self, resources):
        self._unsafe = True
        _quarantined.append((self, resources))

    def _release(self, resources, callback):
        try:
            _confirm_release(callback)
        except BaseException as exc:
            self._quarantine(resources)
            raise DrainError("READ resources may still be in use") from exc

    def _create(self, fn, args, size, pending, total):
        try:
            region = fn(*args)
        except (BindRejected, BindUnsupported):
            raise
        except BaseException as exc:
            self._quarantine((args, pending))
            raise DrainError("unconfirmed READ registration") from exc
        pending.append(region)
        if not callable(getattr(region, "revoke_and_drain", None)):
            self._quarantine((args, pending))
            raise DrainError("missing READ registration release")
        if (region.read_only is not True or region.isolated is not True
                or type(region.registered_bytes) is not int or region.registered_bytes < _charge(size)):
            raise PermissionError("unsafe READ capability")
        if total + region.registered_bytes > self._max_registered:
            raise BufferError("registered READ memory limit exceeded")
        return region

    def _release_segments(self, segments):
        while segments:
            self._release(segments, segments[-1].revoke_and_drain)
            segments.pop()

    def stats(self):
        with self._lock:
            return dict(self._counts, objects=len(self._live), segments=len(self._segments), used_bytes=self._used,
                        registered_bytes=self._registered, quarantined=int(self._unsafe))


class OwnerReadPool(_Pool):
    """B owns the guards and permits until A acknowledges drain on the authenticated connection."""

    def __init__(self, metadata, register, *, reserve_bytes, chunk_bytes=0, owner_id=None, **options):
        super().__init__(**options)
        if not isinstance(metadata, OwnerMetadata) or not callable(register):
            raise TypeError("expected owner metadata and a READ registrar")
        if (type(reserve_bytes) is not int or reserve_bytes < 1 or type(chunk_bytes) is not int
                or not 0 <= chunk_bytes <= self._max_registered or chunk_bytes % PAGESIZE):
            raise ValueError("expected an SDK reserve and page-aligned chunk size")
        self._metadata, self._register = metadata, register
        self._reserve, self._chunk, self._owner = reserve_bytes, chunk_bytes or (PAGESIZE if self._overlap else 0), owner_id
        self._starts, self._guards = [], []
        self._bounds = set()
        self._ordered = None
        self._generation = 1 + randbits(62)

    def _plan(self, mappings, refs):
        if self._ordered is None:
            existing = sorted(((base, base + n, guard, i) for i, (base, n, guard) in enumerate(
                zip(self._starts, self._sizes, self._guards))), key=lambda row: (row[0], row[1], row[3]))
            starts = [x[0] for x in existing]
            if self._overlap:
                for i in range(1, len(existing)):
                    if existing[i - 1][1] >= existing[i][1]:
                        existing[i] = existing[i - 1]
            self._ordered = existing, starts
        existing, starts = self._ordered
        if self._overlap:
            incoming = {(base, length) for base, length, _, _ in mappings}
            if not incoming.issubset(self._bounds):
                _check_segments(self._bounds | incoming)
        planned, slots = [], [None] * len(refs)
        for i, ((base, length, offset, guard), ref) in enumerate(zip(mappings, refs)):
            unit = self._chunk or length
            start = base + offset // unit * unit
            end = base + min(length, ((offset + ref.size - 1) // unit + 1) * unit)
            j = bisect_right(starts, start) - 1
            if self._overlap and (j < 0 or existing[j][1] < end):
                planned.append((start, end, i))
            elif j >= 0 and existing[j][1] > start:
                left, right, old, index = existing[j]
                if end > right or old.base != base or old.size != length:
                    raise BufferError("object crosses an existing READ segment")
                slots[i] = index, base + offset - left
            elif j + 1 < len(starts) and end > starts[j + 1]:
                raise BufferError("object overlaps the next READ segment")
            else:
                planned.append((start, end, i))
        new = []
        for start, end, i in sorted(planned):
            base, length, offset, guard = mappings[i]
            if new and start <= new[-1][1] and base == new[-1][2].base:
                if length != new[-1][2].size:
                    raise ValueError("inconsistent mapping")
                new[-1][1] = max(end, new[-1][1])
            else:
                new.append([start, end, guard])
            slots[i] = len(existing) + len(new) - 1, base + offset - new[-1][0]
        new = [(left, right - left, guard) for left, right, guard in new]
        _check_segments((left, size) for left, size, _ in new)
        charge = self._register.charge if hasattr(type(self._register), "charge") else _charge
        if (len(existing) + len(new) > self._max_segments
                or self._registered + sum(charge(n) for _, n, _ in new) > self._max_registered):
            raise BufferError("READ registration budget exhausted")
        return new, slots

    def _acquire(self, resolved, leases):
        groups = []
        for i, (store, ref) in enumerate(resolved):
            for reader, indices in groups:
                if reader is store or reader.shares_read_session(store):
                    break
            else:
                indices = []
                groups.append((store, indices))
            indices.append(i)
        for reader, indices in groups:
            batch = [resolved[i] for i in indices]
            size = sum(r.size for _, r in batch)
            if reader.window_used + size + self._reserve > reader.window_bytes:
                raise BufferError("insufficient owner READ window")
            if self._owner is not None:
                location_start = perf_counter_ns()
                locations = reader._reader.get_object_locations
                for start in range(0, len(batch), 64):
                    refs = [ref for _, ref in batch[start:start+64]]
                    info = locations([ref.key for ref in refs])
                    if len(info) != len(refs) or any(n != ref.size or set(ids) != {self._owner}
                                                     for (n, ids), ref in zip(info, refs)):
                        raise PermissionError("owner needs exclusive local residency")
                    self._counts["location_batches"] += 1
                self._counts["owner_location_ns"] += perf_counter_ns() - location_start
            lease_start = perf_counter_ns()
            acquired = reader.acquire_scoped_reads(batch)
            self._counts["owner_lease_ns"] += perf_counter_ns() - lease_start
            self._counts["acquire_batches"] += 1
            if len(acquired) != len(indices):
                for lease in acquired:
                    self._release(acquired, lease.release)
                raise ValueError("incomplete owner READ batch")
            for i, lease in zip(indices, acquired):
                leases[i] = lease
            if reader.window_used + self._reserve > reader.window_bytes:
                raise BufferError("READ reserve lost")

    def prepare(self, items):
        items = tuple(items)
        with self._lock:
            refs = tuple(r for _, r, _ in items)
            self._limit(refs)
            if self._generation + len(refs) >= 1 << 63:
                raise OverflowError("rotate READ session")
            started = perf_counter_ns()
            resolved, permits = self._metadata.acquire(
                (t for t, _, _ in items), ((r.key, r.size, r.digest) for r in refs),
                handles=(h for _, _, h in items))
            leases, pending = [None] * len(refs), []
            try:
                for permit, (token, ref, _), (_, authorized) in zip(permits, items, resolved):
                    if authorized != ref or permit.identity.scope.token is not token:
                        raise PermissionError("stale scope or object")
                self._acquire(resolved, leases)
                acquired = perf_counter_ns()
                mappings = [_mapping(lease, r.size) for lease, r in zip(leases, refs)]
                spans = {0: [(base + off, r.size) for (base, _, off, _), r in zip(mappings, refs)]}
                self._check_extents(spans)
                new, slots = self._plan(mappings, refs)
                planned = perf_counter_ns()
                descriptors, total = [], self._registered
                for base, size, guard in new:
                    region = self._create(self._register, (base, size, guard), size, pending, total)
                    total += region.registered_bytes
                    wire = region.descriptor
                    if not isinstance(wire, (str, bytes)) or not 0 < len(wire) <= 65536:
                        raise ValueError("empty READ segment descriptor")
                    descriptors.append([len(self._segments) + len(descriptors), size,
                                        wire.hex() if isinstance(wire, bytes) else wire, isinstance(wire, bytes)])
                for permit in permits:
                    permit.check()
                bindings = [[self._generation + i, index, pos, ref.key, ref.size, ref.digest]
                            for i, ((index, pos), ref) in enumerate(zip(slots, refs))]
            except BaseException:
                try:
                    if not self._unsafe:
                        self._release_segments(pending)
                        for lease in leases:
                            if lease is not None:
                                self._release(leases, lease.release)
                        for permit in permits:
                            self._release(permits, permit.release)
                finally:
                    if self._unsafe:
                        _quarantined.append((self, leases, permits, pending))
                raise
            self._add_extents(refs, spans)
            if new:
                self._ordered = None
                if self._overlap:
                    self._bounds.update((guard.base, guard.size) for _, _, guard in new)
            self._starts.extend(x for x, _, _ in new)
            self._sizes.extend(n for _, n, _ in new)
            self._guards.extend(g for _, _, g in new)
            self._segments.extend(pending)
            self._registered = total
            for (ticket, index, offset, *_), ref, lease, permit in zip(bindings, refs, leases, permits):
                self._live[ticket] = (ref, self._starts[index] + offset, lease, permit)
                self._used += ref.size
            self._generation += len(refs)
            self._counts["peak_registered_bytes"] = max(self._counts["peak_registered_bytes"], self._registered)
            self._counts["peak_live_bytes"] = max(self._counts["peak_live_bytes"], self._used)
            self._counts.update(prepare_batches=1, registrations=len(pending), source_copy_bytes=0,
                                owner_acquire_ns=acquired - started, owner_plan_ns=planned - acquired,
                                owner_register_ns=perf_counter_ns() - planned)
            return dict(version=1, segments=descriptors, bindings=bindings)

    def _retire(self, tickets):
        if (any(type(t) is not int or t not in self._live for t in tickets)
                or len(set(tickets)) != len(tickets)):
            raise PermissionError("invalid READ retirement")
        removed = []
        for ticket in tickets:
            ref, addr, lease, permit = self._live[ticket]
            self._release(self._live, lease.release)
            self._release(self._live, permit.release)
            self._used -= ref.size
            removed.append((addr, ref.size))
            self._keys.remove(ref.key)
            del self._live[ticket]
        if removed:
            self._remove_extents({0: removed})

    def retire(self, tickets):
        with self._lock:
            self._check()
            self._retire(tuple(tickets))

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._check()
            self._release_segments(self._segments)
            self._retire(tuple(self._live))
            self._starts.clear()
            self._ordered = None
            self._sizes.clear()
            self._guards.clear()
            self._bounds.clear()
            self._registered = 0
            self._closed = True


class ReadWindow:
    """One sparse native session's local indices into the persistent import set."""

    def __init__(self, pool, refs, indices):
        self._pool, self.refs = pool, refs
        self._sources = {ref: pool._live[ref] for ref in refs}
        self.regions = tuple(pool._segments[i] for i in indices)
        self.source_bytes = tuple(pool._sizes[i] for i in indices)
        self._indices = dict(zip(indices, range(len(indices))))
        self._active = True

    def pin(self):
        with self._pool._lock:
            self._check()
            self._pool._borrowed.update(self.refs)
        refs = self.refs

        def release():
            nonlocal refs
            if refs:
                self._pool._drop(refs)
                refs = ()

        return release

    def _check(self):
        if not self._active:
            raise PermissionError("READ window already closed")
        self._pool._check()

    def bindings(self, refs):
        self._check()
        return tuple(self._sources[r] for r in refs)

    def spans(self, requests):
        self._check()
        return _translate(self._sources, requests, self._indices)


def _translate(sources, requests, indices=None):
    spans = []
    for ref, src, dst, n in requests:
        b = sources.get(ref)
        if b is None:
            raise PermissionError("unprepared READ object")
        if (type(src) is not int or type(dst) is not int or type(n) is not int or n <= 0
                or not 0 <= src <= b.size - n or not 0 <= dst < (1 << 64) - n):
            raise ValueError("invalid object READ range")
        spans.append((indices[b.index] if indices is not None else b.index, b.offset + src, dst, n))
    return spans


class ReadPoolImports(_Pool):
    """A imports only new segments at prepare. No SDK or control calls during span lookup."""

    def __init__(self, import_segment, **options):
        super().__init__(**options)
        if not callable(import_segment):
            raise TypeError("expected READ importer")
        self._import = import_segment
        self._generation = 0
        self._borrowed = Counter()

    def install(self, manifest, refs):
        with self._lock:
            refs = tuple(refs)
            self._limit(refs)
            segments, links = manifest["segments"], manifest["bindings"]
            if (type(manifest["version"]) is not int or manifest["version"] != 1
                    or not isinstance(segments, list) or len(segments) > len(refs)
                    or not isinstance(links, list) or len(links) != len(refs)
                    or len(segments) + len(self._segments) > self._max_segments):
                raise ValueError("invalid READ manifest")
            sizes = self._sizes.copy() if segments else self._sizes
            plan = []
            for index, size, wire, binary in segments:
                if (type(index) is not int or index != len(sizes) or type(size) is not int or size < 1
                        or type(binary) is not bool or type(wire) is not str or not 0 < len(wire) <= 131072):
                    raise ValueError("invalid READ descriptor")
                sizes.append(size)
                descriptor = bytes.fromhex(wire) if binary else wire
                if not descriptor:
                    raise ValueError("empty READ capability")
                plan.append((descriptor, size))
            charge = self._import.charge if hasattr(type(self._import), "charge") else _charge
            if sum(charge(n) for _, n in plan) + self._registered > self._max_registered:
                raise BufferError("READ import budget exceeded")
            spans = {}
            generation = self._generation
            for (t, i, off, key, size, digest), ref in zip(links, refs):
                if (type(t) is not int or not generation < t < 1 << 63 or type(i) is not int
                        or not 0 <= i < len(sizes) or type(off) is not int or type(size) is not int
                        or not 0 <= off <= sizes[i] - ref.size or (key, size, digest) != (ref.key, ref.size, ref.digest)):
                    raise ValueError("stale or invalid READ object binding")
                spans.setdefault(i, []).append((off, size))
                generation = t
            if any(i not in spans for i in range(len(self._segments), len(sizes))):
                raise ValueError("unexpected unused READ import")
            if not self._overlap:
                self._check_extents(spans)
            started = perf_counter_ns()
            pending = []
            try:
                total = self._registered
                for wire, size in plan:
                    region = self._create(self._import, (wire, size), size, pending, total)
                    total += region.registered_bytes
                if self._overlap:
                    regions = self._segments + pending if pending else self._segments
                    for i, region in enumerate(pending, len(self._segments)):
                        base = getattr(region, "base", None)
                        if (type(base) is not int or base <= 0 or base % PAGESIZE or region.size != sizes[i]
                                or base + sizes[i] >= 1 << 64):
                            raise ValueError("invalid imported READ segment")
                    spans = {0: [(regions[i].base + off, size) for _, i, off, _, size, _ in links]}
                    self._check_extents(spans)
                elif pending and isinstance(self._import, NativeReadPoolImporter):
                    _check_segments((r.base, r.size) for r in self._segments + pending)
            except BaseException:
                if not self._unsafe:
                    self._release_segments(pending)
                raise
            self._segments.extend(pending)
            self._registered = total
            self._add_extents(refs, spans)
            self._sizes, self._generation = sizes, generation
            for ref, (ticket, i, offset, *_) in zip(refs, links):
                self._live[ref] = ReadSlice(self._segments[i], offset, ref.size, ticket, i)
                self._used += ref.size
            self._counts.update(prepare_batches=1, imports=len(pending), import_reuses=len(refs) - len(pending),
                                import_ns=perf_counter_ns() - started)

    @property
    def source_bytes(self):
        with self._lock:
            self._check()
            return tuple(self._sizes)

    @property
    def regions(self):
        with self._lock:
            self._check()
            return tuple(self._segments)

    def bindings(self, refs):
        with self._lock:
            self._check()
            return tuple(self._live[r] for r in refs)

    def spans(self, requests):
        with self._lock:
            self._check()
            return _translate(self._live, requests)

    def _drop(self, refs):
        with self._lock:
            for ref in refs:
                self._borrowed[ref] -= 1
                if not self._borrowed[ref]:
                    del self._borrowed[ref]

    @contextmanager
    def window(self, refs):
        refs = tuple(dict.fromkeys(refs))
        with self._lock:
            self._check()
            if not refs or any(r not in self._live for r in refs):
                raise PermissionError("inactive READ window")
            indices = tuple(dict.fromkeys(self._live[r].index for r in refs))
            if len(indices) > 64:
                raise BufferError("use windows() for more than 64 READ segments")
            window = ReadWindow(self, refs, indices)
            self._borrowed.update(refs)
        try:
            yield window
        except DrainError:
            with self._lock:
                self._quarantine(window)
            raise
        finally:
            window._active = False
            self._drop(refs)

    def windows(self, refs):
        groups = []
        with self._lock:
            self._check()
            by_index = {}
            for ref in dict.fromkeys(refs):
                if ref not in self._live:
                    raise PermissionError("inactive READ object")
                by_index.setdefault(self._live[ref].index, []).append(ref)
            for i, group in enumerate(by_index.values()):
                if i % 64 == 0:
                    groups.append([])
                groups[-1].extend(group)
        return tuple(self.window(group) for group in groups)

    def retire(self, refs):
        with self._lock:
            self._check()
            refs = tuple(refs)
            if not refs or len(set(refs)) != len(refs) or any(r not in self._live for r in refs):
                raise PermissionError("unknown READ object")
            if any(self._borrowed[r] for r in refs):
                raise BufferError("drain READ sessions before retirement")
            spans, tickets = {}, []
            for ref in refs:
                binding = self._live.pop(ref)
                self._keys.remove(ref.key)
                self._used -= binding.size
                tickets.append(binding.generation)
                if self._overlap:
                    spans.setdefault(0, []).append((binding.region.base + binding.offset, binding.size))
                else:
                    spans.setdefault(binding.index, []).append((binding.offset, binding.size))
            self._remove_extents(spans)
            return tuple(tickets)

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._check()
            if self._borrowed:
                raise BufferError("READ sessions are still bound")
            self._release_segments(self._segments)
            self._sizes.clear()
            self._live.clear()
            self._keys.clear()
            self._ranges.clear()
            self._used = self._registered = 0
            self._closed = True
