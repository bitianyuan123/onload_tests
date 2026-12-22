"""Lab-only staged reads over an exclusive URMA session and a bounded owner."""

from collections import Counter
from dataclasses import dataclass
from functools import cached_property
import json
import mmap
from pathlib import Path
import re
import socket
import struct
import sys
from threading import get_ident
from time import perf_counter_ns

import numpy as np

from . import lab_control as control
from .lab_fabric import COUNTERS, Endpoint, LOCAL, READ, WRITE, _Slice, _source_vector, options, pinned_slab
from .lab_pool import PoolExports, PoolImports, pool_settings
from .ops import DrainError, _quarantined

PITCH = 37440
_COUNTER_KEYS = frozenset(COUNTERS)
_ZERO_PAGE = bytes(PITCH)
_WRITE_WINDOW = struct.Struct("!cIIII")
_OWNER_PROFILE = frozenset(("binding_cache_limit", "binding_cache_hits", "binding_cache_misses",
                            "binding_cache_evictions", "binding_cache_invalidations", "lookup_ns", "validate_ns"))


def settings(cfg):
    pages = cfg.get("max_pages", 96)
    size = cfg.get("slab_bytes", 1 << 20)
    source = cfg.get("source", "borrow")
    if type(pages) is not int or not 1 <= pages <= 4096:
        raise ValueError("invalid owner page budget")
    if type(size) is not int or not 0 < size <= 1 << 30 or size % mmap.PAGESIZE:
        raise ValueError("invalid pinned host slab budget or alignment")
    if source not in ("borrow", "arena", "pool"):
        raise ValueError("source must be borrow, arena or pool")
    pool = pool_settings(cfg) if source == "pool" else {}
    split = cfg.get("pool_split_bindings", False)
    if type(split) is not bool or (split and pool.get("pool_chunk_bytes", 0) < PITCH):
        raise ValueError("split READ requires a pool chunk at least as large as a C4 object")
    entries = cfg.get("binding_cache_entries", 0)
    if type(entries) is not int or not 0 <= entries <= 16:
        raise ValueError("invalid local binding cache size")
    tp_type, compact = cfg.get("tp_type", "rtp"), cfg.get("compact_io", True)
    if tp_type not in ("rtp", "ctp") or type(compact) is not bool:
        raise ValueError("invalid endpoint transport or compact_io")
    version = 4 if split else (3 if pool else 2)
    return dict(version=version, source=source, max_pages=pages, slab_bytes=size, tp_type=tp_type,
                compact_io=compact, **pool, **options(cfg))


def _aligned(n):
    return (n + mmap.PAGESIZE - 1) // mmap.PAGESIZE * mmap.PAGESIZE


def _window(total, offset, capacity):
    if type(offset) is not int or not 0 <= offset < total:
        raise ValueError("invalid slab offset")
    if capacity is None:
        return total - offset
    if type(capacity) is not int or not 0 < capacity <= total - offset:
        raise ValueError("invalid slab capacity")
    return capacity


def _validate(sources, ranges, capacity, compact=False):
    if isinstance(ranges, np.ndarray) and (type(ranges) is not np.ndarray or ranges.ndim != 2
            or ranges.shape[1] != 4 or ranges.dtype != np.uint32 or not ranges.flags.c_contiguous):
        raise ValueError("expected contiguous uint32 range rows")
    if not 0 < len(ranges) <= control.MAX_RANGES or not 0 < len(sources) <= 4096:
        raise ValueError("invalid source or range count")
    if isinstance(ranges, np.ndarray):
        if compact:
            # All rows and per-source bounds are checked by hso_lab_transfer_compact before any post.
            size = int(ranges[-1, 2]) + int(ranges[-1, 3])
            if not 0 < size <= capacity:
                raise ValueError("invalid compact range size")
            return ranges, size
        ranges = ranges.tolist()
    pos = 0
    for i, off, dst, n in ranges:
        if (type(i) is not int or type(off) is not int or type(dst) is not int or type(n) is not int
                or not 0 <= i < len(sources) or not 0 < n <= capacity - pos
                or dst != pos or not 0 <= off <= sources[i].size - n):
            raise ValueError("invalid compact range or source bounds")
        pos += n
    return ranges, pos


def _write_request(sources, ranges, offset, capacity, windowed):
    if not windowed:
        return control.write_request([s.ticket for s in sources], ranges)
    header = _WRITE_WINDOW.pack(b"W", 0, len(sources), offset, capacity)
    tickets = (sources.ticket_bytes if isinstance(sources, _BoundSources)
               else np.asarray([s.ticket for s in sources], dtype=">u8").tobytes())
    return header + tickets + np.asarray(ranges, dtype=">u4").tobytes()


def _unpack_write(payload, total):
    if len(payload) < 5:
        raise ValueError("truncated WRITE header")
    if payload[1:5] != bytes(4):
        tickets, ranges = control.unpack_write(payload)
        return tickets, ranges, 0, total
    if len(payload) < _WRITE_WINDOW.size:
        raise ValueError("truncated WRITE window")
    _, _, n, offset, capacity = _WRITE_WINDOW.unpack_from(payload)
    _window(total, offset, capacity)
    start = _WRITE_WINDOW.size + n * 8
    count, tail = divmod(len(payload) - start, 16)
    if not 0 < n <= 4096 or not 0 < count <= control.MAX_RANGES or tail:
        raise ValueError("invalid WRITE window request")
    tickets = bytes(payload[_WRITE_WINDOW.size:start])
    rows = np.frombuffer(payload, ">u4", offset=start).astype(np.uint32).reshape(count, 4)
    return tickets, rows, offset, capacity


def _confirmed(stats, size):
    if (stats.keys() != _COUNTER_KEYS or any(type(n) is not int or n < 0 for n in stats.values())
            or stats["bytes"] != size or not stats["wr_count"] or stats["cqe_count"] != stats["wr_count"]):
        raise DrainError("partial or inconsistent URMA completion")


@dataclass
class Binding:
    ticket: int
    region: object
    offset: int
    size: int
    lease: object = None
    parts: tuple = ()

    def __post_init__(self):
        handle = getattr(self.region, "handle", None)
        self.native = _Slice(handle, self.offset, self.size) if handle else None
        if (handle and getattr(self.region, "imported", False)
                and getattr(getattr(self.region, "endpoint", None), "fast_bindings", False)):
            self.native = bytes(self.native)


class _BoundSources(tuple):
    @cached_property
    def pool_plan(self):
        return _pool_plan(self)

    @cached_property
    def native(self):
        return _source_vector(self)

    @cached_property
    def ticket_bytes(self):
        return np.asarray([b.ticket for b in self], dtype=">u8").tobytes()


def _pool_plan(sources):
    if not any(b.parts for b in sources):
        return None
    physical = list(sources)
    cuts = {}
    for idx, binding in enumerate(sources):
        if binding.parts:
            first, tail = binding.parts
            physical[idx] = first
            cuts[idx] = (first.size, len(physical))
            physical.append(tail)
    if len(physical) > 4096:
        raise BufferError("split pool plan exceeds physical source limit")
    bound = _BoundSources(physical)
    bound.tails = np.zeros(len(sources), dtype=np.uint32)
    for i, (_, tail) in cuts.items():
        bound.tails[i] = tail
    bound.tails.flags.writeable = False
    return bound, cuts


def _pool_ranges(plan, sources, ranges):
    physical, cuts = plan
    rows = ranges.tolist() if isinstance(ranges, np.ndarray) else ranges
    out = []
    for idx, off, dst, length in rows:
        if idx >= len(sources) or length <= 0 or off + length > sources[idx].size:
            raise ValueError("range exceeds logical pool binding")
        if idx in cuts:
            cut, tail = cuts[idx]
            if off >= cut:
                idx, off = tail, off - cut
            elif off + length > cut:
                head = cut - off
                out.append((idx, off, dst, head))
                idx, off, dst, length = tail, 0, dst + head, length - head
        out.append((idx, off, dst, length))
    if len(out) > control.MAX_RANGES:
        raise BufferError("split pool plan exceeds physical range limit")
    return physical, out


class _BindingCache:
    """Per-issuer MRU of complete ordered version sets. Ranges are always validated anew."""

    def __init__(self, cfg, *, fast=False):
        self.by_identity = {} if fast else None
        self.identity_batches = 0
        self.limit = cfg.get("binding_cache_entries", 0) if cfg.get("compact_io", True) else 0
        self.entries = []
        self.hits = self.misses = self.evictions = self.invalidations = 0

    def resolve(self, keys, table, *, owner=False):
        wire = owner and isinstance(keys, bytes)
        key = keys if wire else tuple(keys)
        if not 0 < len(key) <= (4096 * 8 if wire else 4096):
            raise ValueError("invalid number of source versions")
        for i, (prior, batch) in enumerate(self.entries):
            if prior == key:
                if i:
                    self.entries.insert(0, self.entries.pop(i))
                self.hits += 1
                return batch
        if wire:
            key_list = np.frombuffer(key, ">u8").tolist()
        else:
            key_list = key
        if self.by_identity is not None:
            # table owns these immutable ObjectRefs through retire, including equal but distinct lookup keys.
            index = self.by_identity
            try:
                values = [index[id(k)] for k in key_list]
            except KeyError:
                values = [table[k] for k in key_list]
            else:
                self.identity_batches += 1
        else:
            values = [table[k][0] for k in key_list] if owner else [table[k] for k in key_list]
        self.misses += 1
        if not self.limit:
            return values
        batch = _BoundSources(values)
        if len(self.entries) == self.limit:
            self.entries.pop()
            self.evictions += 1
        self.entries.insert(0, (key, batch))
        return batch

    def retire(self, binding):
        if self.by_identity is not None:
            self.by_identity.pop(getattr(binding, "identity", None), None)
        for i in range(len(self.entries) - 1, -1, -1):
            if any(b is binding for b in self.entries[i][1]):
                del self.entries[i]
                self.invalidations += 1


class Owner:
    """B retains immutable versions until the reader acknowledges local drain."""

    def __init__(self, cfg, store, endpoint, mode):
        self.config, self.store, self.endpoint = settings(cfg), store, endpoint
        if mode not in ("read", "write") or store.durable or store.integrity_mode != "standard":
            raise ValueError("Lab exports require volatile standard-integrity pages")
        self.read = mode == "read"
        self.pool = PoolExports(endpoint, self.config) if self.config["source"] == "pool" else None
        if self.pool and not self.read:
            raise ValueError("SHM pool export is READ-only")
        self.owner_id = cfg["owner_id"]
        self.sdk = sys.modules[type(store).__module__]
        self.pages, self.keys, self.sequence = {}, {}, 0
        self.batches = _BindingCache(cfg)
        self.slots = list(reversed(range(self.config["max_pages"])))
        self.destination = self.arena = self.memory = None
        self.closed = self.report_close = False
        self.lookup_ns = self.validate_ns = self.native_validate_ns = 0

    def start(self, hello):
        if hello["settings"] != self.config or hello["mode"] != ("read" if self.read else "write"):
            raise ValueError("Lab endpoint capabilities differ")
        self.report_close = not self.read and hello.get("owner_profile") == 1
        self.endpoint.connect(hello["peer"])
        if not self.read:
            self.destination = self.endpoint.imported(hello["destination"], self.config["slab_bytes"], WRITE)
        if self.config["source"] == "arena":
            self.memory = mmap.mmap(-1, _aligned(len(self.slots) * PITCH))
            self.arena = self.endpoint.register(self.memory, READ if self.read else LOCAL)
        response = dict(peer=self.endpoint.info, arena=self.arena.wire if self.arena else None)
        if self.report_close:
            response["owner_profile"] = 1
        return response

    def _open(self, records):
        if not 0 < len(records) <= len(self.slots):
            raise BufferError("owner export budget exceeded")
        items, keys = [], set()
        for source, record in records:
            scope = self.sdk._PrivateStore(self.store, source)
            ref = self.sdk.ObjectRef.from_dict(record)
            scope._check_ref(ref)
            if (ref.size != PITCH or ".m.data3." not in ref.key or ref.key in self.keys or ref.key in keys):
                raise ValueError("unsupported or duplicate immutable C4 object")
            keys.add(ref.key)
            items.append((scope, ref))
        location_start = perf_counter_ns()
        for start in range(0, len(items), 64):
            batch = [ref.key for _, ref in items[start:start+64]]
            locations = self.store._reader.get_object_locations(batch)
            if (len(locations) != len(batch)
                    or any(size != PITCH or set(ids) != {self.owner_id} for size, ids in locations)):
                raise ValueError("source must be exclusively resident on the declared owner")
        return items, location_start

    def prepare(self, records):
        begin = perf_counter_ns()
        items, location_start = self._open(records)
        checked = perf_counter_ns()
        leases = self.store.acquire_scoped_reads(items)
        acquired = perf_counter_ns()
        installed = []
        extra = {}
        copied = 0
        try:
            if self.pool:
                live = (binding for binding, _, _ in self.pages.values())
                mapped, extra = self.pool.install(leases, PITCH, live)
            for index, ((_, ref), lease) in enumerate(zip(items, leases, strict=True)):
                if not lease.view.readonly or lease.view.nbytes != PITCH:
                    raise ValueError("invalid immutable owner lease")
                slot = self.slots[-1]
                segment = None
                if self.pool:
                    segment, region, offset = mapped[index]
                    leases[index] = None
                elif self.arena:
                    offset = slot * PITCH
                    copy_started = perf_counter_ns()
                    self.memory[offset:offset+PITCH] = lease.view
                    copied += perf_counter_ns() - copy_started
                    region = self.arena
                else:
                    try:
                        region = self.endpoint.register(lease.view, READ if self.read else LOCAL)
                    except DrainError:
                        _quarantined.append(lease)
                        leases[index] = None
                        raise
                    segment = region.wire
                    offset = 0
                    leases[index] = None
                self.sequence += 1
                binding = Binding(self.sequence, region, offset, PITCH, None if self.arena else lease)
                self.pages[binding.ticket] = (binding, ref.key, self.slots.pop())
                self.keys[ref.key] = binding.ticket
                installed.append([binding.ticket, binding.offset, segment])
        except BaseException:
            for ticket, _, _ in reversed(installed):
                self.retire(ticket)
            raise
        finally:
            for lease in leases:
                if lease is not None:
                    lease.release()
        return dict(bindings=installed, owner_acquire_ns=acquired - begin,
                    owner_scope_ns=location_start - begin, owner_location_ns=checked - location_start,
                    owner_lease_ns=acquired - checked, owner_copy_ns=copied,
                    owner_install_ns=perf_counter_ns() - acquired,
                    source_copy_bytes=len(items) * PITCH if self.arena else 0, **extra)

    def retire(self, ticket):
        binding, key, slot = self.pages[ticket]
        self.batches.retire(binding)
        if binding.lease is not None:
            if not self.pool:
                binding.region.close()
            binding.lease.release()
        else:
            self.memory[binding.offset:binding.offset + PITCH] = _ZERO_PAGE
        del self.pages[ticket], self.keys[key]
        self.slots.append(slot)

    def write(self, payload):
        if self.read:
            raise PermissionError("WRITE on a READ session")
        started = perf_counter_ns()
        tickets, ranges, offset, capacity = _unpack_write(payload, self.destination.size)
        lookup = perf_counter_ns()
        sources = self.batches.resolve(tickets, self.pages, owner=True)
        resolved = perf_counter_ns()
        ranges, size = _validate(sources, ranges, capacity, getattr(self.endpoint, "compact", False))
        unpacked = perf_counter_ns()
        self.lookup_ns += resolved - lookup
        self.validate_ns += unpacked - resolved
        stats = self.endpoint.transfer(False, sources, self.destination, ranges, offset=offset, capacity=capacity)
        if getattr(self.endpoint, "validation", None) is not None:
            self.native_validate_ns += self.endpoint.validation.value
        stats["write_unpack_ns"] = unpacked - started
        _confirmed(stats, size)
        return stats

    def close(self):
        if self.closed:
            return
        if self.pool:
            self.pool.close()
        for ticket in tuple(self.pages):
            self.retire(ticket)
        if self.destination:
            self.destination.close()
        if self.arena:
            self.arena.close()
            self.memory.close()
        self.endpoint.close()
        self.closed = True

    def dispatch(self, payload):
        if self.closed:
            raise RuntimeError("owner session closed")
        if payload[:1] == b"W":
            return self.write(payload)
        msg = json.loads(payload)
        if msg["op"] == "prepare":
            return self.prepare(msg["records"])
        if msg["op"] == "retire":
            self.retire(msg["ticket"])
            return {}
        if msg["op"] != "close":
            raise ValueError("unsupported control command")
        response = dict(closed=True)
        if self.report_close:
            response["owner_profile"] = dict(binding_cache_limit=self.batches.limit,
                                             binding_cache_hits=self.batches.hits,
                                             binding_cache_misses=self.batches.misses,
                                             binding_cache_evictions=self.batches.evictions,
                                             binding_cache_invalidations=self.batches.invalidations,
                                             lookup_ns=self.lookup_ns, validate_ns=self.validate_ns)
            if getattr(self.endpoint, "validation", None) is not None:
                response["owner_profile"]["native_validate_ns"] = self.native_validate_ns
        self.close()
        response["remaining"] = self.store.window_used
        return response


def _namespace(value):
    if not isinstance(value, str) or not re.fullmatch(r"lab-[0-9a-f]{32}", value):
        raise ValueError("invalid Lab namespace")
    return value


def serve_session(sock, cfg, make_store, endpoint_factory=Endpoint):
    hello = json.loads(control.receive(sock, 1))
    if hello["settings"] != settings(cfg) or hello["mode"] not in ("read", "write"):
        raise ValueError("inconsistent endpoint settings")
    if hello["mode"] != "read" and hello["settings"]["source"] == "pool":
        raise PermissionError("SHM pool session requires READ")
    store = make_store(_namespace(hello["namespace"]))
    owner = Owner(cfg, store, endpoint_factory(cfg), hello["mode"])
    sequence = 1
    try:
        try:
            reply = owner.start(hello)
        except (ValueError, OSError, BufferError, PermissionError) as exc:
            owner.close()
            control.send(sock, sequence, control.encode({"error": type(exc).__name__}))
            return
        control.send(sock, sequence, control.encode(reply))
        while not owner.closed:
            sequence += 1
            payload = control.receive(sock, sequence)
            try:
                response = owner.dispatch(payload)
            except (ValueError, KeyError, PermissionError, BufferError, OSError) as exc:
                response = {"error": type(exc).__name__}
                if isinstance(exc, OSError) and type(exc.errno) is int:
                    response["errno"] = exc.errno
                    print(f"OWNER_ERROR errno={exc.errno}", file=sys.stderr, flush=True)
            control.send(sock, sequence, control.encode(response))
    except BaseException as exc:
        if not owner.closed:
            _quarantined.append(owner)
            raise DrainError("owner lost peer before confirmed release") from exc
        raise


class DirectSession:
    """One issuing thread, up to two disjoint slots. Release each after its GPU event."""

    def __init__(self, cfg, namespace, mode, channel, endpoint, slab):
        self.config, self.endpoint, self.channel = settings(cfg), endpoint, channel
        self.thread = get_ident()
        self.table, self.slab, self.arena = {}, slab, None
        self.batches = _BindingCache(cfg, fast=mode == "read" and getattr(endpoint, "fast_bindings", False))
        self.counts = Counter(transfers=0, bytes=0, wr_count=0, cqe_count=0, control_calls=0,
                              write_requests=0, prepare_calls=0, metadata_hits=0, transfer_ns=0,
                              registrations=0, retire_calls=0, source_copy_bytes=0)
        self.read = mode == "read"
        self.active = {}
        self.closed = self.fault = self.report_close = False
        self.destination = None
        self.pool = PoolImports(endpoint, self.config) if self.config["source"] == "pool" else None
        if self.pool:
            self.counts.update(pool_registered_bytes=0, pool_hits=0, pool_register_ns=0,
                               pool_resolve_ns=0, pool_import_ns=0, imports=0, owner_registrations=0)
            if self.pool.split:
                self.counts.update(pool_split_pages=0, pool_split_transfers=0, pool_split_ranges=0,
                                   pool_reused_bindings=0, pool_plan_ns=0, pool_native_plans=0,
                                   pool_native_plan_ns=0)
        try:
            if mode not in ("read", "write") or (self.pool and not self.read):
                raise ValueError("invalid transfer mode or non-READ pool request")
            namespace = _namespace(namespace)
            self.destination = endpoint.register(slab, LOCAL if self.read else WRITE)
            if self.destination.size != self.config["slab_bytes"]:
                raise ValueError("wrong DMA slab size")
            self.counts["registrations"] += 1
            hello = dict(settings=self.config, namespace=namespace, mode=mode, owner_profile=int(not self.read),
                         peer=endpoint.info, destination=self.destination.wire)
            try:
                reply = self._request(control.encode(hello))
            except control.Rejected:
                self.destination.close()
                endpoint.close()
                self.closed = True
                raise
            self.report_close = not self.read and reply.get("owner_profile") == 1
            self.config = dict(self.config, binding_cache_entries=self.batches.limit)
            endpoint.connect(reply["peer"])
            if self.read and self.config["source"] == "arena":
                self.arena = endpoint.imported(reply["arena"], _aligned(PITCH * self.config["max_pages"]), READ)
                self.counts["imports"] += 1
        except BaseException:
            if self.closed:
                raise
            if not self.fault and self.counts["control_calls"]:
                self.close()
            elif not self.fault:
                if self.destination:
                    self.destination.close()
                endpoint.close()
            raise

    def _poison(self):
        if not self.fault:
            self.fault = True
            _quarantined.append(self)

    def _request(self, data):
        start = perf_counter_ns()
        self.counts.update(control_calls=1, control_sent_bytes=len(data))
        try:
            return self.channel.exchange(data)
        except control.Rejected:
            raise
        except BaseException as exc:
            self._poison()
            raise DrainError("Lab control acknowledgement lost") from exc
        finally:
            self.counts["control_ns"] += perf_counter_ns() - start

    def _idle(self, *, allow_active=False):
        if self.thread != get_ident():
            raise RuntimeError("URMA session requires a single issuer")
        if self.closed or self.fault or (self.active and not allow_active):
            raise DrainError("Lab session closed, quarantined or awaiting GPU completion")

    def detach_read_issuer(self):
        self._idle()
        if not self.read:
            raise ValueError("miss queue requires a READ session")
        self.thread = None

    def prepare(self, pages):
        self._idle()
        additions = {ref: scope for scope, ref in pages if ref not in self.table}
        if not additions:
            return
        if len(self.table) + len(additions) > self.config["max_pages"]:
            raise BufferError("Lab replica capacity exceeded")
        records = [[scope, ref.to_dict()] for ref, scope in additions.items()]
        payload = control.encode(dict(op="prepare", records=records))
        begin = perf_counter_ns()
        response = self._request(payload)
        received = perf_counter_ns()
        if self.pool:
            try:
                bound = self.pool.install(response, additions, self.table.values(), self.counts, Binding)
            except DrainError:
                self._poison()
                raise
            except BaseException:
                self.close()
                raise
            self.table.update(bound)
        else:
            self._install_sources(response, additions)
        if self.batches.by_identity is not None:
            for ref in additions:
                binding = self.table[ref]
                binding.identity = id(ref)
                self.batches.by_identity[binding.identity] = binding
        self.counts.update(prepare_calls=1, prepared_pages=len(additions), prepare_rpc_ns=received-begin,
                           install_ns=perf_counter_ns()-received)
        for name in ("owner_acquire_ns", "owner_install_ns", "source_copy_bytes"):
            self.counts[name] += response[name]
        for name in ("owner_scope_ns", "owner_location_ns", "owner_lease_ns", "owner_copy_ns"):
            if name in response:
                self.counts[name] += response[name]
        if not self.pool:
            self.counts["owner_registrations"] = (1 if self.config["source"] == "arena"
                                                  else self.counts["prepared_pages"])

    def _install_sources(self, response, additions):
        bindings = response["bindings"]
        used = {b.ticket for b in self.table.values()}
        offsets = {b.offset for b in self.table.values()}
        if len(bindings) != len(additions):
            raise ValueError("incomplete owner binding list")
        for ref, (ticket, offset, wire) in zip(additions, bindings):
            if (type(ticket) is not int or not 0 < ticket < 2**64 or ticket in used
                    or type(offset) is not int or ref.size != PITCH
                    or (self.config["source"] == "borrow" and offset)
                    or (self.config["source"] == "arena" and (offset in offsets or offset % PITCH
                        or not 0 <= offset < self.config["max_pages"] * PITCH))):
                raise ValueError("invalid or repeated source binding")
            used.add(ticket)
            offsets.add(offset)
            region = self.arena
            if self.read and not region:
                region = self.endpoint.imported(wire, ref.size, READ)
                self.counts["imports"] += 1
            self.table[ref] = Binding(ticket, region, offset, ref.size)

    def _capacity(self, offset, capacity):
        self._idle(allow_active=True)
        capacity = _window(self.destination.size, offset, capacity)
        if len(self.active) >= 2 or any(offset < end and base < offset + capacity
                                        for base, end in self.active.items()):
            raise DrainError("destination reserved by an unfinished GPU consumer")
        return capacity

    def reserve_buffer(self, offset, capacity):
        self.active[offset] = offset + self._capacity(offset, capacity)

    def transfer(self, refs, ranges, *, offset=0, capacity=None):
        started = perf_counter_ns()
        capacity = self._capacity(offset, capacity)
        lookup = perf_counter_ns()
        sources = self.batches.resolve(refs, self.table)
        resolved = perf_counter_ns()
        compact = getattr(self.endpoint, "compact", False)
        ranges, size = _validate(sources, ranges, capacity, compact)
        logical_count = len(sources)
        plan = None
        if self.pool and self.pool.split:
            start = perf_counter_ns()
            plan = sources.pool_plan if isinstance(sources, _BoundSources) else _pool_plan(sources)
            if plan:
                logical_ranges = len(ranges)
                native_split = getattr(self.endpoint, "split", None)
                if native_split is not None:
                    sources = plan[0]
                else:
                    sources, ranges = _pool_ranges(plan, sources, ranges)
            self.counts["pool_plan_ns"] += perf_counter_ns() - start
        self.counts["validate_ns"] += (lookup - started) + (perf_counter_ns() - resolved)
        self.counts["metadata_hits"] += logical_count
        self.counts["lookup_ns"] += resolved - lookup
        try:
            if self.read:
                stats = self.endpoint.transfer(True, sources, self.destination, ranges, offset=offset,
                                               capacity=capacity)
                if getattr(self.endpoint, "validation", None) is not None:
                    self.counts["native_validate_ns"] += self.endpoint.validation.value
            else:
                self.counts["write_requests"] += 1
                encode = perf_counter_ns()
                payload = _write_request(sources, ranges, offset, capacity, compact or capacity != self.destination.size)
                rpc = perf_counter_ns()
                stats = self._request(payload)
                self.counts["write_encode_ns"] += rpc - encode
                self.counts["write_rpc_ns"] += perf_counter_ns() - rpc
            _confirmed(stats, size)
            self.endpoint.visible()
        except (control.Rejected, OSError):
            raise
        except BaseException:
            self._poison()
            raise
        self.active[offset] = offset + capacity
        self.counts["peak_slots"] = max(len(self.active), self.counts["peak_slots"])
        self.counts["peak_inflight"] = max(stats.pop("peak_inflight"), self.counts["peak_inflight"])
        self.counts.update(stats)
        if plan:
            extra = len(ranges) - logical_ranges
            if native_split is not None:
                extra = native_split.extra_rows
                self.counts.update(pool_native_plans=1, pool_native_plan_ns=native_split.plan_ns)
            self.counts.update(pool_split_transfers=1, pool_split_ranges=extra)
        self.counts.update(transfers=1, transfer_ns=perf_counter_ns() - started)
        return self.slab[offset:offset + size]

    def release_buffer(self, offset=0):
        if type(offset) is not int or offset not in self.active or self.thread != get_ident():
            raise RuntimeError("no consumable buffer at this offset on this thread")
        del self.active[offset]

    def _drop(self, binding):
        if not self.pool and binding.region and binding.region is not self.arena:
            binding.region.close()

    def retire(self, ref):
        self._idle()
        binding = self.table[ref]
        self.batches.retire(binding)
        try:
            self._drop(binding)
            self._request(control.encode(dict(op="retire", ticket=binding.ticket)))
        except BaseException:
            self._poison()
            raise
        del self.table[ref]
        self.counts["retire_calls"] += 1

    def close(self):
        if self.closed:
            return
        self._idle()
        try:
            self.batches.entries.clear()
            if self.batches.by_identity is not None:
                self.batches.by_identity.clear()
            for binding in self.table.values():
                self._drop(binding)
            if self.arena:
                self.arena.close()
            if self.pool:
                self.pool.close()
            response = self._request(control.encode(dict(op="close")))
            if self.report_close:
                profile = response.pop("owner_profile", None)
                if (type(profile) is not dict or profile.keys() - {"native_validate_ns"} != _OWNER_PROFILE
                        or any(type(v) is not int or v < 0 for v in profile.values())):
                    raise DrainError("invalid owner profile")
                self.counts.update({"owner_" + k: v for k, v in profile.items()})
            if response != dict(closed=True, remaining=0):
                raise DrainError("owner retained source bytes")
            self.table.clear()
            self.destination.close()
            self.endpoint.close()
            self.slab = None
            self.closed = True
        except BaseException:
            self._poison()
            raise
        finally:
            self.channel.close()

    def stats(self):
        counts = self.counts if self.thread == get_ident() else self.counts.copy()
        arena = self.config["source"] == "arena"
        return dict(direct_entries=len(self.table), direct_closed=int(self.closed),
                    direct_pool_live_bytes=self.pool.size if self.pool else 0,
                    direct_fast_bindings=int(self.batches.by_identity is not None),
                    direct_fast_read_calls=getattr(self.endpoint, "fast_reads", 0),
                    direct_borrowed_plan_calls=getattr(self.endpoint, "borrowed_plans", 0),
                    direct_identity_batches=self.batches.identity_batches,
                    direct_binding_cache_limit=self.batches.limit,
                    direct_binding_cache_entries=len(self.batches.entries),
                    direct_binding_cache_hits=self.batches.hits, direct_binding_cache_misses=self.batches.misses,
                    direct_binding_cache_evictions=self.batches.evictions,
                    direct_binding_cache_invalidations=self.batches.invalidations,
                    direct_owner_lease_used_bytes=0 if arena else len(self.table) * PITCH,
                    direct_arena_capacity_bytes=_aligned(self.config["max_pages"] * PITCH) if arena else 0,
                    direct_slab_capacity_bytes=self.config["slab_bytes"],
                    **getattr(self.endpoint, "bonding_stats", {}),
                    **{"direct_" + name: value for name, value in counts.items()})


def open_direct(path, store, mode):
    cfg = json.loads(Path(path).read_text())
    if store.integrity_mode != "standard" or store.durable or mode not in ("read", "write"):
        raise ValueError("Lab direct replay requires volatile standard-integrity pages")
    if cfg.get("source") == "pool" and mode != "read":
        raise ValueError("SHM pool mode requires READ")
    ns = _namespace(store._lab_namespace)
    slab = pinned_slab(settings(cfg)["slab_bytes"])
    with socket.create_connection((cfg["host"], cfg["port"]), timeout=10) as raw:
        sock = control.secure(raw, cfg, server=False)
    try:
        return DirectSession(cfg, ns, mode, control.Channel(sock), Endpoint(cfg), slab)
    except BaseException:
        sock.close()
        raise
