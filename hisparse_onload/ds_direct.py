"""DataSystem admission and local READ issue. No owner process or per-miss SDK call."""

from collections import Counter, defaultdict
import ctypes
from dataclasses import dataclass
from mmap import PAGESIZE
import os
from secrets import randbelow, token_hex
from time import perf_counter_ns

from . import client_process
from .ops import DrainError
from .pull_transport import PullTransport
from .read_segments import ReadPoolImports, ReadSlice, _charge
from .urma_host_cache import _WIRE


@dataclass(frozen=True, slots=True, repr=False)
class _Lease:
    session: str
    key: str
    nbytes: int


@dataclass(frozen=True, slots=True, repr=False)
class _Grant(_Lease):
    ticket: int
    descriptor: bytes
    partition: bool
    prepared: bool


class DirectImports(ReadPoolImports):
    """One revocable segment per source, recycled independently of long-lived prefix pages."""

    def __init__(self, link, **limits):
        super().__init__(link.import_region, isolated=True, **limits)
        self._segments, self._sizes = {}, {}
        self._rails = link.rail_count
        self._process = client_process.epoch

    def _check(self):
        super()._check()
        if self._process is not client_process.epoch:
            raise DrainError("client READ imports belong to a different process")

    def _budget(self, refs):
        self._limit(refs)
        if len(refs) + len(self._segments) > self._max_segments:
            raise BufferError("client READ segment limit exceeded")
        if sum(_charge(r.size) for r in refs) * self._rails + self._registered > self._max_registered:
            raise BufferError("client READ registration limit exceeded")

    def preflight(self, refs):
        with self._lock:
            self._budget(refs)

    def install(self, grants, refs):
        started = perf_counter_ns()
        with self._lock:
            self._budget(refs)
            pending = []
            total = self._registered
            last = self._generation
            try:
                for grant, ref in zip(grants, refs, strict=True):
                    if (grant.key != ref.key or grant.nbytes != _charge(ref.size)
                            or not last < grant.ticket < 1 << 63):
                        raise PermissionError("invalid client READ binding")
                    last = grant.ticket
                    region = self._create(self._import, (grant.descriptor, grant.nbytes), grant.nbytes, pending, total)
                    if region.registered_bytes != self._rails * grant.nbytes:
                        raise ValueError("incorrect client READ registration charge")
                    total += region.registered_bytes
            except BaseException:
                if not self._unsafe:
                    self._release_segments(pending)
                raise
            for grant, ref, region in zip(grants, refs, pending):
                i = grant.ticket
                self._segments[i], self._sizes[i] = region, grant.nbytes
                self._live[ref] = ReadSlice(region, 0, ref.size, i, i)
                self._used += ref.size
                self._keys.add(ref.key)
            self._registered, self._generation = total, last
            self._counts.update(prepare_batches=1, imports=len(pending), import_ns=perf_counter_ns() - started)

    @property
    def source_bytes(self):
        with self._lock:
            self._check()
            return tuple(self._sizes.values())

    @property
    def regions(self):
        with self._lock:
            self._check()
            return tuple(self._segments.values())

    def retire(self, refs):
        with self._lock:
            self._check()
            refs = tuple(refs)
            if not refs or len(set(refs)) != len(refs) or any(r not in self._live for r in refs):
                raise PermissionError("unknown client READ grant")
            if any(self._borrowed[r] for r in refs):
                raise BufferError("client READ still in flight")
            tickets = []
            for ref in refs:
                b = self._live[ref]
                self._release(b.region, b.region.revoke_and_drain)
                self._registered -= b.region.registered_bytes
                self._used -= ref.size
                self._keys.remove(ref.key)
                del self._live[ref], self._segments[b.index], self._sizes[b.index]
                tickets.append(b.generation)
            return tuple(tickets)

    def close(self):
        with self._lock:
            self._check()
            if self._segments or self._borrowed:
                raise BufferError("client READ imports not drained")
            self._closed = True


class DirectControl:
    """Worker owns physical lifetime. A capability is never reused across epochs or reopened."""

    def __init__(self, reader, link, imports, *, batch_size=128, group_retire=True, read_source="any"):
        if (not callable(getattr(reader, "supports_direct_reads", None)) or reader.supports_direct_reads() is not True
                or not all(callable(getattr(reader, f, None)) for f in ("prepare_direct_reads", "release_direct_reads"))):
            raise NotImplementedError("DataSystem SDK lacks direct READ admission")
        if type(batch_size) is not int or not 1 <= batch_size <= 1024:
            raise ValueError("invalid client READ admission batch size")
        self._pid = os.getpid()
        self.reader, self.link, self.imports = reader, link, imports
        if type(group_retire) is not bool:
            raise ValueError("group_retire must be boolean")
        if read_source not in ("any", "partition", "snapshot"):
            raise ValueError("select any, partition or snapshot as direct READ source")
        self._read_source = read_source
        self._group_retire = group_retire
        self._issuing = None
        self._batch_size = batch_size
        self._generation = 0
        self._live = {}
        self._peer = None
        self._pending = {}
        self._counts = Counter(enabled=1, rails=link.rail_count)
        self.closed = False

    def _validate(self, row, ref, session):
        owner, epoch, token = row["owner"], row["epoch"], row["token"]
        version, size, rails = row["version"], row["size"], row["rails"]
        partition = row.get("read_partition", False)
        prepared = row.get("preregistered", False)
        if (type(partition) is not bool or type(prepared) is not bool or (prepared and not partition)
                or self._read_source not in ("any", "partition" if partition else "snapshot")):
            raise PermissionError("unexpected direct READ memory source")
        if (row["key"] != ref.key or type(size) is not int or size != ref.size
                or type(version) is not int or not 0 < version < 1 << 64
                or not all(type(s) is str and s for s in (owner, epoch, token))
                or len(rails) != self.link.rail_count):
            raise PermissionError("invalid DataSystem direct READ grant")
        if self._peer is not None and (owner, epoch) != self._peer:
            raise PermissionError("new owner or epoch requires a new client READ session")
        descriptor, expected = [], None
        for i, rail in enumerate(rails):
            wire = rail["segment"]
            eid, uasid, _, base, length, _, secret = _WIRE.unpack(wire)
            if (rail["index"] != i or (rail["eid"], rail["uasid"]) != (eid, uasid)
                    or not base or base % PAGESIZE or length != _charge(size) or not secret
                    or base + length >= 1 << 64 or i and expected != base):
                raise PermissionError("invalid DataSystem rail or physical extent")
            descriptor.append(wire)
            expected = base
        self.link.connect(rails)
        self._peer = owner, epoch
        self._generation += 1
        return _Grant(session, ref.key, length, self._generation, b"".join(descriptor), partition, prepared)

    def _release(self, groups):
        if os.getpid() != self._pid:
            raise DrainError("cannot revoke another process's leases")
        for session, keys in groups.items():
            if session == self._issuing:
                self._issuing = None
            started = perf_counter_ns()
            for attempt in range(2):
                self._counts["release_calls"] += 1
                try:
                    self.reader.release_direct_reads(keys, session, rails=self.link.rail_count)
                    break
                except (RuntimeError, TimeoutError):
                    if attempt:
                        raise
                    self._counts["release_retries"] += 1
            self._counts.update(released=len(keys), sdk_release_ns=perf_counter_ns() - started)

    @property
    def batch_size(self):
        return self._batch_size

    def prepare_scoped(self, items, *, batch_size=None):
        if self.closed or self._pending or os.getpid() != self._pid:
            raise PermissionError("client READ admission unavailable")
        limit = self._batch_size if batch_size is None else batch_size
        if type(limit) is not int or not 1 <= limit <= 1024:
            raise ValueError("invalid direct READ batch limit")
        refs = tuple(ref for _, ref in items)
        self.imports.preflight(refs)
        grants = []
        try:
            for start in range(0, len(refs), limit):
                batch = refs[start:start + limit]
                if self._issuing is None or not self._group_retire:
                    self._issuing = token_hex(16)
                    self._counts["sessions"] += 1
                session = self._issuing
                keys = [r.key for r in batch]
                self._pending.setdefault(session, []).extend(keys)
                started = perf_counter_ns()
                self._counts["prepare_calls"] += 1
                rows = self.reader.prepare_direct_reads(keys, self.link.rail_count, session)
                self._counts["sdk_prepare_ns"] += perf_counter_ns() - started
                grants.extend(self._validate(row, ref, session) for row, ref in zip(rows, batch, strict=True))
            self._live.update((g.ticket, _Lease(g.session, g.key, g.nbytes)) for g in grants)
            charge = sum(g.nbytes for g in grants) * self.link.rail_count
            logical = sum(r.size for r in refs)
            copied = sum(r.size for r, g in zip(refs, grants, strict=True) if not g.partition)
            self._counts.update(granted=len(grants), logical_bytes=logical, snapshot_bytes=copied,
                                partition_bytes=logical - copied, partition_grants=sum(g.partition for g in grants),
                                preregistered=sum(g.prepared for g in grants),
                                registered_bytes=charge, live_registered_bytes=charge)
            self._counts["peak_registered_bytes"] = max(self._counts["peak_registered_bytes"],
                                                        self._counts["live_registered_bytes"])
            self._pending.clear()
            return grants
        except BaseException:
            self._counts["prepare_errors"] += 1
            try:
                self._release(self._pending)
                self._pending.clear()
            except BaseException as exc:
                raise DrainError("unconfirmed admission rollback") from exc
            raise

    def retire(self, tickets):
        groups = defaultdict(list)
        for t in tickets:
            row = self._live[t]
            groups[row.session].append(row.key)
        self._release(groups)
        for t in tickets:
            self._counts["live_registered_bytes"] -= self._live.pop(t).nbytes * self.link.rail_count

    def cancel_prepare(self, manifest):
        if manifest is not None:
            if self.imports.stats()["quarantined"]:
                raise DrainError("partial local import not drained")
            self.retire([grant.ticket for grant in manifest])

    def direct_stats(self):
        return {"pull_ds_" + k: v for k, v in dict(self._counts, live=len(self._live),
                                                     pending=len(self._pending)).items()}

    def close(self):
        if not self.closed:
            if self._live or self._pending:
                raise BufferError("live DataSystem READ leases")
            self.link.shutdown()
            self.closed = True


class ClientLink:
    """Open local queues only after authenticating the first Worker response."""

    needs_admission = True

    def __init__(self, *, library, devices, queue=None, fill=False, init_urma=True, gpu=None):
        if (not isinstance(devices, dict) or not 1 <= len(devices) <= 4
                or type(fill) is not bool or type(init_urma) is not bool
                or not isinstance(library, str) or not library):
            raise ValueError("expected a native READ library and 1..4 UDMA devices")
        self.devices, self.rail_count = dict(devices), len(devices)
        self._process = client_process.epoch
        self._library = library
        self._queue = dict(max_wr_bytes=262144, queue_depth=16, max_dst_sge=1, post_chain=8,
                           cq_batch=16, batch_routing="contiguous", stripe_threshold_bytes=65536)
        if queue is not None:
            if not isinstance(queue, dict):
                raise TypeError("expected READ queue options")
            self._queue.update(queue)
        self._queue["native_default"] = True
        self._fill, self._init, self._gpu_opts = fill, init_urma, gpu
        self._generation = 1 + randbelow((1 << 63) - 1)
        self._gpu = self._lanes = self._binder = self._importer = None
        self._closed = False

    def check_live(self):
        if self._closed or self._process is not client_process.epoch:
            raise PermissionError("client READ queues are closed or inherited")
        if self._binder is not None:
            self._binder.check_live()

    def connect(self, rails):
        self.check_live()
        if self._lanes is not None:
            if not self._lanes.matches(rails):
                raise PermissionError("DataSystem READ endpoint changed")
            return
        from .client_lanes import ClientLanes
        from .pull_native import NativePullBinder
        from .urma_read_segments import NativeReadPoolImporter

        lib = ctypes.CDLL(self._library)
        mapping, fences = {}, {}
        try:
            if self._gpu_opts is not None:
                from .client_gpu import open_gpu
                gpu = self._gpu = open_gpu({k: v for k, v in self._gpu_opts.items() if k != "bar1_max_bytes"})
                mapping.update(map_bar1=gpu.map_bar1, bar1_max_bytes=self._gpu_opts["bar1_max_bytes"])
                fences.update(gpu_wait_reusable=gpu.wait_reusable, gpu_confirm_drained=gpu.confirm_drained)
            limits = {k: self._queue[k] for k in ("max_wr_bytes", "queue_depth", "max_dst_sge")}
            lanes = self._lanes = ClientLanes(lib, devices=self.devices, endpoints=rails, init_urma=self._init,
                                               fill=self._fill, **limits, **fences)
            self._importer = NativeReadPoolImporter(lib, lanes=lanes.lanes)
            self._binder = NativePullBinder(
                self._importer, generation=self._generation, is_live=self._is_live,
                wait_activity=lanes.wait_activity, wait_reusable=lanes.wait_reusable,
                confirm_drained=lanes.confirm_drained, fill_lanes=lanes.fill_lanes if self._fill else None,
                **mapping, **self._queue)
        except BaseException:
            self.shutdown()
            raise

    def _is_live(self, generation):
        return not self._closed and self._generation == generation and self._process is client_process.epoch

    def import_region(self, descriptor, size):
        self.check_live()
        return self._importer(descriptor, size)

    def __call__(self, view, target, *, kind, stream):
        self.check_live()
        return self._binder(view, target, kind=kind, stream=stream)

    def prepare_gpu(self, target, *, stream):
        self.check_live()
        if self._binder is None:
            raise PermissionError("admit READ sources before registering GPU slots")
        self._binder.prepare_gpu(target, stream=stream)

    def bar1_stats(self):
        return {} if self._binder is None else self._binder.bar1_stats()

    def close(self):
        if self._closed:
            return
        self.check_live()
        if self._binder is not None:
            self._binder.close()
        self._closed = True

    def shutdown(self):
        self.close()
        if self._lanes is not None:
            self._lanes.close()
            self._lanes = None
        if self._gpu is not None:
            self._gpu.close()
            self._gpu = None


def open_direct(reader, *, mode, options):
    if mode not in ("staged", "required") or options.pop("private_decode", True) is not True:
        raise ValueError("select staged or required client READ with scoped authorization")
    limits = options.pop("limits", None)
    if not isinstance(limits, dict) or set(limits) != {"max_bytes", "max_registered_bytes", "max_entries"}:
        raise ValueError("set client READ limits for payload, registration and entry count")
    batch = options.pop("batch_size", 128)
    capacity = options.pop("session_capacity", 4)
    group_retire = options.pop("group_retire", True)
    source = options.pop("read_source", "any")
    n = options.pop("staging_bytes", 0)
    if mode == "required":
        if n or not isinstance(options.get("gpu"), dict):
            raise ValueError("client GPU READ requires GPU mapping options and no staging")
    elif type(n) is not int or n <= 0 or n % PAGESIZE or "gpu" in options:
        raise ValueError("staged client READ requires page-aligned staging_bytes and no GPU mapping")
    link = ClientLink(**options)
    imports = DirectImports(link, max_segments=limits["max_entries"], **limits)
    control = DirectControl(reader, link, imports, batch_size=batch, group_retire=group_retire, read_source=source)
    slab = None
    if n:
        import torch
        storage = torch.empty(n + PAGESIZE - 1, dtype=torch.uint8, pin_memory=True)
        start = -storage.data_ptr() % PAGESIZE
        slab = storage.narrow(0, start, n)
    return PullTransport(control, imports, link, staging=slab, session_capacity=capacity)
