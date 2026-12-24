"""Single-writer, request-private URMA append windows and persistent READ imports."""

from base64 import b64decode, b64encode
from collections import Counter, defaultdict, deque
import ctypes as C
from dataclasses import dataclass, field
from math import isfinite
from mmap import PAGESIZE
import os
from secrets import randbelow
from threading import Event, Lock
from time import monotonic, perf_counter_ns
from types import SimpleNamespace

from .host_cache_transport import pinned_bytes
from .multirail import PostRejected
from .ops import DrainError, _quarantined
from .rail_plan import WriteRequest, plan_writes
from .registered_transport import _confirm_release
from .urma_host_cache import (
    LANE, SOURCE_SLICE, _Segment, _WIRE, _binding_capsule, _functions, _pointer, _revoke,
)
from .urma_owner import (
    OwnerQueueStats, OwnerRegistration, OwnerWriteGroup, RegisteredWriteQueue, _Binding, _CQE, _Range,
)
from .urma_read_segments import NativeReadPoolExporter, _rails


def _limit(n, maximum=(1 << 63) - 1, minimum=1):
    if type(n) is not int or not minimum <= n <= maximum:
        raise ValueError(f"expected an integer in [{minimum}, {maximum}]")
    return n


def _buffer(storage):
    if hasattr(storage, "data_ptr"):
        pinned_bytes(storage)
        storage = storage.numpy()
    view = memoryview(storage).cast("B")
    if view.readonly or not view.nbytes:
        raise ValueError("expected a writable contiguous host buffer")
    return C.addressof(C.c_char.from_buffer(view)), view


def _capacity(n):
    return (_limit(n) + PAGESIZE - 1) // PAGESIZE * PAGESIZE


@dataclass(frozen=True, slots=True)
class AppendTicket:
    generation: int
    logical_bytes: int
    capacity: int
    rails: tuple
    write_descriptor: bytes = field(repr=False)
    read_descriptor: bytes = field(repr=False)

    def __post_init__(self):
        _limit(self.generation)
        if (_limit(self.capacity) != _capacity(self.logical_bytes) or self.rails != _rails(set(self.rails))
                or any(type(d) is not bytes or len(d) != len(self.rails) * _WIRE.size
                       for d in (self.read_descriptor, self.write_descriptor))):
            raise ValueError("invalid append ticket")
        base = _WIRE.unpack_from(self.write_descriptor)[3]
        if not base or base % PAGESIZE or base + self.capacity >= 1 << 64:
            raise ValueError("invalid append registration")
        for w, r in zip(_WIRE.iter_unpack(self.write_descriptor), _WIRE.iter_unpack(self.read_descriptor)):
            if (w[:2] != r[:2] or w[3:5] != r[3:5] or w[3:5] != (base, self.capacity)
                    or not w[-1] or not r[-1] or w[5] == r[5]):
                raise ValueError("inconsistent append regions")

    def to_dict(self):
        return dict(generation=self.generation, logical_bytes=self.logical_bytes, capacity=self.capacity,
                    rails=list(self.rails), write=b64encode(self.write_descriptor).decode("ascii"),
                    read=b64encode(self.read_descriptor).decode("ascii"))

    @classmethod
    def from_dict(cls, data):
        if (type(data) is not dict or set(data) != {"generation", "logical_bytes", "capacity", "rails", "write", "read"}
                or type(data["rails"]) is not list or not 1 <= len(data["rails"]) <= 256
                or any(type(data[k]) is not str or len(data[k]) != len(data["rails"]) * _WIRE.size * 4 // 3
                       for k in ("write", "read"))):
            raise ValueError("invalid append ticket encoding")
        return cls(data["generation"], data["logical_bytes"], data["capacity"], tuple(data["rails"]),
                   b64decode(data["write"], validate=True), b64decode(data["read"], validate=True))


class AppendWindow:
    """B owns the dedicated padded lease until A acknowledges drain and unimport."""

    def __init__(self, storage, *, contexts, write_library, generation, logical_bytes, sync_for_cpu=None):
        _limit(generation)
        if sync_for_cpu is not None and not callable(sync_for_cpu):
            raise TypeError("invalid host visibility callback")
        self._sync = sync_for_cpu
        address, view = _buffer(storage)
        if view.nbytes != _capacity(logical_bytes) or address % PAGESIZE:
            raise ValueError("expected one page-aligned dedicated append allocation with exact padding")
        self._lib = _functions(write_library)
        self._guard = SimpleNamespace(base=address, size=view.nbytes, storage=view)
        exporter = NativeReadPoolExporter(write_library, contexts=contexts)
        self._lock = Lock()
        self._handles = []
        self._unsafe = False
        self._region = exporter(address, view.nbytes, self._guard)
        try:
            descriptors = {}
            for context in exporter._contexts.values():
                if context in descriptors:
                    continue
                handle, wire = C.c_void_p(), _Segment()
                self._handles.append(handle)
                rc = self._lib.hso_urma_register_host_cache(
                    context, address, view.nbytes, 1 + randbelow(2**32-1), C.byref(wire), C.byref(handle))
                if rc:
                    raise OSError(f"URMA append registration failed ({rc})")
                descriptors[context] = _WIRE.pack(bytes(wire.eid), wire.uasid, wire.token_id,
                                                  wire.va, wire.length, wire.attr, wire.token)
            write_descriptor = b"".join(descriptors[ctx] for ctx in exporter._contexts.values())
            self.ticket = AppendTicket(generation, logical_bytes, view.nbytes, tuple(exporter._contexts),
                                       write_descriptor, self._region.descriptor)
            self.registered_bytes = len(descriptors) * view.nbytes + self._region.registered_bytes
        except BaseException:
            self.close()
            raise

    def acquire_visible(self, offset, size, *, timeout_s=30.0):
        """Call only after the peer confirms the WRITE visibility fence for this prefix."""
        with self._lock:
            if self._unsafe or self._region is None:
                raise DrainError("append window is unavailable")
            if _limit(offset, self.ticket.logical_bytes, 0) + _limit(size) > self.ticket.logical_bytes:
                raise ValueError("host visibility range exceeds append ticket")
            try:
                if self._sync is None:
                    self._lib.hso_urma_coherent_cpu_acquire()
                elif self._sync(self._guard.storage, offset, size, timeout_s=timeout_s) is not None:
                    raise DrainError("host DMA visibility unconfirmed")
            except BaseException as exc:
                self._unsafe = True
                _quarantined.append(self)
                raise DrainError("host DMA acquire failed") from exc

    def close(self):
        with self._lock:
            if self._unsafe:
                raise DrainError("unconfirmed append revocation")
            if self._region is None:
                return
            try:
                _revoke(self._handles, self._lib.hso_urma_unregister_host_cache, self)
                self._region.revoke_and_drain()
            except BaseException as exc:
                self._unsafe = True
                _quarantined.append(self)
                raise DrainError("append window revocation failed") from exc
            self._guard = self._region = self.ticket = None
            self.registered_bytes = 0


class AppendReadView:
    """A imports the same B allocation read-only. The caller gates reads by published length."""

    def __init__(self, ticket, importer, *, generation):
        if _limit(generation) != ticket.generation or _rails(importer.lanes) != ticket.rails:
            raise PermissionError("READ generation or rail mismatch")
        self._lock = Lock()
        self._uses = 0
        self._unsafe = False
        self.source_bytes = (ticket.logical_bytes,)
        self._region = importer(ticket.read_descriptor, ticket.capacity)
        self.regions = (SimpleNamespace(owner=importer, handles=self._region.handles, size=ticket.logical_bytes),)

    def pin(self):
        with self._lock:
            if self._region is None or self._unsafe:
                raise PermissionError("revoked READ view")
            self._uses += 1
        active = True

        def unpin():
            nonlocal active
            with self._lock:
                if active:
                    self._uses -= 1
                    active = False

        return unpin

    def close(self):
        with self._lock:
            if self._uses:
                raise BufferError("active READ session")
            if self._unsafe:
                raise DrainError("unconfirmed READ revocation")
            if self._region is not None:
                try:
                    self._region.revoke_and_drain()
                except BaseException:
                    self._unsafe = True
                    _quarantined.append(self)
                    raise
                self._region = None
                self.regions = ()


@dataclass(frozen=True, slots=True)
class WriteResult:
    nbytes: int
    wrs: int
    sges: int
    posts: int
    completions: int
    by_rail: dict
    inferred_cqes: int
    inferred_bytes: int
    timing: dict


class _NativeResult(C.Structure):
    _fields_ = [("post_ns", C.c_uint64), ("poll_ns", C.c_uint64), ("accepted", C.c_uint32),
                ("polls", C.c_uint32), ("completed", C.c_uint32), ("provider_status", C.c_int32),
                ("completion", _CQE)]


class _AppendWriter:
    def __init__(self, reg, source, *, write_library, generation, is_live, rails=None, max_wr_bytes=65536,
                 queue_depth=8, max_src_sge=1, post_chain=1, cq_batch=16, spin_polls=0,
                 stripe_threshold_bytes=65536, timeout_s=30.0, zero_length_write_cqe=False, native_single=None):
        if not getattr(write_library.hso_urma_post_chain, "argtypes", None):
            raise TypeError("initialize the URMA library with load_write_library")
        self._generation = _limit(generation)
        self._max_bytes = _limit(max_wr_bytes, 2**32 - 1)
        self._threshold = _limit(stripe_threshold_bytes)
        self._depth = _limit(queue_depth, 65536)
        self._max_sge = _limit(max_src_sge, 255)
        self._chain = _limit(post_chain, 32)
        self.logical_bytes = _limit(reg.destination_bytes)
        self._rails = _rails(reg.bindings) if rails is None else tuple(rails)
        if (set(self._rails) != set(reg.bindings) or len(self._rails) != len(_rails(reg.bindings))
                or not all(callable(f) for f in (reg.wait_activity, reg.confirm_drained, reg.release, is_live))
                or type(zero_length_write_cqe) is not bool or type(timeout_s) not in (int, float)
                or not isfinite(timeout_s) or timeout_s <= 0):
            raise ValueError("invalid append queue settings")
        if is_live(generation) is not True:
            raise PermissionError("expired append generation")
        self._timeout, self._implicit_length, self._live = timeout_s, zero_length_write_cqe, is_live
        self._lock, self._stop = Lock(), Event()
        self._unsafe = self._closed = False
        self._next, self._round, self._written = 1, 0, 0
        self._counts = Counter()
        self._moved = Counter()
        address, self._source = _buffer(source)
        queues = [RegisteredWriteQueue(write_library, name, reg.bindings[name], cq_batch=_limit(cq_batch, 64))
                  for name in self._rails]
        n = len(queues)
        check = write_library.hso_urma_validate_routed_bindings
        check.argtypes = [C.POINTER(C.POINTER(_Binding)), C.POINTER(_Range), C.POINTER(C.c_uint32),
                          C.c_uint32, C.c_uint32, C.c_uint64]
        bindings = (C.POINTER(_Binding) * n)(*(C.pointer(q._binding) for q in queues))
        extents = (_Range * n)(*((address, self._source.nbytes) for _ in queues))
        if check(bindings, extents, (C.c_uint32 * n)(*([1] * n)), n, n, self.logical_bytes):
            raise ValueError("unexpected source ring, window length or shared CQ")
        if native_single is None:
            mode = os.getenv("HISPARSE_APPEND_NATIVE_SINGLE", "0")
            if mode not in ("0", "1"):
                raise ValueError("expected HISPARSE_APPEND_NATIVE_SINGLE=0 or 1")
            native_single = mode == "1"
        if type(native_single) is not bool:
            raise TypeError("native_single must be boolean")
        self._single = None
        self._spins = _limit(spin_polls, 64, 0)
        self._fast_counts = Counter()
        if native_single:
            self._single = getattr(write_library, "hso_urma_append_one", None)
            if self._single is None:
                raise NotImplementedError("rebuild the URMA library for native single WRITE")
            self._single.argtypes = [C.POINTER(_Binding), C.c_uint64, C.c_uint64, C.c_uint64, C.c_uint64,
                                     C.c_uint32, C.POINTER(_NativeResult)]
            self._reply, self._bindings = _NativeResult(), bindings
        self._group = OwnerWriteGroup(queues, wait_activity=reg.wait_activity, confirm_visible=reg.confirm_drained,
                                      release=reg.release, post_chain=self._chain,
                                      poll_many=write_library.hso_urma_poll_many, spin_polls=self._spins,
                                      stats=OwnerQueueStats())

    @property
    def rails(self):
        return self._rails

    @property
    def written_bytes(self):
        return self._written

    def stats(self):
        with self._lock:
            queues = Counter(self._group.queue_stats())
            queues.update(self._fast_counts)
            return dict(queues, **self._counts, by_rail=dict(self._moved),
                        written_bytes=self._written)

    def _plan(self, spans):
        if not 1 <= len(spans) <= 4096:
            raise ValueError("expected 1..4096 append spans")
        end = self._written
        for source, destination, size in spans:
            if (_limit(destination, self.logical_bytes, 0) != end or _limit(size) > self.logical_bytes - end
                    or _limit(source, self._source.nbytes, 0) > self._source.nbytes - size):
                raise ValueError("append must extend the contiguous prefix within authorized bounds")
            end += size
        total = end - self._written
        if total > self._max_bytes * 65536:
            raise ValueError("append exceeds WR budget")
        rails = tuple(range(len(self._rails))) if total >= self._threshold else (self._round,)
        if len(rails) == 1 and len(spans) <= self._max_sge and total <= self._max_bytes:
            return (WriteRequest(rails[0], self._written, tuple((s, n) for s, _, n in spans), total),)
        requests = plan_writes(spans, source_bytes=self._source.nbytes, destination_bytes=self.logical_bytes,
                               rails=rails, max_wr_bytes=self._max_bytes, max_src_sge=self._max_sge)
        if len(requests) > 65536 or self._next + len(requests) > 1 << 64:
            raise ValueError("append exceeds WR budget")
        return requests

    def _authorized(self):
        return not self._stop.is_set() and self._live(self._generation) is True

    @staticmethod
    def _remaining(deadline):
        left = deadline - monotonic()
        if left <= 0:
            raise TimeoutError("append deadline expired")
        return left

    def _quarantine(self):
        self._unsafe = True
        self._stop.set()
        _quarantined.append(self)

    def write(self, spans, *, generation):
        with self._lock:
            if self._unsafe:
                raise DrainError("quarantined append session")
            if _limit(generation) != self._generation or not self._authorized():
                raise PermissionError("append grant unavailable")
            start = perf_counter_ns()
            requests = self._plan(tuple(tuple(row) for row in spans))
            timing = dict(plan_ns=perf_counter_ns() - start, post_ns=0, cq_wait_ns=0, cq_process_ns=0, visible_ns=0)
            try:
                result = self._transfer(requests, monotonic() + self._timeout, timing)
            except BaseException as exc:
                self._quarantine()
                raise DrainError("append acceptance, completion or visibility unknown") from exc
            if isinstance(result, BaseException):
                self._stop.set()
                raise result
            try:
                if not self._authorized():
                    raise PermissionError("append grant revoked")
            except BaseException:
                self._stop.set()
                raise
            self._written += result.nbytes
            self._round = (self._round + 1) % len(self._rails)
            self._counts.update(timing)
            self._counts.update(batches=1, inferred_cqes=result.inferred_cqes, inferred_bytes=result.inferred_bytes)
            self._moved.update(result.by_rail)
            return result

    def _transfer_one(self, wr, deadline, timing):
        if not self._authorized():
            return PermissionError("append grant revoked during submission")
        self._remaining(deadline)
        rail, binding = self._rails[wr.rail], self._bindings[wr.rail]
        number, reply = self._next, self._reply
        self._next += 1
        rc = self._single(binding, wr.src_sges[0][0], wr.dst_offset, wr.nbytes, number,
                          self._spins, C.byref(reply))
        timing.update(post_ns=reply.post_ns, cq_wait_ns=reply.poll_ns, native_single_calls=1,
                      native_single_hits=reply.completed, native_single_polls=reply.polls)
        self._fast_counts.update(post_calls=1, chain_calls=1, posted_wrs=reply.accepted, posted_sges=reply.accepted,
                                 poll_calls=reply.polls, empty_polls=reply.polls-reply.completed,
                                 completion_batches=reply.completed, completion_events=reply.completed)
        if rc < 0 or (rc == 2 and not reply.accepted):
            return PostRejected(f"append rejected on {rail} ({rc}, status={reply.provider_status})")
        if rc or reply.accepted != 1:
            raise DrainError(f"append outcome unknown on {rail} ({rc}, status={reply.provider_status})")
        if not reply.completed:
            start = perf_counter_ns()
            events = self._group.wait_completions(timeout_s=self._remaining(deadline))
            timing["cq_wait_ns"] += perf_counter_ns() - start
        start = perf_counter_ns()
        if reply.completed:
            cqe = reply.completion
            if not cqe.is_send_wr or cqe.local_id != binding.contents.local_jetty_id or cqe.wr_id != number or cqe.status:
                raise DrainError(f"unexpected inline append completion (status={cqe.status})")
            length = cqe.nbytes
        else:
            if len(events) != 1 or events[0].rail != rail or events[0].wr_id != number or events[0].status:
                raise DrainError("unexpected deferred append completion")
            length = events[0].completed_bytes
        if length != wr.nbytes and (length or not self._implicit_length):
            raise DrainError("unexpected append completion length")
        timing["cq_process_ns"] = perf_counter_ns() - start
        self._fence(deadline, timing)
        return WriteResult(wr.nbytes, 1, 1, 1, 1, {rail: wr.nbytes}, int(not length),
                           0 if length else wr.nbytes, timing)

    def _fence(self, deadline, timing):
        start = perf_counter_ns()
        if self._group.wait_visible(timeout_s=self._remaining(deadline)) is not None:
            raise DrainError("unconfirmed append visibility")
        self._remaining(deadline)
        timing["visible_ns"] = perf_counter_ns() - start

    def _transfer(self, requests, deadline, timing):
        if self._single is not None and len(requests) == 1 and len(requests[0].src_sges) == 1:
            return self._transfer_one(requests[0], deadline, timing)
        waiting = defaultdict(deque)
        for wr in requests:
            waiting[self._rails[wr.rail]].append(wr)
        pending, credits, moved = {}, Counter(), Counter()
        failure = None
        posts = completed = sges = inferred = inferred_bytes = 0
        while pending or (waiting and failure is None):
            for rail in tuple(waiting):
                queue = waiting[rail]
                while queue and credits[rail] < self._depth and failure is None:
                    if not self._authorized():
                        failure = PermissionError("append grant revoked during submission")
                        break
                    self._remaining(deadline)
                    batch, ranges = [], 0
                    while (queue and len(batch) < min(self._chain, self._depth - credits[rail])
                           and ranges + len(queue[0].src_sges) <= 256):
                        wr = queue.popleft()
                        pending[self._next] = wr
                        batch.append((rail, self._next, wr.src_sges, wr.dst_offset))
                        ranges += len(wr.src_sges)
                        self._next += 1
                    start = perf_counter_ns()
                    try:
                        accepted, reason = self._group.post_chain(batch)
                    except PostRejected as exc:
                        accepted, reason = 0, str(exc)
                    timing["post_ns"] += perf_counter_ns() - start
                    posts += 1
                    credits[rail] += accepted
                    if accepted < len(batch):
                        for _, number, _, _ in batch[accepted:]:
                            del pending[number]
                        failure = PostRejected(reason)
                if not queue:
                    del waiting[rail]
            if not pending:
                continue
            start = perf_counter_ns()
            events = self._group.wait_completions(timeout_s=self._remaining(deadline))
            received = perf_counter_ns()
            timing["cq_wait_ns"] += received - start
            for event in events:
                wr = pending.pop(event.wr_id, None)
                if not wr or event.status or event.rail != self._rails[wr.rail]:
                    raise DrainError(f"unexpected append completion (status={event.status})")
                if event.completed_bytes != wr.nbytes:
                    if event.completed_bytes or not self._implicit_length:
                        raise DrainError("unexpected append completion length")
                    inferred += 1
                    inferred_bytes += wr.nbytes
                completed += 1
                sges += len(wr.src_sges)
                moved[event.rail] += wr.nbytes
                credits[event.rail] -= 1
            timing["cq_process_ns"] += perf_counter_ns() - received
        if completed:
            self._fence(deadline, timing)
        return failure or WriteResult(sum(moved.values()), len(requests), sges, posts, completed, dict(moved),
                                      inferred, inferred_bytes, timing)

    def close(self):
        self._stop.set()
        with self._lock:
            if self._unsafe:
                raise DrainError("quarantined append session requires external drain and revocation")
            if not self._closed:
                try:
                    self._group.release()
                except BaseException as exc:
                    self._quarantine()
                    raise DrainError("append revocation failed") from exc
                self._closed = True
                self._source = self._bindings = None


def open_append_session(reg, source, **options):
    """Take ownership of an already authenticated OwnerRegistration, even on rejection."""
    try:
        return _AppendWriter(reg, source, **options)
    except BaseException:
        try:
            _confirm_release(reg.release)
        except BaseException as exc:
            _quarantined.append((reg, source))
            raise DrainError("invalid append registration could not be revoked") from exc
        raise


def bind_append_window(ticket, source, *, queues, write_library, generation, is_live, **options):
    """A imports the WRITE segment once. Takes ownership of the dedicated queue lease."""
    handles = []
    lib = write_library

    def release():
        nonlocal source, queues
        if handles:
            _revoke(handles, lib.hso_urma_release_host_slot, (queues, source, handles))
        try:
            _confirm_release(queues.release)
            source = queues = None
        except BaseException as exc:
            _quarantined.append((queues, source))
            raise DrainError("append queue release failed") from exc

    try:
        if (not isinstance(ticket, AppendTicket) or _limit(generation) != ticket.generation
                or is_live(generation) is not True or _rails(queues.lanes) != ticket.rails
                or (queues.source_slices is not None and _rails(queues.source_slices) != ticket.rails)):
            raise PermissionError("append ticket, generation or rail mismatch")
        address, view = _buffer(source)
        _functions(lib)
        bind = lib.hso_urma_bind_append_window
        bind.argtypes = [C.c_void_p, C.c_uint64, C.c_uint64, C.c_void_p, C.POINTER(_Segment),
                         C.c_uint64, C.POINTER(C.c_void_p)]
        bindings = {}
        for name, fields in zip(ticket.rails, _WIRE.iter_unpack(ticket.write_descriptor)):
            wire = _Segment((C.c_uint8 * 16).from_buffer_copy(fields[0]), *fields[1:])
            borrowed = _pointer(queues.source_slices[name], SOURCE_SLICE) if queues.source_slices else None
            handle = C.c_void_p()
            handles.append(handle)
            rc = bind(_pointer(queues.lanes[name], LANE), address, view.nbytes, borrowed,
                      C.byref(wire), ticket.logical_bytes, C.byref(handle))
            if rc:
                raise ValueError(f"append binding rejected ({rc})")
            bindings[name] = _binding_capsule(handle)
        reg = OwnerRegistration(bindings, ticket.logical_bytes, queues.wait_activity, queues.confirm_drained, release)
    except BaseException:
        release()
        raise
    return open_append_session(reg, view, write_library=lib, generation=generation, is_live=is_live, **options)
