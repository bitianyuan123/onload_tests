"""Pool-process data plane for a transport service with registered allocation handles."""

import ctypes as C
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from operator import index
from threading import Lock
from time import monotonic

import numpy as np

from .multirail import Completion, PostRejected
from .ops import DrainError, _quarantined
from .registered_transport import DataSystemPoolEndpoint, _confirm_release


class _Binding(C.Structure):
    _fields_ = [("lane", C.c_void_p), ("source", C.c_void_p), ("destination", C.c_void_p),
                ("local_jetty_id", C.c_uint32)]


class _Range(C.Structure):
    _fields_ = [("offset", C.c_uint64), ("length", C.c_uint64)]


class _CQE(C.Structure):
    _fields_ = [("wr_id", C.c_uint64), ("local_id", C.c_uint32), ("status", C.c_uint32),
                ("nbytes", C.c_uint32), ("is_send_wr", C.c_uint32)]


class _Write(C.Structure):
    _fields_ = [("wr_id", C.c_uint64), ("dst_offset", C.c_uint64), ("count", C.c_uint32)]


class _PollQueue(C.Structure):
    _fields_ = [("lane", C.c_void_p), ("events", C.POINTER(_CQE)), ("count", C.c_uint32)]


class OwnerQueueStats:
    """Optional process counters merged once per cleanly released owner group."""

    def __init__(self):
        self._lock = Lock()
        self._totals = Counter(dict.fromkeys((
            "groups", "post_calls", "chain_calls", "posted_wrs", "posted_sges", "poll_calls",
            "empty_polls", "completion_batches", "completion_events", "activity_waits"), 0))

    def _merge(self, counters):
        with self._lock:
            self._totals.update(counters)

    def snapshot(self):
        with self._lock:
            return dict(self._totals)


def _uint64(value):
    if isinstance(value, bool):
        raise PostRejected("expected integer byte range or WR identifier")
    try:
        value = index(value)
    except TypeError as exc:
        raise PostRejected("expected integer byte range or WR identifier") from exc
    if not 0 <= value < 1 << 64:
        raise PostRejected("byte range or WR identifier exceeds uint64")
    return value


def load_write_library(path):
    lib = C.CDLL(str(path))
    lib.hso_urma_post_write.argtypes = [
        C.c_void_p, C.c_void_p, C.c_void_p, C.c_uint64, C.POINTER(_Range),
        C.c_uint32, C.c_uint64, C.POINTER(C.c_int),
    ]
    lib.hso_urma_post_write.restype = C.c_int
    lib.hso_urma_poll.argtypes = [C.c_void_p, C.POINTER(_CQE), C.c_uint32]
    lib.hso_urma_poll.restype = C.c_int
    if hasattr(lib, "hso_urma_post_chain"):
        lib.hso_urma_post_chain.argtypes = [
            C.c_void_p, C.c_void_p, C.c_void_p, C.POINTER(_Write), C.c_uint32, C.POINTER(_Range),
            C.c_uint32, C.POINTER(C.c_uint32), C.POINTER(C.c_int),
        ]
        lib.hso_urma_post_chain.restype = C.c_int
    if hasattr(lib, "hso_urma_poll_many"):
        lib.hso_urma_poll_many.argtypes = [C.POINTER(_PollQueue), C.c_uint32, C.c_uint32, C.c_uint32,
                                            C.POINTER(C.c_uint32)]
        lib.hso_urma_poll_many.restype = C.c_int
    return lib


def _binding_from_capsule(capsule):
    get_pointer = C.pythonapi.PyCapsule_GetPointer
    get_pointer.argtypes = [C.py_object, C.c_char_p]
    get_pointer.restype = C.c_void_p
    pointer = get_pointer(capsule, b"hisparse_onload.urma_binding.v1")
    return C.cast(pointer, C.POINTER(_Binding)).contents


class RegisteredWriteQueue:
    """Own a bound connection and its exclusive JFC on the authenticated source host."""

    def __init__(self, library, name, capsule, *, cq_batch=16):
        self._capsule = capsule
        self._binding = _binding_from_capsule(capsule)
        self._library = library
        self.name = name
        self._events = (_CQE * cq_batch)()

    def post(self, wr_id, src_sges, dst_offset):
        binding = self._binding
        try:
            if not 0 < len(src_sges) <= 255:
                raise PostRejected("invalid source SGE count")
            ranges = (_Range * len(src_sges))(*(
                _Range(_uint64(offset), _uint64(length)) for offset, length in src_sges
            ))
        except (TypeError, ValueError) as exc:
            raise PostRejected("expected an array of source offset and length pairs") from exc
        status = C.c_int()
        rc = self._library.hso_urma_post_write(
            binding.lane, binding.source, binding.destination, _uint64(dst_offset),
            ranges, len(ranges), _uint64(wr_id), C.byref(status),
        )
        if rc < 0:
            raise PostRejected(f"URMA write validation failed on {self.name}: {rc}")
        if rc:
            raise DrainError(f"URMA acceptance unknown on {self.name}: {status.value}")

    def post_chain(self, writes):
        try:
            count = len(writes)
            n_ranges = sum(len(sges) for _, _, sges, _ in writes)
            if not 0 < count <= 32 or not count <= n_ranges <= 256:
                raise PostRejected("invalid URMA chain size")
            descriptors = (_Write * count)(*(
                (_uint64(wr_id), _uint64(dst), len(sges)) for _, wr_id, sges, dst in writes
            ))
            ranges = (_Range * n_ranges)(*(
                (_uint64(off), _uint64(n)) for _, _, sges, _ in writes for off, n in sges
            ))
        except (TypeError, ValueError) as exc:
            raise PostRejected("invalid URMA write chain") from exc
        return self._submit_chain(self._library.hso_urma_post_chain, self._binding.source, descriptors, ranges)

    def _submit_chain(self, post, source, descriptors, ranges):
        count = len(descriptors)
        accepted, status = C.c_uint32(), C.c_int()
        rc = post(self._binding.lane, source, self._binding.destination, descriptors, count, ranges, len(ranges),
                  C.byref(accepted), C.byref(status))
        if rc < 0:
            raise PostRejected(f"URMA chain validation failed on {self.name}: {rc}")
        if rc == 2 and accepted.value < count:
            return accepted.value, f"URMA rejected a chain suffix on {self.name}: {status.value}"
        if rc or accepted.value != count:
            raise DrainError(f"URMA chain acceptance unknown on {self.name}: {status.value}")
        return count, None

    def poll(self):
        count = self._library.hso_urma_poll(self._binding.lane, self._events, len(self._events))
        return self.events(count)

    def events(self, count):
        if not 0 <= count <= len(self._events):
            raise DrainError(f"URMA completion queue failed on {self.name}: {count}")
        result = []
        for event in self._events[:count]:
            if not event.is_send_wr or event.local_id != self._binding.local_jetty_id:
                raise DrainError(f"unexpected record in the dedicated write queue on {self.name}")
            result.append(Completion(event.wr_id, self.name, event.nbytes, status=event.status))
        return result


class _VectorBindings:
    def _set_bindings(self, capsules):
        if not isinstance(capsules, (tuple, list)) or not 1 <= len(capsules) <= 64:
            raise ValueError("expected 1..64 registered source slices")
        self._capsules = tuple(capsules)
        self.bindings = tuple(map(_binding_from_capsule, self._capsules))
        first = self.bindings[0]
        if any(b.lane != first.lane or b.destination != first.destination or
               b.local_jetty_id != first.local_jetty_id for b in self.bindings):
            raise ValueError("all sources must share the exact queue and destination grant")


class RegisteredVectorQueue(_VectorBindings, RegisteredWriteQueue):
    def __init__(self, library, name, capsules, *, cq_batch):
        self._set_bindings(capsules)
        super().__init__(library, name, self._capsules[0], cq_batch=cq_batch)

    def post(self, wr_id, src_sges, dst_offset):
        _, rejection = self.post_chain(((self.name, wr_id, src_sges, dst_offset),))
        if rejection is not None:
            raise PostRejected(rejection)

    def post_chain(self, writes):
        try:
            if not 1 <= len(writes) <= 32:
                raise PostRejected("invalid vector WRITE list")
            descriptors = (_Write * len(writes))()
            pointers, local = [], []
            for i, (rail, number, sges, dst) in enumerate(writes):
                if rail != self.name or not 1 <= len(sges) <= 255 or len(local) + len(sges) > 256:
                    raise PostRejected("invalid vector WRITE rail or SGE count")
                descriptors[i] = (_uint64(number), _uint64(dst), len(sges))
                for (source, offset), length in sges:
                    if type(source) is not int or not 0 <= source < len(self.bindings):
                        raise PostRejected("source outside the authorized batch")
                    pointers.append(self.bindings[source].source)
                    local.append((_uint64(offset), _uint64(length)))
            slices = (C.c_void_p * len(pointers))(*pointers)
            ranges = (_Range * len(local))(*local)
        except (TypeError, ValueError) as exc:
            raise PostRejected("invalid vector WRITE descriptor") from exc
        return self._submit_chain(self._library.hso_urma_post_vector_chain, slices, descriptors, ranges)


@dataclass(frozen=True)
class OwnerRegistration:
    """Returned by the B-side registrar after verifying the destination grant."""

    bindings: Mapping[str, object]
    destination_bytes: int
    wait_activity: Callable
    confirm_drained: Callable
    release: Callable


def open_registered_pool_endpoint(limits, *, resolve_object, register_slices, write_library,
                                  post_chain=1, cq_batch=16, spin_polls=0, stats=None,
                                  posted_length_on_zero=False, register_vector=None, register_routed_vector=None):
    """Opt in to chained WRs only on a provider verified to accept a WQE list."""
    for value, name, minimum, maximum in ((post_chain, "post_chain", 1, 32), (cq_batch, "cq_batch", 1, 64),
                                           (spin_polls, "spin_polls", 0, 64)):
        if type(value) is not int or not minimum <= value <= maximum:
            raise ValueError(f"{name} must be in [{minimum}, {maximum}]")
    if stats is not None and not isinstance(stats, OwnerQueueStats):
        raise TypeError("stats must be an OwnerQueueStats instance")
    if post_chain > 1 and not hasattr(write_library, "hso_urma_post_chain"):
        raise NotImplementedError("rebuild the native URMA library for chained posts")
    poll_many = None
    if spin_polls or cq_batch != 16:
        poll_many = getattr(write_library, "hso_urma_poll_many", None)
        if poll_many is None:
            raise NotImplementedError("rebuild the native URMA library for batched polling")
    check = write_library.hso_urma_validate_bindings
    check.argtypes = [C.POINTER(C.POINTER(_Binding)), C.c_uint32, C.c_uint64, C.c_uint64]
    check.restype = C.c_int

    if register_routed_vector is not None:
        check_routes = getattr(write_library, "hso_urma_validate_routed_bindings", None)
        if not callable(register_routed_vector) or check_routes is None:
            raise NotImplementedError("routed registration requires the routed binding validator and registrar")
        check_routes.argtypes = [C.POINTER(C.POINTER(_Binding)), C.POINTER(_Range), C.POINTER(C.c_uint32),
                                 C.c_uint32, C.c_uint32, C.c_uint64]
        check_routes.restype = C.c_int
    if register_vector is not None or register_routed_vector is not None:
        post = getattr(write_library, "hso_urma_post_vector_chain", None)
        if (register_vector is not None and not callable(register_vector)) or post is None:
            raise NotImplementedError("multi-source WRITE requires a registrar and the vector ABI")
        post.argtypes = [C.c_void_p, C.POINTER(C.c_void_p), C.c_void_p, C.POINTER(_Write), C.c_uint32,
                         C.POINTER(_Range), C.c_uint32, C.POINTER(C.c_uint32), C.POINTER(C.c_int)]
        post.restype = C.c_int

    def bind(view, descriptor, *, rails):
        routed = isinstance(view, dict)
        vector = routed or isinstance(view, tuple)
        if routed:
            if (not 1 <= len(rails) <= 256 or set(rails) != view.keys() or len(rails) != len(view)
                    or any(not isinstance(v, tuple) or not 1 <= len(v) <= 64 for v in view.values())):
                raise ValueError("expected a non-empty registered source set for every requested rail")
            counts = tuple(len(view[name]) for name in rails)
            views = tuple(item for name in rails for item in view[name])
        else:
            views = view if vector else (view,)
        if not views or (not routed and len(views) > 64) or any(not v.readonly or not v.c_contiguous for v in views):
            raise ValueError("expected a pinned, contiguous, immutable owner view")
        register = register_routed_vector if routed else register_vector if vector else register_slices
        reg = register(view, descriptor, rails=rails)
        try:
            if set(reg.bindings) != set(rails):
                raise ValueError("registration must bind exactly the requested connections")
            if not all(callable(f) for f in (reg.wait_activity, reg.confirm_drained, reg.release)):
                raise TypeError("registration requires queue wakeup, drain and release callbacks")
            cls = RegisteredVectorQueue if vector else RegisteredWriteQueue
            queues = [cls(write_library, name, reg.bindings[name], cq_batch=cq_batch) for name in rails]
            if routed:
                if tuple(len(q.bindings) for q in queues) != counts:
                    raise ValueError("routed registration does not match the requested source sets")
                pointers = (C.POINTER(_Binding) * len(views))(*(C.pointer(b) for q in queues for b in q.bindings))
                extents = (_Range * len(views))(*((np.frombuffer(v, dtype=np.uint8).ctypes.data, v.nbytes)
                                                 for v in views))
                rc = check_routes(pointers, extents, (C.c_uint32 * len(queues))(*counts),
                                  len(queues), len(views), _uint64(reg.destination_bytes))
                if rc:
                    raise ValueError(f"invalid routed source, destination or completion queue: {rc}")
            else:
                if vector and any(len(q.bindings) != len(views) for q in queues):
                    raise ValueError("expected one binding for each authorized source")
                for i, item in enumerate(views):
                    pointers = (C.POINTER(_Binding) * len(queues))(*(
                        C.pointer(q.bindings[i] if vector else q._binding) for q in queues))
                    rc = check(pointers, len(queues), item.nbytes, _uint64(reg.destination_bytes))
                    if rc:
                        raise ValueError(f"invalid registered slices or completion queues: {rc}")
            group = OwnerWriteGroup(queues, wait_activity=reg.wait_activity, confirm_visible=reg.confirm_drained,
                                    release=reg.release, post_chain=post_chain, poll_many=poll_many,
                                    spin_polls=spin_polls, stats=stats)
            if stats is not None and vector:
                group._counts.update(vector_bindings=sum(len(q.bindings) for q in queues),
                                     routed_groups=int(routed))
            return group
        except BaseException:
            try:
                _confirm_release(reg.release)
            except BaseException as exc:
                _quarantined.append(reg)
                raise DrainError("invalid registration could not be revoked") from exc
            raise

    return DataSystemPoolEndpoint(limits, resolve_object=resolve_object, bind_registered_group=bind,
                                  bind_registered_vector=bind if register_vector is not None else None,
                                  bind_registered_routed_vector=bind if register_routed_vector is not None else None,
                                  post_chain=post_chain, posted_length_on_zero=posted_length_on_zero)


class OwnerWriteGroup:
    """Service-side implementation for queues exclusively assigned to this group.

    wait_activity must be level-triggered or arm and recheck all member queues.
    The device agent fences the consumer stream and confirms release via the service.
    """

    def __init__(self, queues, *, wait_activity, confirm_visible, release, post_chain=1,
                 poll_many=None, spin_polls=0, stats=None):
        self._queues = {queue.name: queue for queue in queues}
        if not self._queues or len(self._queues) != len(queues):
            raise ValueError("a write group requires distinct bound queues")
        self._wait_activity = wait_activity
        self._confirm_visible = confirm_visible
        self._release = release
        self._release_failed = False
        self._post_chain = post_chain
        self._stats = stats
        self._counts = Counter(groups=1) if stats is not None else None
        self._poll_many = poll_many
        self._spins = spin_polls
        if poll_many is not None:
            if len(queues) > 256:
                raise ValueError("too many native completion queues")
            self._capacity = len(queues[0]._events)
            self._members = (_PollQueue * len(queues))(*(
                (queue._binding.lane, queue._events, 0) for queue in queues))
            self._sweeps = C.c_uint32()

    def post(self, rail, wr_id, src_sges, dst_offset):
        if self._release_failed:
            raise PostRejected("queue registration release is unresolved")
        queue = self._queues.get(rail)
        if queue is None:
            raise PostRejected(f"no bound write queue for {rail}")
        queue.post(wr_id, src_sges, dst_offset)
        if self._counts is not None:
            self._counts.update(post_calls=1, posted_wrs=1, posted_sges=len(src_sges))

    def post_chain(self, writes):
        rail = writes[0][0]
        if (self._release_failed or rail not in self._queues or len(writes) > self._post_chain
                or any(w[0] != rail for w in writes)):
            raise PostRejected("invalid write queue or chain")
        accepted, rejection = self._queues[rail].post_chain(writes)
        if self._counts is not None:
            self._counts.update(post_calls=1, chain_calls=1, posted_wrs=accepted,
                                posted_sges=sum(len(w[2]) for w in writes[:accepted]))
        return accepted, rejection

    def queue_stats(self):
        """Snapshot while the producer is quiescent, before release merges group totals."""
        if self._counts is None:
            raise RuntimeError("queue statistics are disabled")
        return dict(self._counts)

    def _poll(self, spins):
        if self._poll_many is None and self._counts is None:
            return [event for queue in self._queues.values() for event in queue.poll()]
        calls = len(self._queues)
        if self._poll_many is not None:
            total = self._poll_many(self._members, calls, self._capacity, spins, C.byref(self._sweeps))
            if total < 0:
                raise DrainError(f"URMA polling failed: {total}")
            calls *= self._sweeps.value
            results = [q.events(m.count) for q, m in zip(self._queues.values(), self._members) if m.count]
        else:
            results = [q.poll() for q in self._queues.values()]
        events = [event for batch in results for event in batch]
        if self._counts is not None:
            self._counts.update(poll_calls=calls, empty_polls=calls - sum(map(bool, results)),
                                completion_batches=int(bool(events)), completion_events=len(events))
        return events

    def wait_completions(self, *, timeout_s):
        if self._release_failed or not self._queues:
            raise DrainError("write queues are unavailable")
        deadline = monotonic() + timeout_s
        while True:
            events = self._poll(self._spins if timeout_s > 0 else 0)
            if events:
                if timeout_s > 0 and monotonic() >= deadline:
                    raise TimeoutError("URMA completion arrived after its deadline")
                return events
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError("URMA completion deadline expired")
            if self._counts is not None:
                self._counts["activity_waits"] += 1
            self._wait_activity(timeout_s=remaining)

    def wait_visible(self, *, timeout_s):
        if self._release_failed or not self._queues:
            raise DrainError("write queues are unavailable")
        return self._confirm_visible(timeout_s=timeout_s)

    def release(self):
        if self._release_failed:
            raise DrainError("queue registration release is unresolved")
        if self._queues:
            try:
                _confirm_release(self._release)
            except BaseException:
                self._release_failed = True
                _quarantined.append(self)
                raise
            self._queues.clear()
            if self._stats is not None:
                self._stats._merge(self._counts)
