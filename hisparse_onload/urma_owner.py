"""Pool-process data plane for a transport service with registered allocation handles."""

import ctypes as C
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from operator import index
from time import monotonic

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
    return lib


class RegisteredWriteQueue:
    """Own a bound connection and its exclusive JFC on the authenticated source host."""

    def __init__(self, library, name, capsule):
        get_pointer = C.pythonapi.PyCapsule_GetPointer
        get_pointer.argtypes = [C.py_object, C.c_char_p]
        get_pointer.restype = C.c_void_p
        pointer = get_pointer(capsule, b"hisparse_onload.urma_binding.v1")
        self._capsule = capsule
        self._binding = C.cast(pointer, C.POINTER(_Binding)).contents
        self._library = library
        self.name = name
        self._events = (_CQE * 16)()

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

    def poll(self):
        count = self._library.hso_urma_poll(self._binding.lane, self._events, len(self._events))
        if not 0 <= count <= len(self._events):
            raise DrainError(f"URMA completion queue failed on {self.name}: {count}")
        result = []
        for event in self._events[:count]:
            if not event.is_send_wr or event.local_id != self._binding.local_jetty_id:
                raise DrainError(f"unexpected record in the dedicated write queue on {self.name}")
            result.append(Completion(event.wr_id, self.name, event.nbytes, status=event.status))
        return result


@dataclass(frozen=True)
class OwnerRegistration:
    """Returned by the B-side registrar after verifying the destination grant."""

    bindings: Mapping[str, object]
    destination_bytes: int
    wait_activity: Callable
    confirm_drained: Callable
    release: Callable


def open_registered_pool_endpoint(limits, *, resolve_object, register_slices, write_library):
    """Create one authenticated owner endpoint using its native, allocation-scoped registrar."""
    check = write_library.hso_urma_validate_bindings
    check.argtypes = [C.POINTER(C.POINTER(_Binding)), C.c_uint32, C.c_uint64, C.c_uint64]
    check.restype = C.c_int

    def bind(view, descriptor, *, rails):
        if not view.readonly or not view.c_contiguous:
            raise ValueError("expected a pinned, contiguous, immutable owner view")
        reg = register_slices(view, descriptor, rails=rails)
        try:
            if set(reg.bindings) != set(rails):
                raise ValueError("registration must bind exactly the requested connections")
            if not all(callable(f) for f in (reg.wait_activity, reg.confirm_drained, reg.release)):
                raise TypeError("registration requires queue wakeup, drain and release callbacks")
            queues = [RegisteredWriteQueue(write_library, name, reg.bindings[name]) for name in rails]
            pointers = (C.POINTER(_Binding) * len(queues))(*(C.pointer(q._binding) for q in queues))
            rc = check(pointers, len(queues), view.nbytes, _uint64(reg.destination_bytes))
            if rc:
                raise ValueError(f"invalid registered slices or completion queues: {rc}")
            return OwnerWriteGroup(queues, wait_activity=reg.wait_activity, confirm_visible=reg.confirm_drained,
                                   release=lambda: reg.release())
        except BaseException:
            try:
                _confirm_release(reg.release)
            except BaseException as exc:
                _quarantined.append(reg)
                raise DrainError("invalid registration could not be revoked") from exc
            raise

    return DataSystemPoolEndpoint(limits, resolve_object=resolve_object, bind_registered_group=bind)


class OwnerWriteGroup:
    """Service-side implementation for queues exclusively assigned to this group.

    wait_activity must be level-triggered or arm and recheck all member queues.
    The device agent fences the consumer stream and confirms release via the service.
    """

    def __init__(self, queues, *, wait_activity, confirm_visible, release):
        self._queues = {queue.name: queue for queue in queues}
        if not self._queues or len(self._queues) != len(queues):
            raise ValueError("a write group requires distinct bound queues")
        self._wait_activity = wait_activity
        self._confirm_visible = confirm_visible
        self._release = release
        self._release_failed = False

    def post(self, rail, wr_id, src_sges, dst_offset):
        if self._release_failed:
            raise PostRejected("queue registration release is unresolved")
        queue = self._queues.get(rail)
        if queue is None:
            raise PostRejected(f"no bound write queue for {rail}")
        queue.post(wr_id, src_sges, dst_offset)

    def wait_completions(self, *, timeout_s):
        if self._release_failed or not self._queues:
            raise DrainError("write queues are unavailable")
        deadline = monotonic() + timeout_s
        while True:
            events = [event for queue in self._queues.values() for event in queue.poll()]
            if events:
                return events
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError("URMA completion deadline expired")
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
