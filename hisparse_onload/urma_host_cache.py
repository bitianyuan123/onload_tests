"""B089 URMA registration, slot grants and owner imports for CUDA-pinned host memory."""

import ctypes as C
import os
from dataclasses import dataclass
import secrets
import struct
from threading import Lock

import numpy as np

from .host_cache_transport import pinned_bytes
from .ops import DrainError, _quarantined
from .registered_transport import _confirm_release
from .urma_owner import OwnerRegistration


CONTEXT = b"hisparse_onload.urma_context.v1"
LANE = b"hisparse_onload.urma_lane.v1"
SOURCE_SLICE = b"hisparse_onload.urma_slice.v1"
BINDING = b"hisparse_onload.urma_binding.v1"
GRANT = "hisparse-host-slot-v1"
_WIRE = struct.Struct("!16sIIQQII")


class _Segment(C.Structure):
    _fields_ = [("eid", C.c_uint8 * 16), ("uasid", C.c_uint32), ("token_id", C.c_uint32),
                ("va", C.c_uint64), ("length", C.c_uint64), ("attr", C.c_uint32), ("token", C.c_uint32)]


def _pointer(capsule, name):
    get = C.pythonapi.PyCapsule_GetPointer
    get.argtypes, get.restype = [C.py_object, C.c_char_p], C.c_void_p
    return get(capsule, name)


def _binding_capsule(handle):
    new = C.pythonapi.PyCapsule_New
    new.argtypes, new.restype = [C.c_void_p, C.c_char_p, C.c_void_p], C.py_object
    return new(handle, BINDING, None)


def _functions(lib):
    ptr, u64, pptr = C.c_void_p, C.c_uint64, C.POINTER(C.c_void_p)
    lib.hso_urma_register_host_cache.argtypes = [ptr, u64, u64, C.c_uint32, C.POINTER(_Segment), pptr]
    lib.hso_urma_bind_host_slot.argtypes = [ptr, u64, u64, ptr, C.POINTER(_Segment), u64, pptr]
    for method in (lib.hso_urma_unregister_host_cache, lib.hso_urma_release_host_slot):
        method.argtypes = [ptr]
    lib.hso_urma_coherent_cpu_acquire.argtypes = []
    lib.hso_urma_coherent_cpu_acquire.restype = None
    return lib


def _revoke(handles, release, retained):
    while handles:
        handle = handles[-1]
        if handle.value and release(handle):
            _quarantined.append(retained)
            raise DrainError("URMA registration revocation is unresolved")
        handles.pop()


class NativeHostCacheExporter:
    """Create on A inside one authenticated owner session; expose claim_host_slot only to its trusted B peer."""

    def __init__(self, export_destination, *, contexts, write_library, sync_for_cpu):
        if not callable(sync_for_cpu):
            raise TypeError("provide platform cache maintenance or the verified coherent-host acquire fence")
        self._fallback = export_destination
        self._contexts = dict(contexts)
        self._lib = _functions(write_library)
        self._sync = sync_for_cpu
        self._lock = Lock()
        self._grants = {}

    def __call__(self, dst, *, rails, stream):
        return self._fallback(dst, rails=rails, stream=stream)

    def register_host_slab(self, slab, *, rails):
        if not rails or not set(rails) <= self._contexts.keys():
            raise ValueError("slab registration needs a connected URMA context for every selected rail")
        return _NativeSlab(self, slab, rails)

    def claim_host_slot(self, descriptor, *, rails):
        if not isinstance(descriptor, (tuple, list)) or len(descriptor) != 2 or descriptor[0] != GRANT:
            raise PermissionError("invalid host cache grant")
        with self._lock:
            grant = self._grants.get(descriptor[1])
            if grant is None or grant.claimed or grant.rails != tuple(rails):
                raise PermissionError("host cache grant is unavailable for this session and rail set")
            grant.claimed = True
            return grant.offset, grant.size, {r: grant.slab.wire[r] for r in grant.rails}


class _NativeSlab:
    def __init__(self, exporter, slab, rails):
        self.exporter, self.slab = exporter, slab
        self.capacity = pinned_bytes(slab)
        address, size = slab.data_ptr(), self.capacity
        page = os.sysconf("SC_PAGE_SIZE")
        if address % page or size % page:
            raise ValueError("supply a dedicated page-aligned host slab with a page-multiple registered size")
        self.handles, self.wire = [], {}
        self.open_grants = 0
        try:
            registered = {}
            for rail in rails:
                context = _pointer(exporter._contexts[rail], CONTEXT)
                if context in registered:
                    self.wire[rail] = registered[context]
                    continue
                handle, wire = C.c_void_p(), _Segment()
                self.handles.append(handle)
                result = exporter._lib.hso_urma_register_host_cache(
                    context, address, size,
                    secrets.randbelow(2**32 - 1) + 1, C.byref(wire), C.byref(handle))
                if result:
                    raise OSError(f"URMA refused pinned host slab registration: {result}")
                self.wire[rail] = registered[context] = _WIRE.pack(
                    bytes(wire.eid), wire.uasid, wire.token_id, wire.va, wire.length, wire.attr, wire.token)
            self.segment_count = len(registered)
        except BaseException:
            self.close()
            raise

    def export_slot(self, offset, size, *, rails):
        if (type(offset) is not int or type(size) is not int or offset < 0 or size < 1
                or offset > self.capacity - size or not rails or not set(rails) <= self.wire.keys()):
            raise ValueError("invalid host slot or unregistered rail")
        grant = _SlotGrant(self, offset, size, tuple(rails))
        with self.exporter._lock:
            if self.slab is None:
                raise ValueError("host slab already revoked")
            self.exporter._grants[grant.descriptor[1]] = grant
            self.open_grants += 1
        return grant

    def close(self):
        with self.exporter._lock:
            if self.open_grants:
                raise BufferError("slot grants still hold this slab")
            _revoke(self.handles, self.exporter._lib.hso_urma_unregister_host_cache, self)
            self.slab = None
            self.wire.clear()


class _SlotGrant:
    def __init__(self, slab, offset, size, rails):
        self.slab, self.offset, self.size, self.rails = slab, offset, size, rails
        self.descriptor = (GRANT, secrets.token_hex(24))
        self.claimed = False

    def wait_visible(self, *, timeout_s):
        if not self.claimed:
            raise DrainError("owner did not claim the host slot")
        return self.slab.exporter._sync(self.slab.slab, self.offset, self.size, timeout_s=timeout_s)

    def release(self):
        with self.slab.exporter._lock:
            if self.slab.exporter._grants.pop(self.descriptor[1], None) is self:
                self.slab.open_grants -= 1


def coherent_host_visibility(write_library):
    """Use only on a verified DMA-coherent host mapping, after the owner transport fence."""
    lib = _functions(write_library)

    def sync(slab, offset, size, *, timeout_s):
        lib.hso_urma_coherent_cpu_acquire()
    return sync


@dataclass
class HostWriteQueues:
    """A dedicated source-host queue lease. Each capsule holds one hso_urma_lane until release."""
    lanes: dict
    wait_activity: object
    confirm_drained: object
    release: object
    source_slices: dict | None = None


class NativeHostSlotRegistrar:
    """On B, combine existing authenticated connected queues with A's single-use slot grants."""

    def __init__(self, register_slices, *, claim_host_slot, acquire_queues, write_library):
        self._fallback = register_slices
        self._claim = claim_host_slot
        self._acquire = acquire_queues
        self._lib = _functions(write_library)

    def __call__(self, view, descriptor, *, rails):
        if not isinstance(descriptor, (tuple, list)) or not descriptor or descriptor[0] != GRANT:
            return self._fallback(view, descriptor, rails=rails)
        offset, size, segments = self._claim(descriptor, rails=rails)
        if (type(offset) is not int or not 0 <= offset < 2**64 or type(size) is not int or size != view.nbytes
                or size < 1 or set(segments) != set(rails) or not view.readonly or not view.c_contiguous):
            raise ValueError("grant differs from the authenticated full-page source")
        queues = self._acquire(view, rails=rails)
        handles, bindings = [], {}

        def release():
            _revoke(handles, self._lib.hso_urma_release_host_slot, (view, queues, handles))
            try:
                _confirm_release(queues.release)
            except BaseException as exc:
                _quarantined.append((view, queues))
                raise DrainError("owner host-fill queue release is unresolved") from exc

        try:
            if queues.lanes.keys() != set(rails):
                raise ValueError("connected queue set differs from the host grant")
            if queues.source_slices is not None and queues.source_slices.keys() != set(rails):
                raise ValueError("borrowed source slices must cover each bound rail")
            source = np.frombuffer(view, dtype=np.uint8)
            for rail in rails:
                encoded = segments[rail]
                if not isinstance(encoded, bytes) or len(encoded) != _WIRE.size:
                    raise ValueError("incompatible host segment descriptor")
                eid, *fields = _WIRE.unpack(encoded)
                wire, handle = _Segment((C.c_uint8 * 16).from_buffer_copy(eid), *fields), C.c_void_p()
                borrowed = _pointer(queues.source_slices[rail], SOURCE_SLICE) if queues.source_slices else None
                handles.append(handle)
                rc = self._lib.hso_urma_bind_host_slot(
                    _pointer(queues.lanes[rail], LANE), source.ctypes.data, size, borrowed, C.byref(wire), offset,
                    C.byref(handle))
                if rc:
                    raise ValueError(f"URMA could not bind this source and authorized host slot: {rc}")
                bindings[rail] = _binding_capsule(handle)
            return OwnerRegistration(bindings, size, queues.wait_activity, queues.confirm_drained, release)
        except BaseException:
            release()
            raise
