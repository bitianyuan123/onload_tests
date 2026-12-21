"""Read-only, persistent URMA pool registrations for authenticated host and GPU READ lanes."""

from collections.abc import Mapping
import ctypes as C
from mmap import PAGESIZE
from secrets import randbelow
from threading import Lock

from .host_cache_transport import pinned_bytes
from .ops import DrainError, _quarantined
from .registered_transport import BindRejected, BindUnsupported, _confirm_release
from .urma_host_cache import CONTEXT, LANE, SOURCE_SLICE, _Segment, _WIRE, _binding_capsule, _pointer
from .urma_owner import OwnerRegistration, _Binding


class _Slice(C.Structure):
    _fields_ = [("segment", C.c_void_p), ("offset", C.c_uint64), ("size", C.c_uint64)]


def _configure(lib):
    ptr = C.c_void_p
    seg = C.POINTER(_Segment)
    lib.hso_urma_register_read_pool.argtypes = [ptr, C.c_uint64, C.c_uint64, C.c_uint32, seg, C.POINTER(ptr)]
    lib.hso_urma_import_read_pool.argtypes = [ptr, seg, C.POINTER(ptr)]
    lib.hso_urma_bind_read_pool.argtypes = [ptr, C.POINTER(_Slice), ptr, C.POINTER(_Binding)]
    lib.hso_urma_register_read_local.argtypes = [ptr, C.c_uint64, C.c_uint64, C.POINTER(ptr)]
    bar1 = getattr(lib, "hso_urma_register_read_bar1", None)
    if bar1 is not None:
        bar1.argtypes = lib.hso_urma_register_read_local.argtypes
        bar1.restype = C.c_int
    lib.hso_urma_unregister_host_cache.argtypes = [ptr]
    lib.hso_urma_unimport_read_pool.argtypes = [ptr]
    return lib


def _rails(items):
    if not 1 <= len(items) <= 256 or any(type(r) is not str or not r for r in items):
        raise ValueError("expected named READ rails")
    return tuple(sorted(items))


class _Region:
    read_only = isolated = True

    def __init__(self, owner, release, size):
        self.owner, self.release, self.size = owner, release, size
        self.descriptor = b""
        self.handles = {}
        self.registered_bytes = owner.charge(size)

    def allocate(self, name):
        handle = C.c_void_p()
        self.handles[name] = handle
        return C.byref(handle)

    def revoke_and_drain(self):
        while self.handles:
            name = next(reversed(self.handles))
            handle = self.handles[name]
            if handle.value and self.release(handle):
                _quarantined.append(self)
                raise DrainError("READ pool release could not be confirmed")
            del self.handles[name]


class NativeReadPoolExporter:
    """B registers a local, isolated SDK mapping once per distinct URMA context."""

    def __init__(self, library, *, contexts):
        self.library = _configure(library)
        self.contexts = dict(contexts)
        self._contexts = {r: _pointer(self.contexts[r], CONTEXT) for r in _rails(self.contexts)}
        self._count = len(set(self._contexts.values()))

    def charge(self, size):
        return self._count * ((size + PAGESIZE - 1) // PAGESIZE) * PAGESIZE

    def __call__(self, base, size, guard):
        if (base % PAGESIZE or base < guard.base or size < 1 or base + size > guard.base + guard.size):
            raise BindRejected("source exceeds the guarded mapping")
        region = _Region(self, self.library.hso_urma_unregister_host_cache, size)
        region.guard = guard
        try:
            descriptors = {}
            for ctx in self._contexts.values():
                if ctx not in descriptors:
                    wire = _Segment()
                    rc = self.library.hso_urma_register_read_pool(
                        ctx, base, size, 1 + randbelow(2**32 - 1), C.byref(wire), region.allocate(ctx))
                    if rc:
                        raise BindRejected(f"owner READ registration rejected ({rc})")
                    descriptors[ctx] = _WIRE.pack(bytes(wire.eid), wire.uasid, wire.token_id, wire.va,
                                                  wire.length, wire.attr, wire.token)
            region.descriptor = b"".join(descriptors[ctx] for ctx in self._contexts.values())
            return region
        except BaseException:
            region.revoke_and_drain()
            raise


class _DestinationSlices(Mapping):
    def __len__(self):
        return len(self._slices)

    def __iter__(self):
        return iter(self._slices)

    def __getitem__(self, rail):
        create = C.pythonapi.PyCapsule_New
        create.argtypes, create.restype = [C.c_void_p, C.c_char_p, C.c_void_p], C.py_object
        return create(C.addressof(self._slices[rail]), SOURCE_SLICE, None)


class _Bar1Slices(_DestinationSlices):
    def __init__(self, region, offset, nbytes):
        if not region.handles or offset < 0 or not 0 < nbytes <= region.size - offset:
            raise ValueError("invalid local BAR1 slice")
        self._region = region
        self._slices = {rail: _Slice(handle, offset, nbytes) for rail, handle in region.handles.items()}


class _PinnedSlab(_DestinationSlices):
    def __init__(self, owner, slab):
        size, address = pinned_bytes(slab), slab.data_ptr()
        if address % PAGESIZE or size % PAGESIZE:
            raise ValueError("use a dedicated page-aligned pinned host allocation")
        self._lock = Lock()
        self._uses = 0
        self._slab = slab
        self._unsafe = False
        self._slices = {}
        self._region = _Region(owner, owner.library.hso_urma_unregister_host_cache, size)
        self._region.guard = slab
        self.registered_bytes = self._region.registered_bytes
        try:
            for rail, lane in owner._lanes.items():
                rc = owner.library.hso_urma_register_read_local(lane, address, size, self._region.allocate(rail))
                if rc:
                    raise BindRejected(f"local READ slab registration rejected ({rc})")
                self._slices[rail] = _Slice(self._region.handles[rail], 0, size)
        except BaseException:
            self._region.revoke_and_drain()
            raise

    @property
    def destinations(self):
        return self

    def _acquire(self, owner, n):
        with self._lock:
            if self._slab is None or self._region.owner is not owner or self._region.size != n:
                raise ValueError("inactive or mismatched local READ slab")
            self._uses += 1

    def _release(self):
        with self._lock:
            self._uses -= 1

    def close(self):
        with self._lock:
            if self._uses:
                raise BufferError("local READ slab is still bound")
            if self._unsafe:
                raise DrainError("local READ slab remains quarantined")
            if self._slab is not None:
                self._slices.clear()
                try:
                    self._region.revoke_and_drain()
                except BaseException as exc:
                    self._unsafe = True
                    _quarantined.append(self)
                    raise DrainError("unconfirmed local READ slab release") from exc
                self._slab = self._region.guard = None


class NativeReadPoolImporter:
    """A holds the imported segments independently of transient destination bindings."""

    def __init__(self, library, *, lanes):
        self.library = _configure(library)
        self.lanes = dict(lanes)
        self._lanes = {r: _pointer(self.lanes[r], LANE) for r in _rails(self.lanes)}

    def charge(self, size):
        return len(self._lanes) * ((size + PAGESIZE - 1) // PAGESIZE) * PAGESIZE

    def __call__(self, descriptor, size):
        if type(descriptor) is not bytes or len(descriptor) != len(self._lanes) * _WIRE.size:
            raise BindRejected("incomplete remote READ segment")
        region = _Region(self, self.library.hso_urma_unimport_read_pool, size)
        try:
            for i, (rail, lane) in enumerate(self._lanes.items()):
                eid, uasid, token_id, base, n, attr, token = _WIRE.unpack_from(descriptor, i * _WIRE.size)
                if base % PAGESIZE or n != size or (i and base != region.base):
                    raise BindRejected("inconsistent remote READ range")
                region.base = base
                wire = _Segment((C.c_uint8 * 16)(*eid), uasid, token_id, base, n, attr, token)
                rc = self.library.hso_urma_import_read_pool(lane, C.byref(wire), region.allocate(rail))
                if rc:
                    raise BindRejected(f"remote READ import rejected ({rc})")
            return region
        except BaseException:
            region.revoke_and_drain()
            raise

    def register_host(self, slab):
        return _PinnedSlab(self, slab)

    def _register_bar1(self, window):
        register = getattr(self.library, "hso_urma_register_read_bar1", None)
        if register is None:
            raise BindUnsupported("rebuild the URMA library with local non_pin BAR1 support")
        region = _Region(self, self.library.hso_urma_unregister_host_cache, window.nbytes)
        region.guard = window
        try:
            for rail, lane in self._lanes.items():
                rc = register(lane, window.mapped_va, window.nbytes, region.allocate(rail))
                if rc:
                    raise BindRejected(f"local BAR1 READ registration rejected ({rc})")
            return region
        except BaseException:
            try:
                region.revoke_and_drain()
            except BaseException as exc:
                _quarantined.append(region)
                raise DrainError("local BAR1 registration rollback unconfirmed") from exc
            raise

    def bind(self, window, *, destinations, destination_bytes, wait_activity, confirm_drained, release, lanes=None):
        """Borrow an imported window and take ownership of the local slices until READ drain."""
        if not callable(release):
            raise TypeError("missing destination release")
        keep = [self, window, destinations]
        unpin = local_release = None

        def cleanup():
            if not keep:
                return
            try:
                _confirm_release(release)
                if local_release is not None:
                    local_release()
                if unpin is not None:
                    unpin()
            except BaseException as exc:
                _quarantined.append(keep)
                raise DrainError("READ destination revocation failed") from exc
            keep.clear()

        try:
            if (type(destination_bytes) is not int or not 0 < destination_bytes < 1 << 64
                    or set(destinations) != set(self._lanes)
                    or not callable(wait_activity) or not callable(confirm_drained)):
                raise ValueError("expected one authorized destination per READ lane and completion callbacks")
            active = self._lanes
            if lanes is not None:
                if set(lanes) != set(active):
                    raise ValueError("READ lanes do not match imported rails")
                active = {r: _pointer(lanes[r], LANE) for r in self._lanes}
                keep.append(lanes)
            unpin = window.pin()
            if isinstance(destinations, _PinnedSlab):
                destinations._acquire(self, destination_bytes)
                local_release = destinations._release
            by_rail = {}
            for rail, lane in active.items():
                dst = _pointer(destinations[rail], SOURCE_SLICE)
                capsules = []
                for region in window.regions:
                    if region.owner is not self or not region.handles:
                        raise PermissionError("foreign or retired READ region")
                    source, binding = _Slice(region.handles[rail], 0, region.size), _Binding()
                    rc = self.library.hso_urma_bind_read_pool(lane, C.byref(source), dst, C.byref(binding))
                    if rc:
                        raise ValueError(f"READ segment binding rejected ({rc})")
                    capsules.append(_binding_capsule(C.addressof(binding)))
                    keep.extend((source, binding))
                by_rail[rail] = tuple(capsules)
            return OwnerRegistration(by_rail, destination_bytes, wait_activity, confirm_drained, cleanup)
        except BaseException:
            cleanup()
            raise
