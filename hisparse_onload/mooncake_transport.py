"""Scoped Mooncake transfer destinations and a reusable, registered B-side source pool."""

import threading
import weakref
from bisect import bisect_left
from types import SimpleNamespace

import numpy as np

from .host_cache_transport import pinned_bytes


_live_registrations = set()
_SLAB_BYTES = 16 << 20


class MooncakeStorage:
    """Contribute one private CUDA-pinned pool to the native Store, independently of the A-side read cache."""

    def __init__(self, client, capacity_bytes, protocol):
        import torch

        if type(capacity_bytes) is not int or capacity_bytes <= 0 or capacity_bytes % _SLAB_BYTES:
            raise ValueError("caller-owned storage must be a positive multiple of 16 MiB")
        if not all(callable(getattr(client._native, f, None)) for f in ("mount_segment", "unmount_segment")):
            raise NotImplementedError("Mooncake native caller-owned storage segments unavailable")
        signature = client._native.mount_segment.__doc__ or ""
        if "path: str" in signature and "buffer_ptr" not in signature:
            raise NotImplementedError("Mooncake binding lacks the caller-owned buffer_ptr overload")
        self._client = client
        backing = torch.empty(capacity_bytes + _SLAB_BYTES - 1, dtype=torch.uint8, device="cpu", pin_memory=True)
        self._slab = backing.narrow(0, -backing.data_ptr() % _SLAB_BYTES, capacity_bytes)
        self.capacity = pinned_bytes(self._slab)
        try:
            result = client._native.mount_segment(buffer_ptr=self._slab.data_ptr(), size=self.capacity, protocol=protocol)
            if (not isinstance(result, dict) or type(result.get("ret")) is not int or result["ret"]
                    or not isinstance(result.get("segment_ids"), list) or not result["segment_ids"]
                    or not all(isinstance(i, str) and i for i in result["segment_ids"])
                    or len(set(result["segment_ids"])) != len(result["segment_ids"])):
                raise RuntimeError("Mooncake caller-owned storage mount was not confirmed")
            self._segments = tuple(result["segment_ids"])
            _live_registrations.add(self)
        except BaseException:
            client._isolate(self)
            raise

    def unmount(self):
        try:
            rc = self._client._native.unmount_segment(list(self._segments), grace_period_seconds=0)
            if type(rc) is not int or rc:
                raise RuntimeError("Mooncake caller-owned storage revocation uncertain")
        except BaseException:
            self._client._isolate(self)
            raise
        self._slab = None
        _live_registrations.discard(self)


class MooncakeDeviceProvider:
    """Keep the native client alive through visibility and the last provider release in any request scope."""

    def __init__(self, client, provider):
        self._client, self._provider = client, provider
        self.supports_request_affinity = getattr(provider, "supports_request_affinity", False) is True
        self.device_gather_limit = getattr(provider, "device_gather_limit", 0)
        self.integrity_mode = getattr(provider, "integrity_mode", "strict")
        self.integrity_sample_bps = getattr(provider, "integrity_sample_bps", None)
        if self.device_gather_limit and not callable(getattr(provider, "gather_verified_device_batch", None)):
            raise TypeError("incomplete Mooncake device gather provider")

    @property
    def device_read_policy(self):
        return getattr(self._provider, "device_read_policy", None)

    def stats(self):
        stats = getattr(self._provider, "stats", None)
        return stats() if callable(stats) else {}

    def acquire_verified_device_read(self, key, size, digest):
        with self._client._using((key,)):
            lease = _DeviceLease(self._client, self._provider.acquire_verified_device_read(key, size, digest))
            with self._client._lock:
                self._client._device_reads += 1
                self._client._active_keys[lease] = (key,)
            return lease

    def gather_verified_device_batch(self, items, destination, *, stream):
        with self._client._using(tuple(item[0] for item in items)):
            return self._provider.gather_verified_device_batch(items, destination, stream=stream)


class _DeviceLease:
    def __init__(self, client, lease):
        self._client = client
        self._lease = lease
        self._lock = threading.Lock()

    def prepare_plan(self, destination, spans, *, stream=None):
        if callable(getattr(type(self._lease), "prepare_plan", None)):
            self._lease.prepare_plan(destination, spans, stream=stream)
        elif callable(getattr(self._lease, "prepare_destination", None)):
            self._lease.prepare_destination(destination, stream=stream)

    def submit_gather(self, destination, spans, *, stream=None):
        return self._lease.submit_gather(destination, spans, stream=stream)

    def release(self):
        with self._lock:
            if self._lease is not None:
                self._lease.release()
                self._lease = None
                with self._client._lock:
                    self._client._device_reads -= 1
                    del self._client._active_keys[self]


class _UnknownRegistration(RuntimeError):
    host_cache_drain_unknown = True


class MooncakeHostProvider:
    """Register exactly the CUDA-pinned cache backing with Mooncake's selected transport."""

    def __init__(self, client):
        if not all(callable(getattr(client._native, name, None))
                   for name in ("register_buffer", "unregister_buffer", "get_into_ranges")):
            raise NotImplementedError("Mooncake needs native registration and ranged reads for direct host fills")
        self.client = client

    def register_host_cache(self, slab):
        return _HostRegistration(self.client, slab)


class _HostRegistration:
    def __init__(self, client, slab):
        self.client = client
        self.size = pinned_bytes(slab)
        self.slab = slab
        self.base = slab.data_ptr()
        self.fills = self.transferred = 0
        self._active = set()
        self._closing = False
        with client._using() as store:
            try:
                rc = store.register_buffer(self.base, self.size)
                if type(rc) is not int or rc:
                    raise RuntimeError(f"Mooncake register_buffer failed: {rc}")
            except BaseException as exc:
                client._isolate(self)
                raise _UnknownRegistration("Mooncake host registration uncertain") from exc
            with client._lock:
                client._registered_hosts += 1

    def fill(self, key, size, digest, offset):
        if type(offset) is not int or type(size) is not int or not 0 <= offset <= self.size - size or size < 1:
            raise ValueError("invalid Mooncake host slot")
        interval = offset, offset + size
        with self.client._using((key,)) as store:
            with self.client._lock:
                if self._closing or self.slab is None:
                    raise BufferError("Mooncake host registration not available")
                if any(lo < interval[1] and offset < hi for lo, hi in self._active):
                    raise BufferError("Mooncake host slot overlaps an active fill")
                self._active.add(interval)
            try:
                self.client._transfer(store, (key,), self.base, [[offset]], [[0]], [[size]], self)
            except BaseException as exc:
                if self.client._poisoned:
                    raise _UnknownRegistration("Mooncake registered fill uncertain") from exc
                with self.client._lock:
                    self._active.remove(interval)
                raise
            with self.client._lock:
                self._active.remove(interval)
                self.fills += 1
                self.transferred += size
                if self.client._profile is not None:
                    self.client._profile.update(mooncake_registered_fills=1, mooncake_registered_bytes=size)
        return size

    def stats(self):
        with self.client._lock:
            return dict(capacity_bytes=self.size, registrations=1, unregisters=int(self.slab is None),
                        confirmed_fills=self.fills, confirmed_bytes=self.transferred, quarantined=self.client._poisoned)

    def close(self):
        if self.slab is None:
            return
        with self.client._using() as store:
            with self.client._lock:
                if self.slab is None:
                    return
                if self._active or self._closing:
                    raise BufferError("Mooncake host registration is busy")
                self._closing = True
            try:
                rc = store.unregister_buffer(self.base)
                if type(rc) is not int or rc:
                    raise RuntimeError(f"Mooncake unregister_buffer failed: {rc}")
            except BaseException as exc:
                self.client._isolate(self)
                raise _UnknownRegistration("Mooncake host registration revocation uncertain") from exc
            with self.client._lock:
                self.client._registered_hosts -= 1
                self.slab = None


class MooncakeSourcePool:
    """Keep one native BufferPool lease registered across verified reads, without exposing replica pointers."""

    def __init__(self, client, capacity_bytes, register_pool):
        if client._pool is None or not callable(register_pool):
            raise ValueError("source registration needs native BufferPool, ranged reads and a registrar")
        self._lock = threading.RLock()
        self._capacity = capacity_bytes
        self._free = [(0, capacity_bytes)]
        self._live = {}
        self._allocations = self._binds = self._peak = self._used = 0
        self._lease = client._pool.acquire(capacity_bytes, block=False)
        self._buffer = memoryview(self._lease.buffer).cast("B")
        self._base = self._lease.ptr
        if (self._buffer.nbytes != capacity_bytes or self._buffer.readonly
                or np.frombuffer(self._buffer, dtype=np.uint8).ctypes.data != self._base):
            raise ValueError("inconsistent Mooncake BufferPool lease")
        self._view = self._buffer.toreadonly()
        try:
            self._registration = register_pool(self._view)
            if not all(callable(getattr(self._registration, method, None)) for method in ("bind_slice", "close")):
                raise TypeError("source registrar must return bind_slice and close")
            _live_registrations.add(self)
        except BaseException:
            client._isolate(self)
            raise

    def _acquire(self, size):
        if type(size) is not int or size <= 0:
            raise ValueError("invalid Mooncake registered source size")
        with self._lock:
            if self._lease is None:
                raise RuntimeError("closed Mooncake source pool")
            for i, (offset, available) in enumerate(self._free):
                if available >= size:
                    break
            else:
                raise BufferError("registered Mooncake source pool exhausted")
            array = np.frombuffer(self._buffer, dtype=np.uint8, count=size, offset=offset)
            array.setflags(write=False)
            if available == size:
                del self._free[i]
            else:
                self._free[i] = (offset + size, available - size)
            self._live[offset] = weakref.ref(array)
            self._allocations += 1
            self._used += size
            self._peak = max(self._peak, self._used)
            # SDK subviews can outlive the original batch. Recycle only after the last exporter disappears.
            weakref.finalize(array, self._retire, offset, size).atexit = False
            return SimpleNamespace(ptr=self._base, offset=offset, buffer=memoryview(array))

    def _retire(self, offset, size):
        with self._lock:
            del self._live[offset]
            self._used -= size
            i = bisect_left(self._free, (offset,))
            if i < len(self._free) and self._free[i][0] == offset + size:
                size += self._free.pop(i)[1]
            if i and sum(self._free[i - 1]) == offset:
                i -= 1
                offset, length = self._free.pop(i)
                size += length
            self._free.insert(i, (offset, size))

    def register_slices(self, view, descriptor, *, rails):
        if not view.readonly or not view.c_contiguous or not view.nbytes or not isinstance(view.obj, np.ndarray):
            raise PermissionError("expected a verified, immutable Mooncake source view")
        offset = np.frombuffer(view, dtype=np.uint8).ctypes.data - self._base
        base = view.obj.ctypes.data - self._base
        with self._lock:
            owner = self._live.get(base)
            if owner is None or owner() is not view.obj or not base <= offset <= base + view.obj.nbytes - view.nbytes:
                raise PermissionError("foreign or retired Mooncake source view")
            self._binds += 1
        return self._registration.bind_slice(offset, view.nbytes, descriptor, rails=rails)

    def stats(self):
        with self._lock:
            return dict(mooncake_source_registrations=1, mooncake_source_capacity=self._capacity,
                        mooncake_source_allocations=self._allocations, mooncake_source_binds=self._binds,
                        mooncake_source_active_bytes=self._used, mooncake_source_peak_bytes=self._peak)

    def _close(self):
        with self._lock:
            if self._live:
                raise BufferError("Mooncake source slots still held")
            if self._registration.close() is not None:
                raise RuntimeError("Mooncake source registration revocation uncertain")
            self._view.release()
            self._buffer.release()
            self._lease.release()
            self._lease = None
            _live_registrations.discard(self)
