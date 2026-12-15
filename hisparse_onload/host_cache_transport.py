"""Verified owner writes into scoped slices of a long-lived registered host slab."""

from collections import Counter
from threading import Lock

import numpy as np

from .ops import DrainedWriteError, DrainError, _quarantined


def pinned_bytes(slab):
    import torch

    if not (isinstance(slab, torch.Tensor) and slab.device.type == "cpu" and slab.is_pinned()
            and slab.dtype == torch.uint8 and slab.ndim == 1 and slab.is_contiguous() and slab.numel() > 0):
        raise ValueError("register_host_cache requires the original contiguous CUDA-pinned CPU byte tensor")
    return slab.numel()


class HostSlot:
    def __init__(self, registration, offset, size):
        self.registration = registration
        self.offset = offset
        self.size = size

    def __len__(self):
        return self.size

    def export(self, rails):
        target = self.registration._registered.export_slot(self.offset, self.size, rails=rails)
        with self.registration._lock:
            self.registration._exports += 1
        return target


class _HostWrites:
    """Share queue credits and WR identities with GPU writes; account host completions separately."""

    def __init__(self, provider):
        self._provider = provider
        self._profile = {rail: Counter() for rail in provider.rails} if provider._profile else {}

    def __getattr__(self, name):
        return getattr(self._provider, name)

    def _record(self, updates):
        if self._profile:
            with self._provider._changed:
                for rail, counters in updates.items():
                    self._profile[rail].update(counters)

    def stats(self):
        with self._provider._changed:
            return {f"rail_{i}": dict(v) for i, v in enumerate(self._profile.values())}


class RegisteredHostCache:
    def __init__(self, provider, slab):
        self.provider = provider
        self._writes = _HostWrites(provider)
        self._capacity = pinned_bytes(slab)
        self._lock = Lock()
        self._active = set()
        self._uncertain = False
        self._closed = False
        self._fills = self._bytes = self._exports = 0
        self._owner_call = None
        if provider.owner_fill:
            from .multirail import _optional_method
            self._owner_call = _optional_method(provider.transport, "fill_host_slot")
            if self._owner_call is None:
                raise NotImplementedError("owner_fill requires the authenticated fill_host_slot RPC")
        self._owner_calls = self._owner_elapsed = self._zero_cqes = 0
        self._owner_times = dict.fromkeys(("owner_acquire_ns", "owner_bind_ns", "owner_queue_ns",
                                          "owner_transfer_ns", "owner_release_ns"), 0)
        self._slab = slab
        self._registered = provider.transport.register_host_slab(slab, rails=provider.rails)
        self._segments = getattr(self._registered, "segment_count", None)
        try:
            if (not callable(getattr(self._registered, "export_slot", None))
                    or not callable(getattr(self._registered, "close", None))):
                raise TypeError("host slab registration requires export_slot and close")
        except BaseException:
            self._close_registration()
            raise

    def stats(self):
        with self._lock:
            return dict(registered_rails=len(self.provider.rails), rail_profile=self._writes.stats(), capacity_bytes=self._capacity,
                        registrations=1, registered_segments=self._segments, unregisters=int(self._closed), confirmed_fills=self._fills,
                        confirmed_bytes=self._bytes, slot_exports=self._exports, quarantined=self._uncertain,
                        owner_fill_calls=self._owner_calls, owner_fill_rpc_ns=self._owner_elapsed,
                        owner_zero_length_cqes=self._zero_cqes, **self._owner_times)

    def fill(self, key, size, digest, offset):
        if (type(offset) is not int or type(size) is not int or offset < 0 or size < 1
                or offset > self._capacity - size):
            raise ValueError("full-page write exceeds the registered host slab")
        interval = offset, offset + size
        slot = HostSlot(self, offset, size)
        with self._lock:
            if self._uncertain:
                raise DrainError("registered host slab is quarantined")
            if self._closed:
                raise ValueError("host slab is closed")
            if any(lo < interval[1] and offset < hi for lo, hi in self._active):
                raise BufferError("registered destination overlaps an active fill")
            self._active.add(interval)
        lease = None
        count = 0
        unknown = False
        try:
            if self._owner_call is not None:
                from .owner_fill import fill_from_owner
                count = fill_from_owner(self._owner_call, slot, key, digest)
                return count
            lease = self.provider._acquire_verified(key, size, digest, self._writes)
            plan = np.array([[0, 0, size]], dtype=np.int64)
            done = lease.submit_gather(slot, plan)
            count = done.wait_visible()
            if count != size:
                raise DrainedWriteError("visible bytes differ from the full page")
            return count
        except DrainError:
            unknown = True
            raise
        except BaseException as exc:
            if not isinstance(exc, Exception):
                unknown = True
                raise DrainError("registered host fill interrupted") from exc
            raise
        finally:
            try:
                if not unknown and lease is not None:
                    try:
                        lease.release()
                    except BaseException as exc:
                        unknown = True
                        raise DrainError("owner source or host-slot release is unresolved") from exc
            finally:
                with self._lock:
                    if unknown:
                        self._uncertain = True
                        _quarantined.append((self, slot, lease))
                    else:
                        self._active.remove(interval)
                        if count == size:
                            self._fills += 1
                            self._bytes += size

    def _close_registration(self):
        try:
            if self._registered.close() is not None:
                raise DrainError("slab registration release not confirmed")
        except BaseException as exc:
            self._uncertain = True
            _quarantined.append(self)
            raise DrainError("registered host slab could not be revoked") from exc
        self._slab = self._registered = None
        self._closed = True

    def close(self):
        with self._lock:
            if self._uncertain:
                raise DrainError("registered host slab is quarantined")
            if self._active:
                raise BufferError("host slab has active fills")
            if not self._closed:
                self._close_registration()
