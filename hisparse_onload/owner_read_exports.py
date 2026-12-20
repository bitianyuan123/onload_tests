"""B-side control plane for the experimental, receiver-initiated READ route."""

from dataclasses import dataclass
from secrets import randbits
from threading import Lock

from .ops import DrainError, _quarantined
from .owner_metadata import OwnerMetadata
from .registered_transport import BindRejected, BindUnsupported, _confirm_release


@dataclass(slots=True)
class _Export:
    permit: object
    size: int
    registered: int
    lease: object = None
    segment: object = None
    unsafe: bool = False


class OwnerReadExports:
    """One authenticated peer. No B callback or SDK access on individual READs."""

    def __init__(self, metadata, register, *, max_bytes, max_registered_bytes, max_entries, reserve_bytes):
        if not isinstance(metadata, OwnerMetadata) or not callable(register):
            raise TypeError("expected trusted owner metadata and a segment registrar")
        if any(type(n) is not int or n < 1 for n in (max_bytes, max_registered_bytes, max_entries, reserve_bytes)):
            raise ValueError("explicit positive export limits required")
        self._metadata, self._register = metadata, register
        self._max_bytes, self._max_registered = max_bytes, max_registered_bytes
        self._limit, self._reserve = max_entries, reserve_bytes
        self._used = self._registered = 0
        self._active = {}
        self._next = 1 + randbits(62)
        self._closed = False
        self._lock = Lock()

    def stats(self):
        with self._lock:
            return dict(exports=len(self._active), used_bytes=self._used, registered_bytes=self._registered,
                        quarantined=sum(e.unsafe for e in self._active.values()))

    def issue(self, token, ref, *, handle, registered_bytes):
        """Reserve actual MR charge including alignment and replication across rails."""
        with self._lock:
            if self._closed or self._next >= 1 << 63:
                raise PermissionError("rotate closed or exhausted export session")
            if type(registered_bytes) is not int or registered_bytes < ref.size:
                raise ValueError("registration charge smaller than payload")
            if (len(self._active) >= self._limit or self._used + ref.size > self._max_bytes
                    or self._registered + registered_bytes > self._max_registered):
                raise BufferError("owner READ export budget exhausted")
            resolved, permits = self._metadata.acquire(
                (token,), [(ref.key, ref.size, ref.digest)], handles=(handle,))
            store, authorized = resolved[0]
            generation = self._next
            self._next += 1
            entry = self._active[generation] = _Export(permits[0], ref.size, registered_bytes)
            self._used += ref.size
            self._registered += registered_bytes
            try:
                if ref != authorized:
                    raise PermissionError("owner READ version mismatch")
                if store.window_used + ref.size + self._reserve > store.window_bytes:
                    raise BufferError("owner READ export exceeds SDK working space")
                entry.lease = store.acquire_read(authorized)
                view = entry.lease.view
                if not view.readonly or not view.c_contiguous or view.nbytes != ref.size:
                    raise ValueError("expected an immutable contiguous full-object lease")
                if store.window_used + self._reserve > store.window_bytes:
                    raise BufferError("owner SDK reserve consumed concurrently")
                entry.permit.check()
                try:
                    seg = self._register(view, generation=generation, registered_bytes=registered_bytes)
                except (BindRejected, BindUnsupported):
                    raise
                except BaseException as exc:
                    self._quarantine(entry)
                    raise DrainError("source registration outcome unknown") from exc
                if not callable(getattr(seg, "revoke_and_drain", None)):
                    entry.segment = seg
                    self._quarantine(entry)
                    raise DrainError("missing hardware revocation callback")
                entry.segment = seg
                if (seg.read_only is not True or seg.isolated is not True or type(seg.registered_bytes) is not int
                        or seg.registered_bytes != registered_bytes or not isinstance(seg.descriptor, (bytes, str))
                        or not seg.descriptor):
                    raise PermissionError("invalid READ capability or registration charge")
                entry.permit.check()
                return dict(generation=generation, handle=handle, source_bytes=ref.size, descriptor=seg.descriptor)
            except BaseException:
                if not entry.unsafe:
                    self._retire(generation)
                raise

    def _quarantine(self, entry):
        self._closed = entry.unsafe = True
        _quarantined.append(self)

    def _retire(self, generation):
        entry = self._active[generation]
        if entry.unsafe:
            raise DrainError("unconfirmed source export requires external drain")
        try:
            if entry.segment is not None:
                _confirm_release(entry.segment.revoke_and_drain)
            if entry.lease is not None:
                _confirm_release(entry.lease.release)
            entry.permit.release()
        except BaseException as exc:
            self._quarantine(entry)
            raise DrainError("cannot return an unconfirmed source export") from exc
        self._used -= entry.size
        self._registered -= entry.registered
        del self._active[generation]

    def revoke(self, generation):
        with self._lock:
            if type(generation) is not int or generation not in self._active:
                raise PermissionError("unknown or retired READ generation")
            self._retire(generation)

    def close(self):
        with self._lock:
            self._closed = True
            for generation, entry in tuple(self._active.items()):
                if not entry.unsafe:
                    self._retire(generation)
            if self._active:
                raise DrainError("owner READ exports remain quarantined")
