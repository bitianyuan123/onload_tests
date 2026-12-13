"""Bind a DataSystem owner service to allocation-scoped, registered WRITE queues."""

from threading import Lock
from time import monotonic

from .multirail import PostRejected, _optional_method
from .ops import DrainError, _quarantined


_registered_groups = set()
_registered_lock = Lock()


class DataSystemPoolEndpoint:
    """Instantiate on B for one authenticated client session and its allowed rails."""

    def __init__(self, limits, *, resolve_object, bind_registered_group):
        self._limits = dict(limits)
        self._resolve = resolve_object
        self._bind = bind_registered_group

    def limits(self, rail):
        return self._limits[rail]

    def acquire_verified_source(self, key, size, digest):
        store, ref = self._resolve(key)
        if (ref.key, ref.size, ref.digest) != (key, size, digest):
            raise ValueError("requested source differs from the authorized object version")
        # The owner SDK pins the local immutable buffer and verifies the bytes under its window budget.
        return _PinnedSource(self, store.acquire_read(ref))


class _PinnedSource:
    def __init__(self, endpoint, read):
        self._endpoint = endpoint
        self._read = read
        self._lock = Lock()
        self._group = None

    def bind(self, export, *, rails):
        if not rails or len(set(rails)) != len(rails) or set(rails) - self._endpoint._limits.keys():
            raise PermissionError("connections outside this owner session")
        with self._lock:
            if self._read is None or self._group is not None:
                raise ValueError("source lease is closed or already bound")
            backend = self._endpoint._bind(self._read.view, export, rails=rails)
            self._group = _PoolGroup(self, backend)
            with _registered_lock:
                _registered_groups.add(self._group)
            return self._group

    def release(self):
        with self._lock:
            if self._group is not None:
                raise BufferError("pool source still has a registered write group")
            if self._read is not None:
                self._read.release()
                self._read = None


class _PoolGroup:
    def __init__(self, source, backend):
        self._source = source
        self._backend = backend
        self._pending = {}
        self._drained = True
        self._uncertain = False

    def post(self, rail, wr_id, src_sges, dst_offset):
        with self._source._lock:
            self._post(rail, wr_id, src_sges, dst_offset)

    def post_batch(self, writes):
        with self._source._lock:
            for i, (rail, wr_id, src_sges, dst_offset) in enumerate(writes):
                try:
                    self._post(rail, wr_id, src_sges, dst_offset)
                except PostRejected as exc:
                    return i, str(exc)
            return len(writes), None

    def _post(self, rail, wr_id, src_sges, dst_offset):
        if self._backend is None or self._uncertain or wr_id in self._pending:
            raise PostRejected("invalid pool write group or WR ID")
        try:
            if self._backend.post(rail, wr_id, src_sges, dst_offset) is not None:
                raise DrainError("pool WR acceptance was not confirmed")
        except PostRejected:
            raise
        except BaseException:
            self._uncertain = True
            raise
        self._pending[wr_id] = rail
        self._drained = False

    def wait_completions(self, *, timeout_s):
        with self._source._lock:
            return self._reap(timeout_s)

    def finish_completions(self, *, timeout_s):
        deadline = monotonic() + timeout_s
        with self._source._lock:
            batch = self._reap(timeout_s)
            if not self._pending:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise TimeoutError("owner drain deadline expired")
                self._fence(remaining)
            return batch, self._drained

    def _reap(self, timeout_s):
        if not self._pending or self._uncertain:
            raise DrainError("pool write group has no known completions to reap")
        try:
            batch = tuple(self._backend.wait_completions(timeout_s=timeout_s))
            for event in batch:
                if self._pending.pop(event.wr_id) != event.rail:
                    raise ValueError("unexpected rail in pool completion")
            return batch
        except BaseException:
            self._uncertain = True
            raise

    def wait_visible(self, *, timeout_s):
        with self._source._lock:
            self._fence(timeout_s)

    def _fence(self, timeout_s):
        if self._pending or self._uncertain:
            raise DrainError("pool WRs have not drained")
        if self._backend.wait_visible(timeout_s=timeout_s) is not None:
            raise DrainError("pool transport fence did not confirm delivery")
        self._drained = True

    def release(self):
        with self._source._lock:
            if self._backend is None:
                return
            if self._uncertain or not self._drained:
                raise BufferError("cannot release the pool registration before drain")
            self._backend.release()
            self._backend = None
            self._source._group = None
            with _registered_lock:
                _registered_groups.discard(self)


class RegisteredRailTransport:
    """Instantiate on A with an authenticated owner proxy and a local allocation exporter."""

    def __init__(self, owner_endpoint, export_destination):
        self._owner = owner_endpoint
        self._export = export_destination

    def limits(self, rail):
        return self._owner.limits(rail)

    def acquire_verified_source(self, key, size, digest):
        return _SourceProxy(self._owner.acquire_verified_source(key, size, digest), self._export)


class _SourceProxy:
    def __init__(self, source, export):
        self._source = source
        self._export = export

    def prepare_group(self, destination, *, stream, rails):
        target = self._export(destination, stream=stream, rails=rails)
        remote = None
        try:
            remote = self._source.bind(target.descriptor, rails=rails)
            return _RegisteredGroup(remote, target)
        except BaseException:
            if remote is not None:
                try:
                    remote.release()
                except BaseException:
                    _quarantined.append((remote, target, self))
                    raise DrainError("bound group cleanup could not be confirmed")
            try:
                target.release()
            except BaseException:
                _quarantined.append(target)
                raise RuntimeError("destination export release was not confirmed")
            raise

    def release(self):
        self._source.release()


class _RegisteredGroup:
    def __init__(self, remote, target):
        self._remote = remote
        self._target = target
        self._owner_drained = False
        self._post_many = _optional_method(remote, "post_batch")
        self.post_batch = self._post_batch if callable(self._post_many) else None
        self._finish = _optional_method(remote, "finish_completions")
        self.wait_final_completions = self._finish_completions if callable(self._finish) else None

    def _finish_completions(self, *, timeout_s):
        batch, drained = self._finish(timeout_s=timeout_s)
        if type(drained) is not bool:
            raise DrainError("invalid owner drain acknowledgement")
        self._owner_drained = drained
        return batch

    def _post_batch(self, writes):
        self._owner_drained = False
        return self._post_many(writes)

    def post(self, rail, wr_id, src_sges, dst_offset):
        self._owner_drained = False
        return self._remote.post(rail, wr_id, src_sges, dst_offset)

    def wait_completions(self, *, timeout_s):
        return self._remote.wait_completions(timeout_s=timeout_s)

    def wait_visible(self, *, timeout_s):
        deadline = monotonic() + timeout_s
        if not self._owner_drained and self._remote.wait_visible(timeout_s=timeout_s) is not None:
            raise RuntimeError("owner transport drain was not confirmed")
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("deadline expired before consumer visibility")
        return self._target.wait_visible(timeout_s=remaining)

    def release(self):
        if self._remote is not None:
            self._remote.release()
            self._remote = None
        self._target.release()
