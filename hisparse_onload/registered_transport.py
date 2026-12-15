"""Bind a DataSystem owner service to allocation-scoped, registered WRITE queues."""

from threading import Lock
from time import monotonic

from .host_cache_transport import HostSlot
from .multirail import Completion, PostRejected, _optional_method
from .ops import DrainError, _quarantined


_registered_groups = set()
_registered_lock = Lock()


def _confirm_release(release):
    if release() is not None:
        raise DrainError("release was not confirmed")


class BindRejected(PermissionError):
    """Owner acknowledged refusal and holds no registration for this attempt."""


class BindUnsupported(NotImplementedError):
    """Owner confirmed this capability is unavailable before creating a group."""


class DataSystemPoolEndpoint:
    """Instantiate on B for one authenticated client session and its allowed rails."""

    def __init__(self, limits, *, resolve_object, bind_registered_group, post_chain=1, posted_length_on_zero=False):
        if type(post_chain) is not int or not 1 <= post_chain <= 32:
            raise ValueError("post_chain must be in [1, 32]")
        if type(posted_length_on_zero) is not bool:
            raise ValueError("posted_length_on_zero must be boolean")
        self.post_chain = post_chain
        self.posted_length_on_zero = posted_length_on_zero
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
        self._uncertain = False

    def bind(self, export, *, rails):
        if not rails or len(set(rails)) != len(rails) or set(rails) - self._endpoint._limits.keys():
            raise BindRejected("connections outside this owner session")
        with self._lock:
            if self._read is None or self._group is not None or self._uncertain:
                raise DrainError("source lease is closed or already bound")
            try:
                backend = self._endpoint._bind(self._read.view, export, rails=rails)
            except NotImplementedError as exc:
                raise BindUnsupported(str(exc)) from exc
            except (PermissionError, ValueError, TypeError, PostRejected) as exc:
                raise BindRejected(str(exc)) from exc
            except BaseException as exc:
                self._uncertain = True
                _quarantined.append(self)
                raise DrainError("pool registration outcome is unresolved") from exc
            self._group = _PoolGroup(self, backend)
            with _registered_lock:
                _registered_groups.add(self._group)
            return self._group

    def release(self):
        with self._lock:
            if self._group is not None or self._uncertain:
                raise BufferError("pool source still has a registered write group")
            if self._read is not None:
                try:
                    _confirm_release(self._read.release)
                except BaseException:
                    self._uncertain = True
                    _quarantined.append(self)
                    raise
                self._read = None


class _PoolGroup:
    def __init__(self, source, backend):
        self._source = source
        self._backend = backend
        self._pending = {}
        self.posted_length_on_zero = source._endpoint.posted_length_on_zero
        self.zero_length_cqes = 0
        self._drained = True
        self._uncertain = False

    def post(self, rail, wr_id, src_sges, dst_offset):
        with self._source._lock:
            self._post(rail, wr_id, src_sges, dst_offset)

    def post_batch(self, writes):
        with self._source._lock:
            if self._source._endpoint.post_chain > 1:
                return self._post_chains(writes)
            for i, (rail, wr_id, src_sges, dst_offset) in enumerate(writes):
                try:
                    self._post(rail, wr_id, src_sges, dst_offset)
                except PostRejected as exc:
                    return i, str(exc)
            return len(writes), None

    def _post_chains(self, writes):
        start = 0
        limit = self._source._endpoint.post_chain
        while start < len(writes):
            if self._backend is None or self._uncertain:
                return start, "invalid pool write group"
            end = start
            ranges = 0
            pending = {}
            while end < min(start + limit, len(writes)):
                rail, wr_id, sges, _ = writes[end]
                if rail != writes[start][0] or ranges + len(sges) > 256:
                    break
                if not 0 < len(sges) <= 255 or wr_id in self._pending or wr_id in pending:
                    return start, "invalid SGE count or duplicate WR ID"
                posted = sum(n for _, n in sges) if self.posted_length_on_zero else None
                pending[wr_id] = rail, posted
                ranges += len(sges)
                end += 1
            if end == start:
                return start, "too many source SGEs"
            try:
                if end == start + 1:
                    self._post(*writes[start])
                    start = end
                    continue
                accepted, rejection = self._backend.post_chain(writes[start:end])
                if (type(accepted) is not int or not 0 <= accepted <= end - start
                        or (accepted == end - start and rejection is not None)
                        or (accepted < end - start and not isinstance(rejection, str))):
                    raise DrainError("pool chain acceptance was not confirmed")
            except PostRejected as exc:
                return start, str(exc)
            except BaseException:
                self._uncertain = True
                raise
            if accepted:
                self._drained = False
                if rejection is None:
                    self._pending.update(pending)
                else:
                    for _, wr_id, _, _ in writes[start:start + accepted]:
                        self._pending[wr_id] = pending[wr_id]
                start += accepted
            if rejection is not None:
                return start, rejection
        return start, None

    def _post(self, rail, wr_id, src_sges, dst_offset):
        if self._backend is None or self._uncertain or wr_id in self._pending:
            raise PostRejected("invalid pool write group or WR ID")
        posted = sum(n for _, n in src_sges) if self.posted_length_on_zero else None
        try:
            if self._backend.post(rail, wr_id, src_sges, dst_offset) is not None:
                raise DrainError("pool WR acceptance was not confirmed")
        except PostRejected:
            raise
        except BaseException:
            self._uncertain = True
            raise
        self._pending[wr_id] = rail, posted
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
            batch = []
            for event in self._backend.wait_completions(timeout_s=timeout_s):
                rail, posted = self._pending.pop(event.wr_id)
                if rail != event.rail:
                    raise ValueError("unexpected rail in pool completion")
                if (self.posted_length_on_zero and type(event.status) is int and event.status == 0
                        and type(event.completed_bytes) is int and event.completed_bytes == 0):
                    event = Completion(event.wr_id, rail, posted)
                    self.zero_length_cqes += 1
                batch.append(event)
            return tuple(batch)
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
            try:
                _confirm_release(self._backend.release)
            except BaseException:
                self._uncertain = True
                raise
            self._backend = None
            self._source._group = None
            with _registered_lock:
                _registered_groups.discard(self)


class RegisteredRailTransport:
    """Instantiate on A with an authenticated owner proxy and a local allocation exporter."""

    def __init__(self, owner_endpoint, export_destination):
        self._owner = owner_endpoint
        self.fill_host_slot = _optional_method(owner_endpoint, "fill_host_slot")
        self._export = export_destination

    def limits(self, rail):
        return self._owner.limits(rail)

    def register_host_slab(self, slab, *, rails):
        register = _optional_method(self._export, "register_host_slab")
        if register is None:
            raise NotImplementedError("destination exporter lacks persistent URMA host registration")
        return register(slab, rails=rails)

    def _export_bound(self, dst, *, stream, rails):
        if isinstance(dst, HostSlot):
            if dst.registration.provider.transport is not self or stream is not None:
                raise PermissionError("host slot outside this transport session")
            return dst.export(rails)
        return self._export(dst, stream=stream, rails=rails)

    def acquire_verified_source(self, key, size, digest):
        return _SourceProxy(self._owner.acquire_verified_source(key, size, digest), self._export_bound)


class _SourceProxy:
    def __init__(self, source, export):
        self._source = source
        self._export = export
        self._uncertain = False

    def prepare_group(self, destination, *, stream, rails):
        if self._uncertain:
            raise DrainError("owner binding outcome is unresolved")
        if self._source is None:
            raise ValueError("owner source has been released")
        target = self._export(destination, stream=stream, rails=rails)
        remote = None
        try:
            descriptor = getattr(target, "descriptor", None)
            if descriptor is None or not all(callable(getattr(target, method, None))
                                             for method in ("wait_visible", "release")):
                raise TypeError("export_destination must return a descriptor, wait_visible and release")
            try:
                remote = self._source.bind(descriptor, rails=rails)
                if remote is None:
                    raise DrainError("owner did not acknowledge the registered group")
            except (BindRejected, BindUnsupported):
                raise
            except BaseException as exc:
                self._uncertain = True
                _quarantined.append((self, target, destination, stream))
                raise DrainError("owner binding outcome is unresolved") from exc
            return _RegisteredGroup(remote, target, destination, stream)
        except BaseException:
            if self._uncertain:
                raise
            if remote is not None:
                try:
                    _confirm_release(remote.release)
                except BaseException:
                    self._uncertain = True
                    _quarantined.append((remote, target, destination, stream, self))
                    raise DrainError("bound group cleanup could not be confirmed")
            try:
                _confirm_release(target.release)
            except BaseException:
                _quarantined.append((target, destination, stream))
                raise DrainError("destination export release was not confirmed")
            raise

    def release(self):
        if self._uncertain:
            raise BufferError("cannot release a source with an unresolved binding")
        if self._source is not None:
            try:
                _confirm_release(self._source.release)
            except BaseException:
                self._uncertain = True
                _quarantined.append(self)
                raise
            self._source = None


class _RegisteredGroup:
    def __init__(self, remote, target, destination=None, stream=None):
        self._remote = remote
        self._target = target
        self._owner_drained = False
        self._release_failed = False
        self._allocation = destination, stream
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
        self._require_registered()
        self._owner_drained = False
        return self._post_many(writes)

    def post(self, rail, wr_id, src_sges, dst_offset):
        self._require_registered()
        self._owner_drained = False
        return self._remote.post(rail, wr_id, src_sges, dst_offset)

    def _require_registered(self):
        if self._remote is None or self._release_failed:
            raise PostRejected("registered group is unavailable")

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
        if self._release_failed:
            raise DrainError("registered group release is unresolved")
        try:
            if self._remote is not None:
                _confirm_release(self._remote.release)
                self._remote = None
            if self._target is not None:
                _confirm_release(self._target.release)
                self._target = None
        except BaseException:
            self._release_failed = True
            _quarantined.append(self)
            raise
        self._allocation = None
