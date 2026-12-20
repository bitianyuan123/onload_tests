"""Process-local grants for one authenticated owner connection. Never deserialize handles."""

from contextlib import ExitStack
from dataclasses import dataclass, field
from math import isfinite
from threading import Condition, Lock


@dataclass(eq=False, frozen=True, slots=True)
class OwnerScope:
    scope_id: str
    generation: int


@dataclass(slots=True)
class _Scope:
    token: OwnerScope
    store: object
    is_live: object
    entries: dict = field(default_factory=dict)
    active: int = 0
    revoked: bool = False


@dataclass(slots=True, eq=False)
class _Entry:
    scope: _Scope
    ref: object
    version: object
    active: int = 0
    revoked: bool = False


class _Permit:
    def __init__(self, table, entry):
        self._table = table
        self._entry = entry
        self._guard = None
        self._lock = Lock()

    @property
    def identity(self):
        return self._entry

    def acquire(self):
        entry = self._entry
        self._guard = entry.scope.store.acquire_cached_read_guard(entry.ref)
        self.check()

    def check(self):
        entry = self._entry
        scope = entry.scope
        if scope.is_live(entry.ref) is not True or scope.store.cached_read_version(entry.ref) != entry.version:
            raise PermissionError("owner grant expired or object version changed")
        with self._table._changed:
            if self._table._closed or scope.revoked or entry.revoked:
                raise PermissionError("owner metadata revoked")

    def release(self):
        with self._lock:
            entry = self._entry
            if entry is None:
                return
            if self._guard is not None:
                self._guard.release()
            with self._table._changed:
                entry.active -= 1
                entry.scope.active -= 1
                self._entry = self._guard = None
                if entry.revoked or entry.scope.revoked or self._table._closed:
                    self._table._changed.notify_all()


class OwnerMetadata:
    """B installs trusted ObjectRefs. Only locally issued scope handles can select them."""

    def __init__(self):
        self._changed = Condition(Lock())
        self._scopes = {}
        self._last = {}
        self._index = {}
        self._closed = False
        self._lease_caches = set()

    def attach_cache(self, cache):
        with self._changed:
            if self._closed:
                raise PermissionError("owner metadata closed")
            self._lease_caches.add(cache)

    def detach_cache(self, cache):
        with self._changed:
            self._lease_caches.discard(cache)

    def _release_idle(self, entries):
        with self._changed:
            caches = tuple(self._lease_caches)
        for cache in caches:
            cache.retire(entries)

    def _scope(self, token, *, draining=False):
        if self._closed or type(token) is not OwnerScope:
            raise PermissionError("invalid owner session or scope")
        scope = self._scopes.get(token.scope_id)
        if scope is None or scope.token is not token or (scope.revoked and not draining):
            raise PermissionError("foreign, retired or superseded owner scope")
        return scope

    def install(self, scope_id, generation, store, refs, *, is_live):
        if (type(scope_id) is not str or not scope_id or type(generation) is not int
                or generation < 0 or not callable(is_live)):
            raise ValueError("expected a scope, nonnegative generation and local authority")
        token = OwnerScope(scope_id, generation)
        scope = _Scope(token, store, is_live, active=1)
        with self._changed:
            if self._closed or scope_id in self._scopes or generation <= self._last.get(scope_id, -1):
                raise PermissionError("scope unavailable or stale generation")
            self._scopes[scope_id] = scope
        try:
            self._publish(scope, refs)
        except BaseException:
            with self._changed:
                if self._scopes.get(scope_id) is scope:
                    del self._scopes[scope_id]
            raise
        return token

    def append(self, token, refs):
        with self._changed:
            scope = self._scope(token)
            scope.active += 1
        self._publish(scope, refs)

    def _publish(self, scope, refs):
        entries = {}
        try:
            for ref in refs:
                if ref.key in entries or scope.is_live(ref) is not True:
                    raise PermissionError("duplicate or unauthorized owner object")
                guard = scope.store.acquire_cached_read_guard(ref)
                try:
                    entries[ref.key] = _Entry(scope, ref, scope.store.cached_read_version(ref))
                finally:
                    guard.release()
            with self._changed:
                self._scope(scope.token)
                if any(key in scope.entries for key in entries):
                    raise PermissionError("cannot replace or revive a key in this generation")
                scope.entries.update(entries)
                for key, entry in entries.items():
                    self._index.setdefault(key, {})[scope.token] = entry
                self._last[scope.token.scope_id] = scope.token.generation
        finally:
            with self._changed:
                scope.active -= 1
                if self._closed or scope.revoked:
                    self._changed.notify_all()

    def acquire(self, tokens, identities):
        """Resolve the complete batch under one lock, then validate local rights outside it."""
        tokens, identities = tuple(tokens), tuple(identities)
        if not tokens:
            raise PermissionError("missing authenticated owner scopes")
        permits = []
        resolved = []
        with self._changed:
            allowed = {self._scope(token).token for token in tokens}
            for key, size, digest in identities:
                candidates = self._index.get(key, {})
                entry = next((v for k, v in candidates.items() if k in allowed and not v.revoked), None)
                if entry is None or (entry.ref.size, entry.ref.digest) != (size, digest):
                    raise PermissionError("source outside authorized object versions")
                permits.append(_Permit(self, entry))
                resolved.append((entry.scope.store, entry.ref))
            for permit in permits:
                permit._entry.active += 1
                permit._entry.scope.active += 1
        with ExitStack() as cleanup:
            for permit in permits:
                cleanup.callback(permit.release)
            for permit in permits:
                permit.acquire()
            cleanup.pop_all()
        return resolved, permits

    def _remove(self, scope, keys):
        for key in keys:
            indexed = self._index[key]
            del indexed[scope.token]
            if not indexed:
                del self._index[key]
            scope.entries[key] = None  # Do not accept a delayed append after retirement.

    @staticmethod
    def _check_timeout(timeout_s):
        if type(timeout_s) not in (int, float) or not isfinite(timeout_s) or timeout_s < 0:
            raise ValueError("invalid owner drain timeout")

    def _drain(self, done, timeout_s):
        if not self._changed.wait_for(done, timeout_s):
            raise TimeoutError("owner grants revoked but still in use")

    def discard(self, token, refs, *, timeout_s=0):
        self._check_timeout(timeout_s)
        refs = tuple(refs)
        with self._changed:
            scope = self._scope(token)
            entries = {}
            for ref in refs:
                entry = scope.entries.get(ref.key)
                if entry is None or entry.ref != ref:
                    raise PermissionError("unknown or mismatched owner object")
                entries[ref.key] = entry
            for entry in entries.values():
                entry.revoked = True
            self._drain(lambda: not any(entry.active for entry in entries.values()), timeout_s)
        self._release_idle(entries.values())
        with self._changed:
            if not self._closed and not scope.revoked:
                self._remove(scope, [k for k, v in entries.items() if scope.entries[k] is v])

    def revoke(self, token, *, timeout_s=0):
        self._check_timeout(timeout_s)
        with self._changed:
            scope = self._scope(token, draining=True)
            scope.revoked = True
            self._drain(lambda: not scope.active, timeout_s)
            entries = tuple(scope.entries.values())
        self._release_idle(entries)
        with self._changed:
            if self._scopes.get(token.scope_id) is scope:
                self._remove(scope, [k for k, v in scope.entries.items() if v is not None])
                del self._scopes[token.scope_id]

    def close(self, *, timeout_s=0):
        self._check_timeout(timeout_s)
        with self._changed:
            self._closed = True
            self._drain(lambda: not any(s.active for s in self._scopes.values()), timeout_s)
            caches = tuple(self._lease_caches)
        for cache in caches:
            cache.close()
        with self._changed:
            self._index.clear()
            for scope in self._scopes.values():
                scope.entries.clear()
            self._scopes.clear()
            self._last.clear()
