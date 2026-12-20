"""Consumer-side replica of authenticated, immutable owner bindings."""

from dataclasses import dataclass
from threading import Lock


@dataclass(slots=True)
class _Scope:
    token: object
    revision: int
    bindings: dict
    numbers: set


def _records(records):
    result = {}
    seen = set()
    for number, key, size, digest in records:
        if (type(number) is not int or not 0 < number < 1 << 63 or number in seen
                or type(key) is not str or not key or key in result
                or type(size) is not int or not 0 < size < 1 << 63
                or type(digest) is not str or not digest):
            raise ValueError("invalid or duplicate owner binding")
        result[key] = (size, digest, number)
        seen.add(number)
    return result


class OwnerHandleTable:
    """One authenticated A/B session. No addresses or destination grants are stored here."""

    def __init__(self, *, max_entries, max_scopes=4096, max_request_ids=65536):
        if any(type(n) is not int or n < 1 for n in (max_entries, max_scopes, max_request_ids)):
            raise ValueError("expected positive metadata bounds")
        self._max_entries, self._max_scopes = max_entries, max_scopes
        self._limit = max_request_ids
        self._last = {}
        self._entries = 0
        self._active = {}
        self._lock = Lock()
        self._closed = False

    def install(self, request_id, generation, records):
        if (type(request_id) is not str or not request_id or type(generation) is not int or generation < 0):
            raise ValueError("invalid owner handle scope")
        bindings = _records(records)
        with self._lock:
            if self._closed or request_id in self._active or generation <= self._last.get(request_id, -1):
                raise PermissionError("consumer session closed, request active or generation stale")
            if request_id not in self._last and len(self._last) >= self._limit:
                raise BufferError("rotate the owner session before reusing request history")
            if len(self._active) >= self._max_scopes or self._entries + len(bindings) > self._max_entries:
                raise BufferError("owner handle table full")
            self._last[request_id] = generation
            scope = _Scope(object(), 0, bindings, {v[2] for v in bindings.values()})
            self._active[request_id] = scope
            self._entries += len(bindings)
            return scope.token

    def _state(self, request_id, token):
        state = self._active.get(request_id)
        if state is None or state.token is not token:
            raise PermissionError("expired consumer scope")
        return state

    def snapshot(self, request_id):
        with self._lock:
            scope = self._active.get(request_id)
            if scope is None:
                raise PermissionError("owner handles require a live request ID")
            return scope.token, scope.revision

    def update(self, request_id, scope, revision, *, add=(), remove=()):
        """Apply one ordered delta. Removing a binding requires its exact old handle."""
        additions, retired = _records(add), _records(remove)
        with self._lock:
            scope = self._state(request_id, scope)
            if type(revision) is not int or revision != scope.revision + 1:
                raise ValueError("owner binding delta out of sequence")
            current = scope.bindings
            if any(current.get(k) != value for k, value in retired.items()):
                raise PermissionError("stale owner binding")
            if any(k in current or v[2] in scope.numbers for k, v in additions.items()):
                raise ValueError("replace immutable keys only after retirement")
            size = self._entries + len(additions) - len(retired)
            if size > self._max_entries:
                raise BufferError("owner handle table full")
            for key in retired:
                scope.numbers.remove(current.pop(key)[2])
            scope.numbers.update(v[2] for v in additions.values())
            current.update(additions)
            scope.revision = revision
            self._entries = size

    def lookup(self, request_id, entries, *, snapshot=None):
        with self._lock:
            scope = self._active.get(request_id)
            if scope is None:
                raise PermissionError("owner handles require a live request ID")
            if snapshot is not None and snapshot != (scope.token, scope.revision):
                raise PermissionError("consumer bindings changed while waiting")
            handles = []
            for key, size, digest, *_ in entries:
                record = scope.bindings.get(key)
                if record is None or record[0] != size or record[1] != digest:
                    raise PermissionError("owner binding missing or version mismatch")
                handles.append(record[2])
            return handles

    def revoke(self, request_id, scope):
        with self._lock:
            scope = self._state(request_id, scope)
            del self._active[request_id]
            self._entries -= len(scope.bindings)
            scope.bindings.clear()
            scope.numbers.clear()

    def close(self):
        with self._lock:
            self._closed = True
            for scope in self._active.values():
                scope.bindings.clear()
                scope.numbers.clear()
            self._active.clear()
            self._last.clear()
            self._entries = 0
