"""One-shot P/D handoff of public manifests and independently owned private scopes."""

import hashlib
import json
import os
from contextlib import ExitStack
from threading import Lock
from types import MappingProxyType
from uuid import uuid4

_FORMAT = "hisparse.request.v1"


def _batch_size(store):
    enabled = os.getenv("HISPARSE_PD_BATCH_SCOPES", "1")
    if enabled not in ("0", "1"):
        raise ValueError("invalid HISPARSE_PD_BATCH_SCOPES")
    methods = ("seal_handoffs", "finish_adopted_handoffs", "claim_handoffs", "adopt_handoffs")
    if enabled == "0" or not all(callable(getattr(store, method, None)) for method in methods):
        return 1
    size = int(os.getenv("HISPARSE_PD_SCOPE_KEYS", "256"))
    if not 1 <= size <= 256:
        raise ValueError("invalid HISPARSE_PD_SCOPE_KEYS")
    return size


def _batches(keys, size):
    for first in range(0, len(keys), size):
        yield keys[first:first + size]


class _PublicGroup:
    def __init__(self, lookup, keys):
        self._cm = lookup.retain_group(keys)
        self.pages = self._cm.__enter__()
        self._pending = []

    def release(self):
        if self._cm is not None:
            cm, self._cm = self._cm, None
            try:
                cm.__exit__(None, None, None)
            except BaseException as exc:
                cause = exc
                while cause is not None and hasattr(cause, "logical_ref"):
                    self._pending.append(cause.logical_ref)
                    cause = cause.__context__
                raise
        while self._pending:
            self._pending[-1].release()
            self._pending.pop()


def _digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def _names(values):
    if not isinstance(values, (tuple, list)) or not all(isinstance(v, str) and v for v in values):
        raise ValueError("expected an ordered list of non-empty names")
    if len(set(values)) != len(values):
        raise ValueError("duplicate request table entry")
    return tuple(values)


def _identity(shards):
    return _digest({role: ref.to_dict() for role, ref in shards.items()})


def _public(store, keys, holds):
    if keys and len(holds) < len(keys):
        lookup = store.resolve_snapshot(keys)
        if not holds and callable(getattr(lookup, "retain_independent", None)):
            holds.update(lookup.retain_independent(keys))
        else:
            for key in keys:
                if key not in holds:
                    holds[key] = lookup.retain(key)
    return _digest([_identity(holds[key]) for key in keys])


def _drop(holds):
    while holds:
        key = next(reversed(holds))
        holds[key].release()
        del holds[key]


class HandoffPending(RuntimeError):
    """The outcome is unknown. Keep the handle alive and reconcile on this session."""

    def __init__(self, handle):
        super().__init__("P/D handoff not settled, retain the original handle")
        self.handle = handle


class RequestSender:
    def __init__(self, store, ticket):
        self.store, self.ticket = store, ticket
        self._batch = _batch_size(store)
        self._root = store.private_request()
        self._public = {}
        self._sources = {}
        self._tickets = [ticket]
        self._settled = False
        self._unpublished = True
        self._cancel_pending = False
        self._lock = Lock()

    def _publish(self, metadata, public_keys, private):
        if not isinstance(metadata, dict):
            raise ValueError("P/D metadata must be a JSON object")
        _digest(metadata)
        keys = _names(public_keys)
        generation = uuid4().hex
        groups = {}
        for role, (source, ref) in private.items():
            if not isinstance(role, str) or not role:
                raise ValueError("invalid private role")
            if source.store._parent is not self.store:
                raise ValueError("private source belongs to a different P session")
            groups.setdefault(source, {})[role] = ref
        self._sources = {uuid4().hex: owner for owner in groups}
        self._tickets.extend(self._sources)
        if keys and self._batch > 1:
            group = self._public[None] = _PublicGroup(self.store.resolve_snapshot(keys), keys)
            manifests = _digest([_identity(group.pages[key]) for key in keys])
        else:
            manifests = _public(self.store, keys, self._public)
        root = dict(
            format=_FORMAT,
            generation=generation,
            public=keys,
            metadata=metadata,
            manifests=manifests,
            parts=[],
        )
        with ExitStack() as stack:
            pool = None
            workers = int(os.getenv("HISPARSE_PD_OFFER_WORKERS", "1"))
            if workers not in (1, 2, 4):
                raise ValueError("invalid HISPARSE_PD_OFFER_WORKERS")
            if workers > 1 and self._batch > 1 and len(groups) > 1:
                from concurrent.futures import ThreadPoolExecutor
                pool = stack.enter_context(ThreadPoolExecutor(workers, thread_name_prefix="pd-offer"))
            for batch in _batches(tuple(self._sources), self._batch):
                entries = {}
                for child in batch:
                    source = self._sources[child]
                    refs = groups[source]
                    entries[child] = source, refs, dict(generation=generation, part=len(root["parts"]))
                    root["parts"].append([child, _identity(refs)])
                if len(entries) == 1:
                    name, (owner, values, meta) = next(iter(entries.items()))
                    owner.seal_handoff(name, values, meta, parent_ticket=self.ticket)
                else:
                    options = {"executor": pool} if pool is not None else {}
                    self.store.seal_handoffs(entries, parent_ticket=self.ticket, **options)
        try:
            self._root.seal_handoff(self.ticket, {}, root)
        finally:
            self._unpublished = self._root.store._sealed_ticket is None

    def _finish(self, *, adopted=False):
        if adopted and self._batch > 1:
            for keys in _batches(tuple(self._sources), self._batch):
                self.store.finish_adopted_handoffs({k: self._sources[k] for k in keys})
                for key in keys:
                    del self._sources[key]
        for child in reversed(tuple(self._sources)):
            owner = self._sources[child]
            if owner.store._sealed_ticket is None:
                owner.close()
            else:
                if self.store.handoff_status(child) in ("missing", "offered"):
                    owner.cancel_handoff(child)
                owner.finish_handoff(child)
            del self._sources[child]
        if not self._unpublished:
            self._root.finish_handoff(self.ticket)
        _drop(self._public)
        self._settled = True

    def poll(self):
        with self._lock:
            if self._unpublished or self._cancel_pending:
                if self._cancel():
                    return True
            if not self._settled:
                status = self.store.handoff_status(self.ticket)
                if status not in ("acked", "aborted", "cancelled"):
                    return False
                self._finish(adopted=status == "acked")
            return True

    def cancel(self):
        with self._lock:
            return self._cancel()

    def _cancel(self):
        if self._settled:
            return True
        if not self._unpublished:
            self._cancel_pending = True
            won = self._root.cancel_handoff(self.ticket)
            self._cancel_pending = False
            if not won:
                return False
        self._finish()
        return True

    def purge_offline(self):
        if not self._settled:
            raise BufferError("unsettled request")
        self.store.purge_handoffs_offline(self._tickets)

    def close(self):
        if not self.poll() and not self.cancel() and not self.poll():
            raise BufferError("D owns the handoff, wait for its receipt")


def publish_request(store, ticket, *, metadata, public_keys, private):
    """Publish the root last. Each source must be exclusively transferable as a whole."""
    sender = RequestSender(store, ticket)
    try:
        sender._publish(metadata, public_keys, private)
    except BaseException:
        try:
            if not sender.cancel():
                raise BufferError("publication may have been claimed")
        except BaseException as exc:
            raise HandoffPending(sender) from exc
        raise
    return sender


class RequestClaim:
    def __init__(self, store, ticket, nonce):
        self._store, self.ticket, self._nonce = store, ticket, nonce
        self._batch = _batch_size(store)
        self._root = None
        self._children = {}
        self._claiming = ()
        self._pending = None
        self._held = {}
        self._public = {}
        self._bindings = {}
        self._phase = "opening"
        self._lock = Lock()

    def _claim(self, ticket):
        self._pending = ticket
        try:
            parent = None if ticket == self.ticket else self.ticket
            result = self._store.claim_handoff(ticket, self._nonce, parent_ticket=parent)
        except Exception as exc:
            if _definite_rejection(exc):
                self._pending = None
            raise
        self._pending = None
        return result

    def _open(self):
        with self._lock:
            if self._phase == "ready":
                return self
            if self._phase != "opening":
                raise RuntimeError("handoff already completing")
            if self._root is None:
                self._root = self._claim(self.ticket)
            root = self._root.metadata
            if (
                self._root.shards
                or root.get("format") != _FORMAT
                or not isinstance(root.get("metadata"), dict)
                or not isinstance(root.get("parts"), list)
                or not isinstance(root.get("generation"), str)
                or not root["generation"]
            ):
                raise ValueError("invalid request snapshot")
            self.metadata = root["metadata"]
            self.generation = root["generation"]
            self.public_keys = _names(root["public"])
            if _public(self._store, self.public_keys, self._public) != root["manifests"]:
                raise ValueError("public manifest changed during handoff")
            self.public = MappingProxyType({k: MappingProxyType(dict(v)) for k, v in self._public.items()})
            parts = root["parts"]
            tickets = _names([t for t, _ in parts])
            if self.ticket in tickets:
                raise ValueError("recursive handoff")
            missing = [key for key in tickets if key not in self._children]
            for keys in _batches(missing, self._batch):
                if len(keys) == 1:
                    self._children[keys[0]] = self._claim(keys[0])
                else:
                    self._claiming = tuple(keys)
                    self._children.update(self._store.claim_handoffs(keys, self._nonce, parent_ticket=self.ticket))
                    self._claiming = ()
            refs, bindings = {}, {}
            for i, (key, identity) in enumerate(parts):
                claim = self._children[key]
                if (
                    claim.metadata != dict(generation=self.generation, part=i)
                    or not claim.shards
                    or not refs.keys().isdisjoint(claim.shards)
                    or _identity(claim.shards) != identity
                ):
                    raise ValueError("invalid or duplicate private request entries")
                refs.update(claim.shards)
                bindings.update(dict.fromkeys(claim.shards, claim.store))
            self.shards = MappingProxyType(refs)
            self._bindings = bindings
            self._phase = "ready"
            return self

    def store_for(self, role):
        return self._bindings[role]

    def detach_public(self, key):
        with self._lock:
            if self._phase not in ("ready", "acked"):
                raise RuntimeError("request table is not available")
            return self._public.pop(key)

    def ack(self):
        """After complete local installation, transfer all scopes before releasing P."""
        with self._lock:
            if self._phase == "acked":
                return
            if self._phase not in ("ready", "adopting", "confirming"):
                raise RuntimeError("cannot acknowledge this request")
            self._phase = "adopting"
            pending = [key for key in self._children if key not in self._held]
            for keys in _batches(pending, self._batch):
                if len(keys) == 1:
                    self._held[keys[0]] = self._children[keys[0]].adopt()
                else:
                    adopted = self._store.adopt_handoffs(self._children[key] for key in keys)
                    if set(adopted) != set(keys):
                        raise RuntimeError("incomplete adoption receipt")
                    self._held.update(adopted)
            self._phase = "confirming"
            self._root.ack()
            self._phase = "acked"

    def _forget(self):
        with _registry_lock:
            if self._store._pd_imports.get(self.ticket) is self:
                del self._store._pd_imports[self.ticket]

    def abort(self):
        with self._lock:
            if self._phase == "aborted":
                return
            if self._phase in ("confirming", "acked", "releasing", "released"):
                raise BufferError("finish the outstanding ACK and release the table")
            if self._pending is not None:
                pending = self._pending
                item = self._claim(pending)
                if pending == self.ticket:
                    self._root = item
                else:
                    self._children[pending] = item
            for key in self._claiming:
                if key not in self._children:
                    try:
                        self._children[key] = self._claim(key)
                    except Exception as exc:
                        if not _definite_rejection(exc):
                            raise
            self._claiming = ()
            self._phase = "aborting"
            for key, child in self._children.items():
                if key not in self._held and (getattr(child, "adoption_pending", False)
                                              or getattr(child, "adoption_started", False)):
                    self._held[key] = child.adopt()
                if key in self._held:
                    self._held[key].release()
                else:
                    child.abort()
            _drop(self._public)
            if self._root is not None:
                self._root.abort()
            self._phase = "aborted"
            self._forget()

    def release(self):
        with self._lock:
            if self._phase == "released":
                return
            if self._phase not in ("acked", "releasing"):
                raise BufferError("request admission not acknowledged")
            self._phase = "releasing"
            bulk = getattr(self._store, "release_adopted_handoffs", None)
            for keys in _batches(tuple(self._held), self._batch):
                if callable(bulk) and len(keys) > 1:
                    bulk([self._held[key] for key in keys])
                else:
                    for key in keys:
                        self._held[key].release()
            _drop(self._public)
            self._phase = "released"
            self._forget()


_registry_lock = Lock()


def _definite_rejection(error):
    return (
        isinstance(error, (KeyError, ValueError, TypeError, PermissionError))
        or type(error).__name__ == "CommitConflict"
    )


def claim_request(store, ticket, nonce):
    """Retry ambiguous control responses on this same live session with the same nonce."""
    with _registry_lock:
        registry = vars(store).setdefault("_pd_imports", {})
        if ticket not in registry:
            registry[ticket] = RequestClaim(store, ticket, nonce)
        receiver = registry[ticket]
        if receiver._nonce != nonce:
            raise ValueError("different claimant in this session")
    try:
        return receiver._open()
    except Exception as exc:
        if not _definite_rejection(exc):
            raise HandoffPending(receiver) from exc
        try:
            receiver.abort()
        except Exception as failure:
            raise HandoffPending(receiver) from failure
        raise
