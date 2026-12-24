"""Private decode control plane. One endpoint per authenticated peer session."""

import re
from collections import Counter
from dataclasses import dataclass, field
from hashlib import sha256
from mmap import PAGESIZE
from threading import Lock
from time import perf_counter_ns
from uuid import uuid4

from .ops import DrainError, _quarantined


def rounded(size):
    if type(size) is not int or not 0 < size < 1 << 63:
        raise ValueError("invalid append capacity")
    return (size + PAGESIZE - 1) // PAGESIZE * PAGESIZE


@dataclass(repr=False)
class _OwnerWindow:
    lease: object
    request: object
    window: object
    limit: int
    lock: object = field(default_factory=Lock)
    sealed: int = 0
    retired: bool = False
    last_seal: tuple = ()


class AppendOwner:
    """The site authenticates the session and fences it before disconnect cleanup."""

    def __init__(self, arena, *, session, authorize_scope, open_window, store=None):
        if type(session) is not str or not session or (store is not None and store.durable):
            raise ValueError("expected volatile owner and authenticated session")
        self.arena, self.session = arena, session
        self.authorize, self.open_window, self.store = authorize_scope, open_window, store
        self._live = {}
        self._lock = Lock()
        self._closed = False

    def _reserve(self, scope, size, mode):
        if (type(scope) is not str or not re.fullmatch(r"hs1\.[a-f0-9]{64}\.m\.private-d1\.[a-f0-9]{64}", scope)
                or mode not in ("private", "owner") or self.authorize(scope) is not True):
            raise PermissionError("unauthorized append scope")
        capacity = rounded(size)
        with self._lock:
            if self._closed or scope in self._live:
                raise PermissionError("closed session or duplicate writer")
            if mode == "owner" and (self.store is None or not self.store._private_data_receipts):
                raise PermissionError("owner sealing requires a fresh D1 store")
            request = self.store.private_request() if mode == "owner" else None
            lease = window = None
            try:
                lease = self.arena.reserve(request.store._source_scope if request else scope, capacity)
                window = self.open_window(lease.view, generation=lease.generation, logical_bytes=size)
                ticket = window.ticket.to_dict()
            except DrainError:
                if lease is not None:
                    self._live[scope] = _OwnerWindow(lease, request, window, size, retired=True)
                    self._quarantine(lease)
                raise
            except BaseException:
                try:
                    if window is not None:
                        window.close()
                    if request:
                        request.close()
                    if lease is not None:
                        lease.close(generation=lease.generation, drained=True)
                except BaseException as exc:
                    if lease is not None:
                        self._live[scope] = _OwnerWindow(lease, request, window, size, retired=True)
                        self._quarantine(lease)
                    raise DrainError("append admission rollback unconfirmed") from exc
                raise
            self._live[scope] = _OwnerWindow(lease, request, window, size)
            return dict(ticket=ticket, generation=lease.generation)

    @staticmethod
    def _quarantine(lease):
        try:
            lease.close(generation=lease.generation, drained=False)
        except BufferError:
            pass

    def _release(self, scope, w):
        w.retired = True
        try:
            if w.window is None:
                raise DrainError("registration state unknown")
            w.window.close()
            if w.request:
                w.request.close(batch_size=64)
            w.lease.close(generation=w.lease.generation, drained=True)
        except BaseException as exc:
            self._quarantine(w.lease)
            raise DrainError("owner release unconfirmed") from exc
        with self._lock:
            del self._live[scope]

    def __call__(self, message):
        fields = dict(message)
        op, scope = fields.pop("op"), fields.pop("scope")
        nonce = fields.pop("nonce")
        if (fields.pop("session") != self.session or type(nonce) is not str
                or not re.fullmatch("[0-9a-f]{32}", nonce)):
            raise PermissionError("invalid append session")
        if op == "reserve" and fields.keys() == {"size", "mode"}:
            return dict(nonce=nonce, **self._reserve(scope, **fields))
        generation = fields.pop("generation")
        with self._lock:
            w = self._live.get(scope)
        if w is None or type(generation) is not int or generation != w.lease.generation:
            raise PermissionError("stale append grant")
        with w.lock:
            if w.retired:
                raise PermissionError("retired append grant")
            if op == "seal" and fields.keys() == {"offset", "size"}:
                offset, size = fields["offset"], fields["size"]
                if (w.request is None or self.authorize(scope) is not True or type(offset) is not int
                        or offset < 0 or type(size) is not int or not 0 < size <= w.limit - offset):
                    raise PermissionError("unfrozen or invalid append range")
                if w.last_seal and w.last_seal[:2] == (offset, size):
                    return dict(nonce=nonce, **w.last_seal[2])
                if offset != w.sealed:
                    raise PermissionError("seal must extend the confirmed prefix")
                start = perf_counter_ns()
                w.window.acquire_visible(offset, size)
                ref, = w.lease.seal(w.request.store, [(f"append-{offset}", offset, size)], generation=generation)
                if ref.size != size:
                    raise ValueError("short private receipt")
                w.sealed += size
                receipt = dict(sealed=w.sealed, digest=ref.digest, commit_ns=perf_counter_ns()-start)
                w.last_seal = offset, size, receipt
                return dict(nonce=nonce, **receipt)
            if op == "release" and fields.keys() == {"length", "verify", "abort"}:
                length, verify, abort = fields["length"], fields["verify"], fields["abort"]
                if (type(length) is not int or not 0 <= length <= w.limit or type(verify) is not bool
                        or type(abort) is not bool or (w.request and not abort and w.sealed != length)):
                    raise ValueError("unconfirmed owner prefix")
                if verify and length:
                    w.window.acquire_visible(0, length)
                digest = sha256(w.lease.view[:length]).hexdigest() if verify else None
                self._release(scope, w)
                return dict(nonce=nonce, released=True, digest=digest)
            raise ValueError("unknown append operation")

    def disconnect(self, *, fenced):
        """fenced=True requires out-of-band completion and peer revocation, never a timeout."""
        with self._lock:
            self._closed = True
            live = tuple(self._live.items())
        for scope, w in live:
            with w.lock:
                with self._lock:
                    if self._live.get(scope) is not w:
                        continue
                if fenced is True:
                    self._release(scope, w)
                else:
                    w.retired = True
                    self._quarantine(w.lease)
        if live and fenced is not True:
            raise DrainError("unfenced append windows retained")


class Binding:
    def __init__(self, writer, view, binder, *, live=None):
        self.writer, self.view, self.binder = writer, view, binder
        self.reader = self.target_key = self.target = None
        self.live = live

    def read(self, spans, target, *, kind, stream):
        from .pull_transport import _target_key
        if self.live and self.live() is not True:
            raise PermissionError("append READ generation expired")
        key = kind, _target_key(target, stream)
        if key != self.target_key:
            if self.reader is not None:
                self.reader.close()
                self.reader = self.target_key = None
            self.reader, self.generation = self.binder(self.view, target, kind=kind, stream=stream)
            self.target, self.target_key = target, key
        result = self.reader.read(spans, generation=self.generation, fanout=kind == "gpu")
        if self.live and self.live() is not True:
            raise PermissionError("append READ grant revoked in flight")
        return result, self.reader.rails

    def close(self):
        if self.reader is not None:
            self.reader.close()
        self.view.close()
        self.writer.close()


class AppendProvider:
    """Use a thread-safe authenticated exchange. No control messages on the per-step data path."""

    hardware = True

    def __init__(self, exchange, *, session, queues, importer, binder, write_library, is_live,
                 step_rpc_count=None, **options):
        self._stats_lock = Lock()
        self._calls = Counter()
        self._external = step_rpc_count
        self.exchange, self.session = exchange, session
        self.queues, self.importer, self.binder = queues, importer, binder
        self.lib, self.live, self.options = write_library, is_live, options

    def bind(self, ticket, source, generation, scope):
        from .append_urma import AppendReadView, AppendTicket, bind_append_window
        t = AppendTicket.from_dict(ticket)
        view = AppendReadView(t, self.importer, generation=generation)
        try:
            writer = bind_append_window(t, source, queues=self.queues(scope), write_library=self.lib,
                                        generation=generation, is_live=lambda g: self.live(scope, g), **self.options)
        except BaseException:
            view.close()
            raise
        return Binding(writer, view, self.binder, live=lambda: self.live(scope, generation))

    def control_snapshot(self):
        with self._stats_lock:
            calls = self._calls.copy()
        if self._external:
            value = self._external()
            if type(value) is not int or value < 0:
                raise ValueError("invalid external control accounting")
            calls["external"] = value
        return calls

    def _call(self, scope, op, **fields):
        with self._stats_lock:
            self._calls[op] += 1
        nonce = uuid4().hex
        reply = self.exchange(dict(session=self.session, nonce=nonce, scope=scope, op=op, **fields))
        if type(reply) is not dict or reply.get("nonce") != nonce:
            raise PermissionError("uncorrelated append acknowledgement")
        return reply

    def reserve(self, scope, size, mode, source):
        reply = self._call(scope, "reserve", size=size, mode=mode)
        ticket, g = reply["ticket"], reply["generation"]
        if (ticket["logical_bytes"] != size or ticket["capacity"] != rounded(size)
                or type(g) is not int or g <= 0 or ticket["generation"] != g):
            raise PermissionError("wrong append window")
        try:
            return self.bind(ticket, source, g, scope), g
        except DrainError:
            _quarantined.append((self, source))
            raise
        except BaseException:
            self.release(scope, g, 0, verify=False, abort=True)
            raise

    def seal(self, scope, generation, offset, size):
        reply = self._call(scope, "seal", generation=generation, offset=offset, size=size)
        if reply["sealed"] != offset + size or type(reply["commit_ns"]) is not int or reply["commit_ns"] < 0:
            raise ValueError("unexpected owner receipt")
        return reply["digest"], reply["commit_ns"]

    def release(self, scope, generation, length, *, verify, abort):
        reply = self._call(scope, "release", generation=generation, length=length, verify=verify, abort=abort)
        if reply.get("released") is not True:
            raise DrainError("unconfirmed owner retirement")
        return reply["digest"]
