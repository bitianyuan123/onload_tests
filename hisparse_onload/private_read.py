"""Incremental READ authorization for a dedicated, authenticated private-replay namespace."""
from collections import Counter, defaultdict
from dataclasses import dataclass
import json
import sys
from threading import Lock
from time import perf_counter_ns

from .pull_control import OwnerReadControl, ReadControl, _public


class _PrivateRequests:
    def _request(self, op, data):
        if op != "prepare":
            return super()._request(op, data)
        if (type(data) is not list or len(data) > self._limit or any(
                type(row) is not list or len(row) != 5 or type(row[3]) is not str
                or not 0 < len(row[3]) <= 192 or type(row[4]) is not str
                or not 0 < len(row[4]) <= 512 for row in data)):
            raise ValueError("invalid private READ prepare")
        return super()._request(op, [row[:3] for row in data])


class PrivateReadControl(_PrivateRequests, ReadControl):
    """A sends object identities and hashed scope names, never request secrets or SDK handles."""

    def prepare_private(self, items):
        return self._call("prepare", [
            [*_public(ref), store._source_scope, ref.op_id] for store, ref in items
        ])


@dataclass(slots=True)
class _Source:
    store: object
    slot: int
    token: object = None
    live: int = 0


class PrivateOwnerReadControl(_PrivateRequests, OwnerReadControl):
    """B verifies immutable records in its own DataSystem client before exporting pinned payloads."""

    def __init__(self, pool, root, *, authorize_scope, **options):
        if (not callable(authorize_scope) or pool._owner is None or root.durable
                or root.rh2d_mode != "staged" or hasattr(root, "_source_scope")):
            raise ValueError("private READ needs owner proof and an authorized volatile root on B")
        super().__init__(pool, self._authorize_private, **options)
        self._root, self._authorized = root, authorize_scope
        self._private_store = sys.modules[type(root).__module__]._PrivateStore
        self._table = pool._metadata
        self._active, self._tickets, self._free = {}, {}, []
        self._dispatch, self._counts = Lock(), Counter()

    def stats(self):
        with self._dispatch:
            return dict(self._counts, live_scopes=len(self._active), live_objects=len(self._tickets),
                        pool=self._pool.stats())

    def _source(self, name):
        if self._authorized(name) is not True:
            raise PermissionError("private READ scope is not authorized by this peer")
        if name not in self._active:
            store = self._private_store(self._root, name)
            slot = self._free.pop() if self._free else len(self._active)
            self._active[name] = _Source(store, slot)
            self._counts["scope_opens"] += 1
            self._counts["peak_scopes"] = max(len(self._active), self._counts["peak_scopes"])
        return self._active[name]

    def _authorize_private(self, identities):
        started = perf_counter_ns()
        keys, indices_to_fetch, groups = [], [], defaultdict(list)
        sources = {name: self._source(name) for name in dict.fromkeys(row[3] for row in self._rows)}
        for i, (_, _, _, name, op_id) in enumerate(self._rows):
            store = sources[name].store
            if not op_id.startswith("hbd1:"):
                keys.append(store._key("intent" if store._data_receipt else "receipt", op_id))
                indices_to_fetch.append(i)
            groups[name].append(i)
        items = [None] * len(self._rows)
        records = [None] * len(items)
        before = perf_counter_ns()
        for first in range(0, len(keys), 1000):
            batch = keys[first:first + 1000]
            values = self._root._reader.get(batch)
            if len(values) != len(batch) or any(value is None for value in values):
                raise PermissionError("missing private READ record")
            for i, value in zip(indices_to_fetch[first:first + 1000], values, strict=True):
                records[i] = value
            self._counts["record_get_calls"] += 1
        self._counts["record_get_ns"] += perf_counter_ns() - before
        for name, indices in groups.items():
            source = sources[name]
            refs = []
            for i in indices:
                op = self._rows[i][4]
                if records[i] is None:
                    derive = getattr(source.store, "bound_ref", None)
                    if not callable(derive):
                        raise PermissionError("unsupported bound private READ")
                    ref = derive(op)
                    self._counts["bound_objects"] += 1
                else:
                    record = json.loads(records[i])
                    ref = source.store._private_intent_ref(op, record)
                    if record != {"type": "object", "ref": ref.to_dict()}:
                        raise PermissionError("invalid private READ record")
                if ref is None or tuple(_public(ref)) != identities[i]:
                    raise PermissionError("private READ identity differs from the stored record")
                refs.append(ref)
            if source.token is None:
                source.token = self._table.install(
                    f"private/{source.slot}", self._seq, source.store, refs,
                    is_live=lambda _, scope=name: self._authorized(scope))
            else:
                self._table.append(source.token, refs)
            handles = self._table.describe(source.token, refs)
            for i, ref, handle in zip(indices, refs, handles, strict=True):
                items[i] = source.token, ref, handle
        self._counts["authorize_ns"] += perf_counter_ns() - started
        self._counts["authorized_objects"] += len(items)
        self._pending = items
        return items

    def _release_sources(self, tickets):
        groups = defaultdict(list)
        for ticket in tickets:
            name, ref = self._tickets.pop(ticket)
            groups[name].append(ref)
        for name, refs in groups.items():
            source = self._active[name]
            source.live -= len(refs)
            if source.live:
                self._table.discard(source.token, refs)
            else:
                self._table.revoke(source.token)
                self._free.append(source.slot)
                del self._active[name]

    def __call__(self, request):
        with self._dispatch:
            self._rows = request.get("data") if type(request) is dict else None
            try:
                start = perf_counter_ns()
                reply = super().__call__(request)
                if reply["op"] == "prepare":
                    for row, binding, item in zip(self._rows, reply["data"]["bindings"], self._pending, strict=True):
                        name, ref = row[3], item[1]
                        self._tickets[binding[0]] = name, ref
                        self._active[name].live += 1
                elif reply["op"] == "retire":
                    self._release_sources(reply["data"])
                self._counts[reply["op"] + "_ns"] += perf_counter_ns() - start
                return reply
            except BaseException:
                if not self.failed:
                    self._fail()
                raise
            finally:
                self._rows = self._pending = None


def open_private_owner(root, exporter, *, owner_id, authorize_scope, session, generation, limits,
                       reserve_bytes, chunk_bytes=0):
    """B endpoint for one authenticated peer in an isolated SHM mapping."""
    from .owner_metadata import OwnerMetadata
    from .read_segments import OwnerReadPool

    pool = OwnerReadPool(OwnerMetadata(), exporter, owner_id=owner_id, reserve_bytes=reserve_bytes,
                         chunk_bytes=chunk_bytes, **limits)
    return PrivateOwnerReadControl(pool, root, authorize_scope=authorize_scope, session=session,
                                   generation=generation, max_items=limits["max_entries"])


def open_private_reader(exchange, importer, bind, *, session, generation, limits, staging=None, session_capacity=4):
    """A endpoint. The caller owns the authenticated transport and hardware callbacks."""
    from .pull_transport import PullTransport
    from .read_segments import ReadPoolImports

    control = PrivateReadControl(exchange, session=session, generation=generation, max_items=limits["max_entries"])
    imports = ReadPoolImports(importer, **limits)
    return PullTransport(control, imports, bind, session_capacity=session_capacity, staging=staging)
