"""JSON control for one authenticated READ peer. The site owns transport and peer authentication."""

from threading import Lock

from .ops import DrainError, _quarantined


def _number(value, *, zero=False):
    return type(value) is int and (0 if zero else 1) <= value < 1 << 63


def _identity(row):
    if (type(row) is not list or len(row) != 3 or type(row[0]) is not str or not row[0]
            or not _number(row[1]) or type(row[2]) is not str or not row[2]):
        raise ValueError("expected READ object identity")
    return tuple(row)


def _public(ref):
    if ref.durable is not False:
        raise PermissionError("expected immutable memory object")
    return [ref.key, ref.size, ref.digest]


class _Control:
    def __init__(self, *, session, generation, max_items=65536):
        if (type(session) is not str or not 0 < len(session) <= 256 or not _number(generation)
                or not _number(max_items)):
            raise ValueError("invalid READ peer configuration")
        self._session, self._generation, self._limit = session, generation, max_items
        self._lock = Lock()
        self._seq = 1
        self._high = 0
        self._live = set()
        self._sizes = []
        self.failed = self.closed = False

    def _check(self):
        if self.failed:
            raise DrainError("READ control requires external reconciliation")
        if self.closed or not _number(self._seq):
            raise PermissionError("expired READ control session")

    def _fail(self):
        self.failed = True
        _quarantined.append(self)

    def _envelope(self, op, data, direction):
        return dict(version=1, session=self._session, generation=self._generation,
                    seq=self._seq, op=op, direction=direction, data=data)

    def _parse(self, message, op, direction):
        expected = self._envelope(op, None, direction)
        if (type(message) is not dict or message.keys() != expected.keys()
                or any(type(message[k]) is not type(v) or message[k] != v
                       for k, v in expected.items() if k != "data")):
            raise PermissionError("wrong READ session, generation, sequence or operation")
        return message["data"]

    def _request(self, op, data):
        if type(data) is not list or len(data) > self._limit:
            raise ValueError("invalid READ batch")
        if op == "close":
            if data or self._live:
                raise BufferError("retire all READ grants before close")
        elif op == "prepare" and data:
            if len(self._live) + len(data) > self._limit:
                raise BufferError("READ grants exceed the session retirement limit")
            identities = tuple(map(_identity, data))
            if len({row[0] for row in identities}) != len(data):
                raise ValueError("duplicate READ identity")
            return identities
        elif op == "retire" and data:
            if (any(not _number(t) or t not in self._live for t in data)
                    or len(set(data)) != len(data)):
                raise PermissionError("stale or duplicate READ ticket")
        else:
            raise ValueError("invalid control operation or empty READ batch")

    def _manifest(self, result, identities):
        if (type(result) is not dict or result.keys() != {"version", "segments", "bindings"}
                or type(result["version"]) is not int or result["version"] != 1
                or type(result["segments"]) is not list or len(result["segments"]) > len(identities)
                or type(result["bindings"]) is not list or len(result["bindings"]) != len(identities)):
            raise ValueError("invalid READ manifest")
        for row in result["segments"]:
            if (type(row) is not list or len(row) != 4 or type(row[0]) is not int or row[0] != len(self._sizes)
                    or not _number(row[1]) or type(row[2]) is not str or not 0 < len(row[2]) <= 131072
                    or type(row[3]) is not bool):
                raise ValueError("invalid READ segment")
            self._sizes.append(row[1])
        for row, identity in zip(result["bindings"], identities, strict=True):
            if (type(row) is not list or len(row) != 6 or not _number(row[0]) or row[0] <= self._high
                    or not _number(row[1], zero=True) or row[1] >= len(self._sizes)
                    or not _number(row[2], zero=True) or _identity(row[3:]) != identity
                    or row[2] + row[4] > self._sizes[row[1]]):
                raise PermissionError("mismatched READ binding")
            self._high = row[0]
            self._live.add(row[0])


class ReadControl(_Control):
    """Client for PullTransport. No retry is safe after handing a request to exchange."""

    def __init__(self, exchange, **options):
        super().__init__(**options)
        if not callable(exchange):
            raise TypeError("expected a trusted READ exchange")
        self._exchange = exchange

    def _call(self, op, data):
        with self._lock:
            self._check()
            identities = self._request(op, data)
            try:
                request = self._envelope(op, data.copy(), "request")
                result = self._parse(self._exchange(request), op, "reply")
                if op == "prepare":
                    self._manifest(result, identities)
                elif type(result) is not list or result != data or any(not _number(t) for t in result):
                    raise PermissionError("invalid READ acknowledgement")
                elif op == "retire":
                    self._live.difference_update(data)
                else:
                    self.closed = True
                self._seq += 1
                return result
            except BaseException as exc:
                self._fail()
                raise DrainError("unconfirmed READ control exchange, do not retry") from exc

    def prepare(self, refs):
        return self._call("prepare", [_public(ref) for ref in refs])

    def retire(self, tickets):
        self._call("retire", list(tickets))

    def close(self):
        self._call("close", [])


class OwnerReadControl(_Control):
    """One dedicated OwnerReadPool. Only B's trusted authorizer can select scopes and handles."""

    def __init__(self, pool, authorize, **options):
        super().__init__(**options)
        if not callable(authorize) or not all(callable(getattr(pool, k, None)) for k in ("prepare", "retire", "close")):
            raise TypeError("expected READ pool and owner authorizer")
        self._pool, self._authorize = pool, authorize

    def __call__(self, request):
        with self._lock:
            self._check()
            try:
                op = request.get("op") if type(request) is dict else None
                if type(op) is not str:
                    raise ValueError("invalid READ operation")
                data = self._parse(request, op, "request")
                identities = self._request(op, data)
                if op == "prepare":
                    items = tuple(self._authorize(identities))
                    if (len(items) != len(identities) or any(
                            _identity(_public(ref)) != identity
                            for (_, ref, _), identity in zip(items, identities, strict=True))):
                        raise PermissionError("READ object unavailable in this peer's scope")
                    result = self._pool.prepare(items)
                    self._manifest(result, identities)
                elif op == "retire":
                    if self._pool.retire(tuple(data)) is not None:
                        raise DrainError("unconfirmed READ retirement")
                    self._live.difference_update(data)
                    result = data.copy()
                else:
                    if self._pool.close() is not None:
                        raise DrainError("unconfirmed READ pool close")
                    self.closed = True
                    result = []
                reply = self._envelope(op, result, "reply")
                self._seq += 1
                return reply
            except BaseException:
                self._fail()
                raise
