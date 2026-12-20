from contextlib import contextmanager
from contextvars import ContextVar
from hashlib import blake2b


_request = ContextVar("hisparse_read_request", default=None)


def current_request():
    return _request.get()


def affinity_rail(request_id, count):
    digest = blake2b(request_id.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % count


@contextmanager
def request_scope(request_id):
    """Keep short reads from one inference request on the same logical connection."""
    if not isinstance(request_id, str) or not request_id:
        raise ValueError("request_id must be a nonempty string")
    token = _request.set(request_id)
    try:
        yield
    finally:
        _request.reset(token)
