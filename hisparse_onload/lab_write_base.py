"""One immutable C4 write base, scoped to the Lab's serialized decode mirror."""

from contextlib import contextmanager
from hashlib import sha256
from threading import RLock, get_ident
from weakref import ref as weakref

from .lab_ranges import C4

_FULL = (1 << C4.page_rows) - 1


class WriteBase:
    def __init__(self, capacity):
        if capacity < 0:
            raise ValueError("negative C4 write-base capacity")
        self.capacity = capacity
        self._lock = RLock()
        self._thread = self._page = self._entry = None

    @contextmanager
    def exclusive(self, page):
        with self._lock:
            if self._thread is not None:
                raise RuntimeError("nested C4 write-base scope")
            self._thread, self._page = get_ident(), page
            try:
                yield
            finally:
                self._thread = self._page = None

    def discard(self, store):
        with self._lock:
            if self._entry is not None and self._entry[0]() is store:
                self._entry = None

    def take(self, store, reader, base, layout, pairs, size):
        if self._thread != get_ident():
            return None, None
        page, entry = self._page, self._entry
        self._thread = self._page = self._entry = None
        if (size != C4.page_bytes or size > self.capacity or layout != C4 or type(pairs) is not list
                or len(pairs) != 1 or type(pairs[0]) is not tuple or len(pairs[0]) != 2
                or getattr(store, "durable", True) or not hasattr(store, "check_local_access")
                or not hasattr(store, "_parent")):
            return 0, None
        row = pairs[0][1]
        if type(row) is not int or not 0 <= row < C4.page_rows:
            return 0, None
        if page is None:
            return (1 if not row and base is None else 0), None
        if (not row or page.users != 1 or page.binding is not None or page.owner is None
                or page.owner.store is not reader or page.transfer.store is not reader
                or page.ref is not base or page.valid != (1 << row) - 1
                or getattr(reader, "_parent", None) is not store._parent):
            return 0, None
        valid = (1 << (row + 1)) - 1
        if entry is not None:
            scope, ref, version, mask, data = entry
            if scope() is reader and ref == base and mask == page.valid:
                try:
                    with reader.acquire_cached_read_guard(base):
                        if reader.cached_read_version(base) == version:
                            return valid, data
                except (ValueError, RuntimeError, OSError):
                    pass
        return valid, None

    @staticmethod
    def freeze(write, valid):
        if valid and valid != _FULL:
            try:
                return bytes(write.view)
            except MemoryError:
                pass
        return None

    def remember(self, store, op_id, ref, data, valid):
        if data is None:
            return False
        try:
            if (ref.op_id != op_id or ref.size != len(data) or ref.size != C4.page_bytes
                    or ref.digest != sha256(data).hexdigest()):
                return False
            with store.acquire_cached_read_guard(ref):
                self._entry = weakref(store), ref, store.cached_read_version(ref), valid, data
        except (ValueError, RuntimeError, TypeError, AttributeError, MemoryError, OSError):
            self._entry = None
            return False
        return True
