"""Single-threaded, event-driven CPU model of owner DRAM and a bounded staging window."""

from collections.abc import Callable
from dataclasses import dataclass
from itertools import count

from .ops import Completion


@dataclass(frozen=True)
class ObjectRef:
    key: str
    version: int
    size: int
    owner: str


@dataclass(frozen=True, eq=False)
class WriteLease:
    key: str
    owner: str


@dataclass(frozen=True, eq=False)
class ReadLease:
    ref: ObjectRef


@dataclass
class _WindowPage:
    data: bytes
    pins: int = 0


class Pool:
    def __init__(self, window_bytes: int, *, placement: Callable[[str], str] | None = None):
        if window_bytes <= 0:
            raise ValueError("window capacity must be positive")
        self.window_bytes = window_bytes
        self.window_used = 0
        self.peak_window_bytes = 0
        self.local_read_bytes = 0
        self.remote_read_bytes = 0
        self._versions = count(1)
        self._placement = placement if placement is not None else lambda key: "local"
        self._directory: dict[str, ObjectRef] = {}
        self._owner_memory: dict[str, dict[str, bytes]] = {"local": {}, "remote": {}}
        self._manifests: dict[str, dict[str, ObjectRef]] = {}
        self._retained: dict[str, int] = {}
        self._writers: dict[str, WriteLease] = {}
        self._write_views: dict[WriteLease, memoryview] = {}
        self._read_views: dict[ReadLease, memoryview] = {}
        self._pages: dict[ObjectRef, _WindowPage] = {}

    def _reserve(self, size: int) -> None:
        if size > self.window_bytes:
            raise BufferError("object exceeds the staging window")
        if self.window_used + size > self.window_bytes:
            for ref, page in list(self._pages.items()):
                if not page.pins:
                    del self._pages[ref]
                    self.window_used -= ref.size
                    if self.window_used + size <= self.window_bytes:
                        break
        if self.window_used + size > self.window_bytes:
            raise BufferError("staging window is busy")
        self.window_used += size
        self.peak_window_bytes = max(self.peak_window_bytes, self.window_used)

    def begin_write(self, key: str, size: int, owner: str | None = None) -> WriteLease:
        if not key or size <= 0:
            raise ValueError("a nonempty key and positive size are required")
        if key in self._writers:
            raise RuntimeError("another writer holds this object")
        previous = self._directory.get(key)
        if previous is not None:
            owner = previous.owner
        elif owner is None:
            owner = self._placement(key)
        if owner not in self._owner_memory:
            raise ValueError("unknown pool owner")
        self._reserve(size)
        lease = WriteLease(key, owner)
        self._writers[key] = lease
        self._write_views[lease] = memoryview(bytearray(size))
        return lease

    def bind(self, lease: ReadLease | WriteLease) -> memoryview:
        views = self._read_views if isinstance(lease, ReadLease) else self._write_views
        try:
            return views[lease]
        except KeyError:
            raise RuntimeError("lease is inactive or belongs to another pool") from None

    def commit(self, lease: WriteLease, fence: Completion) -> ObjectRef:
        fence.result()
        payload = bytes(self.bind(lease))
        ref = self._directory.get(lease.key)
        if ref is None:
            ref = ObjectRef(lease.key, next(self._versions), len(payload), lease.owner)
            self._owner_memory[ref.owner][ref.key] = payload
            self._directory[ref.key] = ref
        elif self._committed(ref) != payload:
            raise ValueError("immutable object conflicts with the previous commit")
        self._close_writer(lease)
        return ref

    def abort(self, lease: WriteLease) -> None:
        self._close_writer(lease)

    def _close_writer(self, lease: WriteLease) -> None:
        view = self._write_views.pop(lease, None)
        if view is not None:
            del self._writers[lease.key]
            self.window_used -= view.nbytes
            view.release()

    def _committed(self, ref: ObjectRef) -> bytes:
        if self._directory.get(ref.key) != ref:
            raise KeyError("object or expected version is missing")
        return self._owner_memory[ref.owner][ref.key]

    def publish_manifest(self, page_key: str, refs: dict[str, ObjectRef],
                         required: tuple[str, ...]) -> None:
        if not page_key or not required or set(refs) != set(required):
            raise ValueError("manifest requires a committed reference for each named shard")
        for ref in refs.values():
            self._committed(ref)
        existing = self._manifests.get(page_key)
        if existing is not None and existing != refs:
            raise ValueError("conflicting manifest for existing page key")
        self._manifests[page_key] = dict(refs)

    def retain(self, page_key: str, required: tuple[str, ...]) -> dict[str, ObjectRef] | None:
        refs = self._manifests.get(page_key)
        if refs is None or set(refs) != set(required):
            return None
        try:
            for ref in refs.values():
                self._committed(ref)
        except KeyError:
            return None
        self._retained[page_key] = self._retained.get(page_key, 0) + 1
        return dict(refs)

    def drop(self, page_key: str) -> None:
        users = self._retained.get(page_key, 0)
        if users == 0:
            raise RuntimeError("no logical reference to drop")
        if users == 1:
            del self._retained[page_key]
        else:
            self._retained[page_key] = users - 1

    def _materialize(self, ref: ObjectRef) -> None:
        payload = self._committed(ref)
        if ref in self._pages:
            return
        self._reserve(ref.size)
        if ref.owner == "remote":
            # Force a separate local byte allocation for the simulated URMA arrival.
            payload = memoryview(payload).tobytes()
            self.remote_read_bytes += ref.size
        else:
            self.local_read_bytes += ref.size
        self._pages[ref] = _WindowPage(payload)

    def prefetch(self, ref: ObjectRef) -> Completion:
        return Completion(lambda: self._materialize(ref))

    def acquire_read(self, ref: ObjectRef) -> ReadLease:
        self._committed(ref)
        if ref.owner == "local":
            self._materialize(ref)
        page = self._pages.get(ref)
        if page is None:
            raise RuntimeError("remote page has not arrived in the staging window")
        lease = ReadLease(ref)
        self._read_views[lease] = memoryview(page.data)
        page.pins += 1
        return lease

    def release(self, lease: ReadLease, fence: Completion) -> None:
        if lease not in self._read_views:
            return
        if not fence.done:
            raise RuntimeError("transfer must drain before releasing its source")
        self._read_views.pop(lease).release()
        page = self._pages[lease.ref]
        page.pins -= 1
        if page.pins == 0:
            del self._pages[lease.ref]
            self.window_used -= lease.ref.size
