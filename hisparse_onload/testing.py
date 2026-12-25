"""In-process KV transport for framework adapter tests."""

import os
import threading


def fail_native_rows(endpoint, pages, size):
    """Fail at the transport boundary after the SDK has reserved the read window."""
    from unittest.mock import Mock

    backend = Mock()
    batch = backend.PlanIndexedRows.return_value
    batch.tails = ()
    batch.plan.size = size
    backend.ReadIndexedRows.side_effect = TimeoutError("indexed READ timed out")
    endpoint.native_row_backend = lambda: backend
    endpoint.supports_native_rows = lambda: True
    endpoint.select_native_rows = Mock()
    selection = endpoint.select_native_rows.return_value
    selection.pages, selection.count = pages, len(pages)
    endpoint.plan_native_rows = Mock(return_value=batch.plan)
    endpoint.native_read_rows = Mock(side_effect=TimeoutError("native READ timed out"))
    return backend


class NativeKVFixture:
    def __init__(self):
        self.objects = {}
        self.refcounts = {}
        self.lock = threading.Lock()

    def set_immutable(self, key, value, *, durable, dependencies=()):
        with self.lock:
            self.objects.setdefault(key, bytes(value))

    def get(self, keys):
        with self.lock:
            return [self.objects.get(key) for key in keys]

    def exist(self, keys):
        with self.lock:
            return [key in self.objects for key in keys]

    def query_object_sizes(self, keys):
        with self.lock:
            return [len(self.objects.get(key, b"")) for key in keys]

    def get_read_only_buffers(self, keys):
        return [Buffer(x) if x is not None else None for x in self.get(keys)]

    def increase_refs(self, keys):
        with self.lock:
            for key in keys:
                self.refcounts[key] = self.refcounts.get(key, 0) + 1
        return []

    def decrease_refs(self, keys):
        with self.lock:
            for key in keys:
                self.refcounts[key] -= 1
        return []

    def delete(self, keys):
        with self.lock:
            for key in keys:
                self.objects.pop(key, None)
        return []


class ConfirmedKVFixture(NativeKVFixture):
    """Model authoritative NX outcomes, optionally with a transport's grant hook."""

    supports_immutable_confirmed = True

    def __init__(self):
        super().__init__()
        self.lock = threading.RLock()

    def set_immutable_batch_confirmed(
        self, entries, *, durable=False, grant_set=None, trusted=False, frozen=False
    ):
        replies = []
        for key, value in entries:
            with self.lock:
                created = key not in self.objects
                installed = False
                if created and grant_set is not None:
                    installed = self.set_immutable_and_bind(
                        key, value, grant_set=grant_set, trusted=trusted, durable=durable
                    )
                else:
                    self.set_immutable(key, value, durable=durable)
                replies.append((created, installed))
        return replies


class Buffer:
    def __init__(self, data):
        self.data = data

    def immutable_data(self, *, with_latch=False):
        return memoryview(self.data)


def load_test_sdk():
    try:
        from yr.datasystem import hisparse
    except ModuleNotFoundError as exc:
        if exc.name not in {
            "yr",
            "yr.datasystem",
            "yr.datasystem.hisparse",
            "yr.datasystem._build_features",
        }:
            raise
        from . import page_store as hisparse
    return hisparse


def fixture_store(window_bytes, namespace="acceptance", client=None):
    return load_test_sdk().HiSparseStore(
        client or NativeKVFixture(),
        window_bytes,
        namespace=namespace,
        profile=os.getenv("HISPARSE_PROFILE") == "1",
    )
