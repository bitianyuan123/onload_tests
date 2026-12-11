"""In-process KV transport for framework adapter tests."""

import importlib.util
import os
import sys
import threading
from pathlib import Path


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
        path = (
            Path(__file__).resolve().parents[1]
            / "yuanrong-datasystem/python/yr/datasystem/hisparse.py"
        )
        if not path.is_file():
            raise
    else:
        return hisparse
    name = "_acceptance_yr_hisparse"
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
    return sys.modules[name]


def fixture_store(window_bytes, namespace="acceptance", client=None):
    return load_test_sdk().HiSparseStore(
        client or NativeKVFixture(),
        window_bytes,
        namespace=namespace,
        profile=os.getenv("HISPARSE_PROFILE") == "1",
    )
