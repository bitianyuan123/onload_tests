"""Mooncake Store transport for the immutable HiSparse page protocol."""

import importlib.util
import os
import sys
import threading
import time
from collections import Counter, OrderedDict
from contextlib import contextmanager
from pathlib import Path


_loader_lock = threading.Lock()
_protocols = {}
_quarantine = []
_NOT_FOUND = -704
_HAS_LEASE = -706


def _protocol():
    path = os.environ.get("HISPARSE_PROTOCOL_FILE")
    if not path:
        from yr.datasystem import hisparse
        return hisparse
    path = Path(path).resolve(strict=True)
    with _loader_lock:
        if path not in _protocols:
            name = f"_hisparse_mooncake_protocol_{len(_protocols)}"
            spec = importlib.util.spec_from_file_location(name, path)
            if spec is None or spec.loader is None:
                raise ImportError("HISPARSE_PROTOCOL_FILE must point to the trusted hisparse.py")
            module = importlib.util.module_from_spec(spec)
            sys.modules[name] = module
            try:
                spec.loader.exec_module(module)
            except BaseException:
                del sys.modules[name]
                raise
            _protocols[path] = module
        return _protocols[path]


class _Buffer:
    __slots__ = ("_owner",)

    def __init__(self, owner):
        self._owner = owner

    def immutable_data(self):
        return memoryview(self._owner).toreadonly()


class _RangeBuffers:
    __slots__ = ("_view", "_offsets")

    def __init__(self, view, offsets):
        self._view = memoryview(view).cast("B").toreadonly()
        self._offsets = offsets

    def __len__(self):
        return len(self._offsets)

    def __getitem__(self, index):
        start, end = self._offsets[index]
        return _Buffer(self._view[start:end])

    def compact_view(self, index, count):
        if index < 0 or count < 1 or index + count > len(self):
            raise IndexError("invalid Mooncake interval span")
        return self._view[self._offsets[index][0]:self._offsets[index + count - 1][1]]


def _ok(code, operation):
    if type(code) is not int or code:
        raise RuntimeError(f"Mooncake {operation} failed: {code}")


def _batch(values, n):
    if len(values) != n:
        raise RuntimeError("incomplete Mooncake response")
    return values


class MooncakeClient:
    """One trusted tenant. Shared data is hard-pinned until coordinated, offline cleanup."""

    packed_intervals = True

    def __init__(self, store, replication, *, pool=None, snapshot_keys=0, remove_timeout_ms=15000, profile=False):
        if type(snapshot_keys) is not int or not 0 <= snapshot_keys <= 1 << 20:
            raise ValueError("invalid Mooncake snapshot key budget")
        if type(remove_timeout_ms) is not int or not 0 <= remove_timeout_ms <= 600000:
            raise ValueError("invalid Mooncake removal timeout")
        if snapshot_keys and (pool is None or not all(callable(getattr(store, f, None)) for f in (
                "prepare_get_into_ranges_snapshot", "get_into_ranges_from_snapshot"))):
            raise ValueError("Mooncake registered ranged snapshots are unavailable")
        if replication.with_hard_pin is not True:
            raise ValueError("immutable KV requires Mooncake hard pinning")
        self._native = store
        self._replication = replication
        self._pool = pool
        self._snapshot_keys = snapshot_keys
        self._snapshots = OrderedDict()
        self._used = self._generation = 0
        self._timeout = remove_timeout_ms / 1000
        self._lock = threading.Lock()
        self._holds = Counter()
        self._deleting = set()
        self._active = 0
        self._closed = self._poisoned = False
        self._pid = os.getpid()
        self._profile = Counter() if profile else None
        self.supports_immutable_batch = callable(getattr(store, "put_batch", None))

    def _check(self):
        if self._pid != os.getpid() or self._closed or self._poisoned:
            raise RuntimeError("unavailable Mooncake session, isolate unresolved transfers before recovery")

    def _isolate(self, owner):
        with self._lock:
            self._poisoned = True
            _quarantine.append((self, owner))

    @contextmanager
    def _using(self):
        self._check()
        with self._lock:
            self._check()
            self._active += 1
        try:
            yield self._native
        finally:
            with self._lock:
                self._active -= 1

    def stats(self):
        with self._lock:
            return dict(self._profile or {}, mooncake_snapshot_keys=self._used,
                        mooncake_logical_holds=sum(self._holds.values()))

    def close(self):
        if self._closed:
            return
        self._check()
        with self._lock:
            self._check()
            if self._active or self._holds:
                raise BufferError("Mooncake references or operations still active")
            self._closed = True
            self._snapshots.clear()
            self._used = 0
        try:
            if self._pool is not None:
                self._pool.close()
            _ok(self._native.close(), "close")
        except BaseException:
            _quarantine.append(self)
            raise

    def set_immutable(self, key, value, *, durable, dependencies=()):
        if durable:
            raise ValueError("Mooncake hard pinning is volatile")
        with self._using() as store:
            if dependencies and not all(self.exist(list(dependencies))):
                raise KeyError("missing Mooncake manifest dependency")
            try:
                _ok(store.put(key, value, self._replication), "put")
            except BaseException:
                self._isolate(value)
                raise

    def set_immutable_batch(self, entries, *, durable):
        if durable:
            raise ValueError("Mooncake hard pinning is volatile")
        keys, values = zip(*entries, strict=True)
        with self._using() as store:
            try:
                _ok(store.put_batch(list(keys), list(values), self._replication), "put_batch")
            except BaseException:
                self._isolate(values)
                raise

    def get(self, keys):
        with self._using() as store:
            return [item or None for item in _batch(store.get_batch(keys), len(keys))]

    def exist(self, keys):
        with self._using() as store:
            statuses = _batch(store.batch_is_exist(keys), len(keys))
            if any(type(code) is not int or code not in (0, 1) for code in statuses):
                raise RuntimeError("Mooncake existence check failed")
            return [bool(code) for code in statuses]

    def query_object_sizes(self, keys):
        present = self.exist(keys)
        found = [key for key, hit in zip(keys, present) if hit]
        sizes = iter(n for n, _ in self.get_object_locations(found))
        return [next(sizes) if hit else 0 for hit in present]

    def get_object_locations(self, keys):
        if not keys:
            return []
        with self._using() as store:
            replicas = store.batch_get_replica_desc(keys)
            result = []
            for key in keys:
                descriptors = [r.get_memory_descriptor().buffer_descriptor for r in replicas.get(key, ())
                               if r.is_memory_replica() and r.status.name == "COMPLETE"]
                if not descriptors or any(d.size != descriptors[0].size or d.size <= 0 for d in descriptors):
                    raise RuntimeError("Mooncake requires complete, consistent memory replicas")
                result.append((descriptors[0].size, tuple(d.transport_endpoint for d in descriptors)))
            return result

    def get_read_only_buffers(self, keys):
        with self._using() as store:
            handles = _batch(store.batch_get_buffer(keys), len(keys))
            return [None if item is None else _Buffer(item) for item in handles]

    def increase_refs(self, keys):
        self._check()
        with self._lock:
            self._check()
            if self._deleting.intersection(keys):
                raise BufferError("Mooncake cleanup in progress")
            self._holds.update(keys)
        return []

    def decrease_refs(self, keys):
        self._check()
        with self._lock:
            if not Counter(keys) <= self._holds:
                raise RuntimeError("unbalanced Mooncake logical references")
            for key in keys:
                self._holds[key] -= 1
                if not self._holds[key]:
                    del self._holds[key]
        return []

    def delete(self, keys):
        keys = tuple(dict.fromkeys(keys))
        pending = list(keys)
        with self._using() as store:
            with self._lock:
                if self._deleting.intersection(pending) or any(k in self._holds for k in pending):
                    raise BufferError("Mooncake object still held or being reclaimed")
                self._deleting.update(pending)
                self._generation += 1
                for group in list(self._snapshots):
                    if self._deleting.intersection(group):
                        self._used -= len(group)
                        del self._snapshots[group]
            try:
                deadline = time.monotonic() + self._timeout
                delay = 0.002
                while pending:
                    codes = _batch(store.batch_remove(pending, force=False), len(pending))
                    if any(type(rc) is not int or rc not in (0, _NOT_FOUND, _HAS_LEASE) for rc in codes):
                        raise RuntimeError("Mooncake remove failed, reconcile before retry")
                    pending = [key for key, rc in zip(pending, codes) if rc == _HAS_LEASE]
                    if pending:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError("Mooncake read leases still active, retry cleanup after drain")
                        time.sleep(min(remaining, delay))
                        delay = min(0.2, 2 * delay)
            finally:
                with self._lock:
                    self._deleting.difference_update(keys)
        return []

    def supports_read_intervals(self):
        return self._pool is not None

    def _snapshot(self, store, keys):
        if len(keys) > self._snapshot_keys:
            return None
        with self._lock:
            generation = self._generation
            existing = self._snapshots.get(keys)
            if existing is not None:
                self._snapshots.move_to_end(keys)
                if self._profile is not None:
                    self._profile["mooncake_snapshot_reuses"] += 1
                return existing
        snapshot = store.prepare_get_into_ranges_snapshot(list(keys))
        with self._lock:
            if self._profile is not None:
                self._profile["mooncake_snapshot_prepares"] += 1
            if generation == self._generation and keys not in self._snapshots and not self._deleting.intersection(keys):
                while self._used + len(keys) > self._snapshot_keys:
                    self._used -= len(self._snapshots.popitem(last=False)[0])
                self._snapshots[keys] = snapshot
                self._used += len(keys)
        return snapshot

    def read_intervals(self, requests):
        if not requests or self._pool is None:
            raise ValueError("expected nonempty Mooncake ranged read with BufferPool")
        groups = {}
        offsets = []
        total = 0
        for key, src, size in requests:
            if (not isinstance(key, str) or not key or type(src) is not int or type(size) is not int
                    or src < 0 or size <= 0 or src + size >= 1 << 63 or total + size >= 1 << 63):
                raise ValueError("invalid Mooncake byte interval")
            dsts, srcs, lengths = groups.setdefault(key, ([], [], []))
            dsts.append(total)
            srcs.append(src)
            lengths.append(size)
            offsets.append((total, total + size))
            total += size
        keys = tuple(sorted(groups)) if len(groups) <= self._snapshot_keys else tuple(groups)
        dsts, srcs, lengths = map(list, zip(*(groups[key] for key in keys)))
        with self._using() as store:
            snapshot = self._snapshot(store, keys)
            lease = self._pool.acquire(total, block=False)
            args = ([lease.ptr], [list(keys)], [dsts], [srcs], [lengths])
            try:
                if snapshot is None:
                    result = store.get_into_ranges(*args)
                else:
                    result = store.get_into_ranges_from_snapshot(snapshot, *args)
                if result != [lengths] or any(type(n) is not int for group in result[0] for n in group):
                    raise RuntimeError("incomplete Mooncake ranged transfer")
            except BaseException:
                # A timed-out destination may still be written. Never return it to the pool.
                self._isolate(lease)
                raise
            if self._profile is not None:
                with self._lock:
                    self._profile.update(mooncake_range_batches=1, mooncake_range_keys=len(keys),
                                         mooncake_range_fragments=len(requests), mooncake_range_bytes=total)
            return _RangeBuffers(lease.buffer, offsets)


def open_mooncake_store(config, *, require_prefix_candidate=False, host_only=False):
    from .bridge import _configure_host_cache

    if config.get("rh2d_mode", "staged") != "staged" or config.get("durable", False):
        raise ValueError("Mooncake supports volatile staged reads only")
    if int(os.getenv("HISPARSE_READ_PROMOTE_RANGES", "0")) or int(os.getenv("HISPARSE_READ_PROMOTE_BUDGET_BYTES", "0")):
        raise ValueError("DataSystem worker promotion is unavailable for Mooncake")
    if any(k in config for k in ("rh2d_multirail", "rh2d_provider", "expected_owner_id", "local", "owner",
                                  "client_options", "client_options_file")):
        raise ValueError("Mooncake requires its own setup options and placement")
    cache = dict(config["host_cache"]) if "host_cache" in config and not host_only else None
    if cache is not None and cache.pop("fill_path", "copy") != "copy":
        raise ValueError("Mooncake has no dual-registration provider")
    setup = dict(config["mooncake"])
    options = config.get("mooncake_options", {})
    if not isinstance(options, dict) or set(options) - {"snapshot_keys", "remove_timeout_ms", "ranges"}:
        raise ValueError("unknown Mooncake adapter option")
    ranges = options.get("ranges", "auto")
    if ranges not in ("auto", "required", "off"):
        raise ValueError("invalid Mooncake ranges mode")
    profile = config.get("profile", os.getenv("HISPARSE_PROFILE") == "1")
    sdk = _protocol()
    if require_prefix_candidate and not callable(getattr(sdk.HiSparseStore, "prefix_candidate", None)):
        raise RuntimeError("upgrade the HiSparse protocol for shared prefix candidates")
    from mooncake import store as mc

    class MooncakeStore(sdk.HiSparseStore):
        def _check_ref(self, ref):
            self._reader._check()
            super()._check_ref(ref)

        def profile_snapshot(self):
            return {**super().profile_snapshot(), **self._reader.stats()}

        def close(self):
            if self.window_used or self._reader.stats()["mooncake_logical_holds"]:
                raise BufferError("outstanding Mooncake windows or references")
            settings = getattr(self, "_hisparse_host_cache_settings", None)
            if settings is not None:
                settings[0].close()
            self._reader.close()

        def purge_offline(self, op_ids):
            if self.window_used or self._reader.stats()["mooncake_logical_holds"]:
                raise BufferError("quiesce Mooncake users before reclaiming the namespace")
            return super().purge_offline(op_ids)

    native = mc.MooncakeDistributedStore()
    pool = None
    try:
        _ok(native.setup(**setup), "setup")
        replication = mc.ReplicateConfig()
        replication.with_hard_pin = True
        if ranges != "off" and callable(getattr(native, "get_into_ranges", None)) and hasattr(mc, "BufferPool"):
            pool = mc.BufferPool(native, max_bytes=config["window_bytes"])
        if ranges == "required" and pool is None:
            raise RuntimeError("Mooncake native ranges and BufferPool required")
        client = MooncakeClient(native, replication, pool=pool, profile=profile,
                                snapshot_keys=options.get("snapshot_keys", 0),
                                remove_timeout_ms=options.get("remove_timeout_ms", 15000))
        store = MooncakeStore(client, config["window_bytes"], namespace=config["namespace"], profile=profile,
                               candidate_journal_dir=config.get("candidate_journal_dir"))
        return _configure_host_cache(store, cache, "staged", "copy", profile)
    except BaseException:
        if pool is not None:
            pool.close()
        native.close()
        raise
