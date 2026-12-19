"""Mooncake Store transport for the immutable HiSparse page protocol."""

import importlib.util
import os
import sys
import threading
import time
from collections import Counter
from contextlib import contextmanager
from pathlib import Path

from .mooncake_snapshots import SnapshotCache


_loader_lock = threading.Lock()
_protocols = {}
_quarantine = []
_NOT_FOUND = -704
_HAS_LEASE = -706


def _protocol():
    path = os.environ.get("HISPARSE_PROTOCOL_FILE")
    if not path:
        from . import page_store as hisparse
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
    __slots__ = ("_view", "_offsets", "native_keys")

    def __init__(self, view, offsets, native_keys):
        self.native_keys = native_keys
        self._view = memoryview(view).cast("B").toreadonly()
        if self._view.nbytes < offsets[-1]:
            raise ValueError("Mooncake destination shorter than requested ranges")
        self._offsets = offsets

    def __len__(self):
        return len(self._offsets) - 1

    def __getitem__(self, index):
        if index < 0:
            index += len(self)
        if index < 0 or index >= len(self):
            raise IndexError("invalid Mooncake interval index")
        return _Buffer(self._view[self._offsets[index]:self._offsets[index + 1]])

    def compact_view(self, index, count):
        if index < 0 or count < 1 or index + count > len(self):
            raise IndexError("invalid Mooncake interval span")
        return self._view[self._offsets[index]:self._offsets[index + count]]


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

    def __init__(self, store, replication, *, pool=None, snapshot_keys=0, snapshot_cover_factor=1,
                 remove_timeout_ms=15000, profile=False):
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
        self._source_pool = self._storage = None
        self._device_reads = 0
        self._registering = False
        self._registered_hosts = 0
        self._timeout = remove_timeout_ms / 1000
        self._lock = threading.Lock()
        self._holds = Counter()
        self._deleting = set()
        self._active_keys = {}
        self._active = 0
        self._closed = self._poisoned = False
        self._pid = os.getpid()
        self._profile = Counter() if profile else None
        self._snapshots = SnapshotCache(snapshot_keys, snapshot_cover_factor, self._lock, self._profile)
        self.supports_immutable_batch = callable(getattr(store, "put_batch", None))

    def _check(self):
        if self._pid != os.getpid() or self._closed or self._poisoned or self._registering:
            raise RuntimeError("unavailable Mooncake session, isolate unresolved transfers before recovery")

    def _isolate(self, owner):
        with self._lock:
            self._poisoned = True
            _quarantine.append((self, owner))

    @contextmanager
    def _using(self, keys=()):
        self._check()
        scope = object() if keys else None
        with self._lock:
            self._check()
            if scope is not None:
                group = tuple(keys)
                if self._deleting and not self._deleting.isdisjoint(group):
                    raise BufferError("Mooncake cleanup in progress")
                self._active_keys[scope] = group
            self._active += 1
        try:
            yield self._native
        finally:
            with self._lock:
                self._active -= 1
                if scope is not None:
                    del self._active_keys[scope]

    def stats(self):
        with self._lock:
            result = dict(self._profile or {}, mooncake_snapshot_keys=self._snapshots.used,
                          mooncake_snapshot_pending_keys=self._snapshots.pending,
                          mooncake_logical_holds=sum(self._holds.values()),
                          mooncake_registered_hosts=self._registered_hosts, mooncake_device_reads=self._device_reads,
                          mooncake_storage_bytes=self._storage.capacity if self._storage is not None else 0)
        if self._source_pool is not None:
            result.update(self._source_pool.stats())
        return result

    @contextmanager
    def _exclusive(self):
        with self._lock:
            self._check()
            if (self._active or self._holds or self._device_reads or
                    (self._source_pool and self._source_pool.stats()["mooncake_source_active_bytes"])):
                raise BufferError("stop active Mooncake reads before changing registered pools")
            self._registering = True
        try:
            yield
        finally:
            with self._lock:
                self._registering = False

    def register_source_pool(self, capacity_bytes, register_pool):
        from .mooncake_transport import MooncakeSourcePool

        with self._exclusive():
            if self._source_pool is not None:
                raise BufferError("Mooncake source pool already registered")
            self._source_pool = MooncakeSourcePool(self, capacity_bytes, register_pool)
            return self._source_pool

    def mount_storage(self, capacity_bytes, protocol):
        from .mooncake_transport import MooncakeStorage

        with self._exclusive():
            if self._storage is not None:
                raise BufferError("Mooncake storage already mounted")
            self._storage = MooncakeStorage(self, capacity_bytes, protocol)

    def unmount_storage_offline(self):
        with self._exclusive():
            if self._storage is not None:
                self._storage.unmount()
                self._storage = None
                with self._lock:
                    self._snapshots.clear()

    def close(self):
        if self._closed:
            return
        self._check()
        with self._lock:
            self._check()
            if self._storage is not None:
                raise BufferError("quiesce all users and unmount Mooncake storage offline before close")
            if self._active or self._holds or self._registered_hosts or self._device_reads:
                raise BufferError("Mooncake references, operations or registrations still active")
            if self._source_pool is not None and self._source_pool.stats()["mooncake_source_active_bytes"]:
                raise BufferError("Mooncake source slots still held")
            self._closed = True
            self._snapshots.clear()
        try:
            if self._source_pool is not None:
                self._source_pool._close()
            if self._pool is not None:
                self._pool.close()
            _ok(self._native.close(), "close")
        except BaseException:
            _quarantine.append(self)
            raise

    def set_immutable(self, key, value, *, durable, dependencies=()):
        if durable:
            raise ValueError("Mooncake hard pinning is volatile")
        dependencies = tuple(dependencies)
        with self._using((key, *dependencies)) as store:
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
        with self._using(keys) as store:
            try:
                _ok(store.put_batch(list(keys), list(values), self._replication), "put_batch")
            except BaseException:
                self._isolate(values)
                raise

    def get(self, keys):
        with self._using(keys) as store:
            return [item or None for item in _batch(store.get_batch(keys), len(keys))]

    def exist(self, keys):
        with self._using(keys) as store:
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
        with self._using(keys) as store:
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
        if self._source_pool is not None and keys:
            # HiSparse._check_ref has already bound the payload size to the immutable key.
            return self.read_intervals([(key, 0, int(key.rsplit(".", 2)[-2])) for key in keys])
        return self.get_commit_buffers(keys)

    def get_commit_buffers(self, keys):
        """Check the native NX result independently of registered decode slots."""
        with self._using(keys) as store:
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
        deleting = set(keys)
        with self._using() as store:
            with self._lock:
                if (not self._deleting.isdisjoint(deleting) or any(k in self._holds for k in pending)
                        or any(not deleting.isdisjoint(group) for group in self._active_keys.values())):
                    raise BufferError("Mooncake object still held or being reclaimed")
                self._deleting.update(pending)
                self._snapshots.invalidate(keys)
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

    def prepare_read_ranges(self, keys):
        if not keys or len(keys) > self._snapshots.budget:
            return 0
        with self._using(keys) as store:
            handle = self._snapshots.get(store, keys)
            return len(keys) if handle is not None else 0

    def _transfer(self, store, keys, base, dsts, srcs, lengths, owner):
        # Canonicalize snapshot identity only. Preserve destination order for native gather planning.
        snapshot = None
        if len(keys) <= self._snapshots.budget:
            snapshot = self._snapshots.get(store, tuple(sorted(keys)) if len(keys) > 1 else keys)
        self._check()
        args = ([base], [list(keys)], [dsts], [srcs], [lengths])
        submitted = time.perf_counter_ns() if self._profile is not None else 0
        try:
            if snapshot is None:
                result = store.get_into_ranges(*args)
            else:
                result = store.get_into_ranges_from_snapshot(snapshot, *args)
            if result != [lengths] or any(type(n) is not int for group in result[0] for n in group):
                raise RuntimeError("incomplete Mooncake ranged transfer")
        except BaseException:
            self._isolate(owner)
            raise
        return submitted

    def read_intervals(self, requests):
        if not requests or self._pool is None:
            raise ValueError("expected nonempty Mooncake ranged read with BufferPool")
        start = time.perf_counter_ns() if self._profile is not None else 0
        groups = {}
        offsets = [0]
        total = 0
        for key, src, size in requests:
            if (not isinstance(key, str) or not key or type(src) is not int or type(size) is not int
                    or src < 0 or size <= 0 or src + size >= 1 << 63 or total + size >= 1 << 63):
                raise ValueError("invalid Mooncake byte interval")
            group = groups.get(key)
            if group is None:
                groups[key] = group = ([], [], [])
            dsts, srcs, lengths = group
            dsts.append(total)
            srcs.append(src)
            lengths.append(size)
            total += size
            offsets.append(total)
        keys = tuple(groups)
        dsts, srcs, lengths = map(list, zip(*groups.values()))
        planned = time.perf_counter_ns() if self._profile is not None else 0
        with self._using(keys) as store:
            if self._source_pool is None:
                lease = self._pool.acquire(total, block=False)
            else:
                lease = self._source_pool._acquire(total)
                if lease.offset:
                    dsts = [[pos + lease.offset for pos in group] for group in dsts]
            result = _RangeBuffers(lease.buffer, offsets, len(keys))
            reserved = time.perf_counter_ns() if self._profile is not None else 0
            submitted = self._transfer(store, keys, lease.ptr, dsts, srcs, lengths, lease)
            if self._profile is not None:
                finished = time.perf_counter_ns()
                with self._lock:
                    self._profile.update(mooncake_range_batches=1, mooncake_range_keys=len(keys),
                                         mooncake_range_fragments=len(requests), mooncake_range_bytes=total,
                                         mooncake_range_plan_ns=planned - start,
                                         mooncake_range_reserve_ns=reserved - planned,
                                         mooncake_range_lookup_ns=submitted - reserved,
                                         mooncake_range_submit_wait_ns=finished - submitted)
            return result


def open_mooncake_store(config, *, require_prefix_candidate=False, host_only=False):
    from .bridge import _configure_host_cache
    from .providers import open_multirail_provider, resolve_device_read_provider

    mode = config.get("rh2d_mode", "staged")
    if mode not in ("staged", "required") or config.get("durable", False):
        raise ValueError("Mooncake requires volatile staged or required reads")
    if host_only:
        mode = "staged"
    provider = config.get("rh2d_provider")
    if "rh2d_multirail" in config and provider != "multirail":
        raise ValueError("rh2d_multirail requires rh2d_provider=multirail")
    if mode == "required" and not provider:
        raise ValueError("Mooncake required reads need an explicit verified RH2D provider")
    if int(os.getenv("HISPARSE_READ_PROMOTE_RANGES", "0")) or int(os.getenv("HISPARSE_READ_PROMOTE_BUDGET_BYTES", "0")):
        raise ValueError("DataSystem worker promotion is unavailable for Mooncake")
    if any(k in config for k in ("expected_owner_id", "local", "owner", "client_options", "client_options_file")):
        raise ValueError("Mooncake requires its own setup options and placement")
    cache = dict(config["host_cache"]) if "host_cache" in config and not host_only else None
    fill = cache.pop("fill_path", "copy") if cache is not None else "copy"
    if fill not in ("copy", "dualreg", "mooncake") or (mode != "staged" and fill != "copy"):
        raise ValueError("Mooncake registered host fills require staged mode")
    if fill == "dualreg" and provider != "multirail":
        raise ValueError("dualreg requires a multirail host-slab provider")
    if fill == "mooncake" and provider is not None:
        raise ValueError("select either Mooncake native host fills or an explicit provider")
    setup = dict(config["mooncake"])
    options = config.get("mooncake_options", {})
    if not isinstance(options, dict) or set(options) - {
            "snapshot_keys", "snapshot_cover_factor", "remove_timeout_ms", "ranges"}:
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

        def prepare_read_ranges(self, refs):
            """Warm a bounded, caller-authorized key set without reading KV payload."""
            keys = set()
            for ref in refs:
                self._check_ref(ref)
                keys.add(ref.key)
                if len(keys) > self._reader._snapshots.budget:
                    return 0
            return self._reader.prepare_read_ranges(tuple(sorted(keys)))

        def mount_mooncake_storage(self, capacity_bytes):
            if setup.get("global_segment_size") != 0 or setup.get("protocol") not in ("ub", "rdma", "tcp"):
                raise ValueError("caller-owned storage requires zero automatic capacity and a supported transport")
            if self.window_used:
                raise BufferError("register storage before acquiring Mooncake leases")
            self._reader.mount_storage(capacity_bytes, setup["protocol"])

        def unmount_mooncake_storage_offline(self):
            if self.window_used or self._device_gather_fault.is_set():
                raise BufferError("quiesce Mooncake windows and device reads before storage unmount")
            self._reader.unmount_storage_offline()

        def register_mooncake_source_pool(self, capacity_bytes, register_pool):
            if type(capacity_bytes) is not int or not 0 < capacity_bytes <= self.window_bytes:
                raise ValueError("Mooncake source pool must fit in the SDK window")
            if self.window_used:
                raise BufferError("register the Mooncake source pool before acquiring leases")
            return self._reader.register_source_pool(capacity_bytes, register_pool)

        def _require_idle(self):
            counts = self._reader.stats()
            if (self.window_used or counts["mooncake_logical_holds"] or self._device_gather_fault.is_set()
                    or counts["mooncake_device_reads"] or counts.get("mooncake_source_active_bytes")):
                raise BufferError("outstanding Mooncake windows, references or transfers")

        def close(self):
            self._require_idle()
            if self._reader._storage is not None:
                raise BufferError("quiesce all users and unmount Mooncake storage offline before close")
            settings = getattr(self, "_hisparse_host_cache_settings", None)
            if settings is not None:
                settings[0].close()
            self._reader.close()

        def purge_offline(self, op_ids):
            self._require_idle()
            return super().purge_offline(op_ids)

    native = mc.MooncakeDistributedStore()
    client = pool = None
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
                                snapshot_cover_factor=options.get("snapshot_cover_factor", 1),
                                remove_timeout_ms=options.get("remove_timeout_ms", 15000))
        integrity = {k: config[k] for k in ("integrity_mode", "integrity_sample_bps") if k in config}
        kwargs = dict(integrity)
        if fill == "mooncake":
            from .mooncake_transport import MooncakeHostProvider
            kwargs["host_cache_provider"] = MooncakeHostProvider(client)
        elif provider == "multirail" and (mode == "required" or fill == "dualreg"):
            option = "host_cache_provider" if fill == "dualreg" else "device_read_provider"
            kwargs[option] = open_multirail_provider(config.get("rh2d_multirail"), client, client, profile=profile,
                                                    **integrity)
        elif mode == "required":
            kwargs["device_read_provider"] = resolve_device_read_provider(provider, client, client)
        if mode == "required":
            from .mooncake_transport import MooncakeDeviceProvider
            kwargs["device_read_provider"] = MooncakeDeviceProvider(client, kwargs["device_read_provider"])
        store = MooncakeStore(client, config["window_bytes"], namespace=config["namespace"], profile=profile,
                              candidate_journal_dir=config.get("candidate_journal_dir"), rh2d_mode=mode, **kwargs)
        if (os.getenv("HISPARSE_INTEGRITY_MODE", "strict") not in ("strict", "0")
                and not hasattr(store, "integrity_mode")):
            raise RuntimeError("upgrade the HiSparse protocol to negotiate read integrity")
        if getattr(store, "integrity_mode", "strict") != "strict" and not callable(
                getattr(native, "batch_get_buffer", None)):
            raise RuntimeError("Mooncake commit verification requires batch_get_buffer")
        if mode == "required":
            limit = config.get("rh2d_multirail", {}).get("device_gather_limit", 0)
            if store.rh2d_mode != mode or (limit and (getattr(store, "device_gather_limit", 0) != limit
                                                    or not callable(getattr(store, "gather_device_batch", None)))):
                raise RuntimeError("Mooncake requires an SDK with matching verified device read capability")
        store._hisparse_backend = "mooncake"
        store._hisparse_host_fill = fill if cache is not None else "none"
        return _configure_host_cache(store, cache, mode, "dualreg" if fill == "mooncake" else fill, profile)
    except BaseException as exc:
        if client is not None and (client._poisoned or client._registered_hosts
                                   or getattr(exc, "host_cache_drain_unknown", False)):
            client._isolate(native)
            raise
        if pool is not None:
            pool.close()
        native.close()
        raise
