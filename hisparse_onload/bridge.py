import json
import os
from collections import Counter, deque
from contextlib import ExitStack, nullcontext
from copy import copy
from importlib import import_module
from numbers import Integral
from pathlib import Path
from threading import Lock
from time import perf_counter_ns

from .host_cache import HostPageCache
from .lease_cache import LeaseCache
from .layout import compile_spans, merge_adjacent_spans
from .ops import DrainedWriteError, DrainError, _quarantined, _tensor, gather_cached_batch, gather_cached_rows, gather_rows, write_blocks
from .providers import open_multirail_provider, resolve_device_read_provider
from .async_seal import commit_confirmed
from .private_tail import PrivateTail, TailPool, append_tail
from .routing import request_scope
from .sparse_reads import RangeHistory, ReadPolicy, acquire_staged
from .staged_cache import SelectionCache, tuning


class _RH2DUnavailable(NotImplementedError):
    """No device transfer has been submitted."""


def _read_mode(mode):
    if mode not in ("staged", "auto", "required"):
        raise ValueError("rh2d_mode must be staged, auto or required")
    return mode


def _rh2d_destination(tensor, stream):
    if not _tensor(tensor) or not tensor.is_cuda:
        raise _RH2DUnavailable("RH2D requires a CUDA destination")
    import torch

    if (
        tensor.layout != torch.strided
        or not tensor.is_contiguous()
        or tensor.is_conj()
        or tensor.is_neg()
        or tensor.is_quantized
    ):
        raise _RH2DUnavailable("RH2D requires a contiguous physical tensor view")
    if stream is None:
        stream = torch.cuda.current_stream(tensor.device)
    if stream.device != tensor.device:
        raise ValueError("stream belongs to a different device")
    with torch.cuda.stream(stream):
        if torch.cuda.is_current_stream_capturing():
            raise RuntimeError("RH2D requires eager CUDA execution")
    return tensor.detach().view(-1).view(torch.uint8), stream


def _release_device_read(lease, destination, stream):
    try:
        lease.release()
    except BaseException as exc:
        _quarantined.append((lease, destination, stream))
        raise DrainError("RH2D lease release was not confirmed") from exc


def open_store(config, *, require_prefix_candidate=False, host_only=False):
    """Open a session; host-only metadata and whole-page clients need no device provider."""
    backend = config.get("backend", "datasystem")
    read_mode = config.get("native_read_mode", "off")
    trusted = config.get("native_read_trusted", False)
    if read_mode not in ("off", "worker", "client") or type(trusted) is not bool:
        raise ValueError("expected native_read_mode off, worker or client and boolean native_read_trusted")
    if read_mode == "client" and not trusted:
        raise ValueError("direct client READ requires native_read_trusted=True")
    if read_mode != "off" and (backend != "datasystem" or config.get("durable", False)
                               or config.get("rh2d_mode", "staged") != "staged" or config.get("rh2d_provider")
                               or config.get("rh2d_multirail") is not None or config.get("read_transport") is not None
                               or config.get("mapped_history_bytes") or config.get("packed_intervals") is False):
        raise ValueError("native READ requires volatile staged DataSystem packed intervals")
    if backend == "plugin":
        from .store_plugins import open_plugin

        return open_plugin(config, require_prefix_candidate=require_prefix_candidate, host_only=host_only,
                           profile=config.get("profile", os.getenv("HISPARSE_PROFILE") == "1"))
    if backend == "mooncake":
        from .mooncake import open_mooncake_store

        return open_mooncake_store(config, require_prefix_candidate=require_prefix_candidate, host_only=host_only)
    if backend != "datasystem":
        raise ValueError("unsupported HiSparse store backend")
    from yr.datasystem.hisparse import HiSparseStore

    if require_prefix_candidate and not callable(
        getattr(HiSparseStore, "prefix_candidate", None)
    ):
        raise RuntimeError(
            "External prefix caching requires a DataSystem SDK with "
            "HiSparseStore.prefix_candidate. Upgrade the SDK to use prefix sharing."
        )
    integrity = {k: config[k] for k in ("integrity_mode", "integrity_sample_bps") if k in config}
    if (integrity or os.getenv("HISPARSE_INTEGRITY_MODE", "strict") not in ("strict", "0")) and not callable(
            getattr(HiSparseStore, "requires_full_verification", None)):
        raise RuntimeError("upgrade the DataSystem SDK to configure integrity")
    options = dict(integrity)
    for key in ("packed_intervals", "sparse_chunk_bytes", "sparse_index_max_bps"):
        if key in config:
            options[key] = config[key]
    if read_mode != "off":
        validate = getattr(HiSparseStore, "validate_read_config", None)
        if not callable(validate) or not callable(getattr(HiSparseStore, "release_native_reads", None)):
            raise RuntimeError("upgrade the DataSystem SDK to enable native READ")
        validated = validate(native_read_mode=read_mode, native_read_trusted=trusted, **options)
        if config.get("native_commit_bind") and validated[0] == "strict":
            raise ValueError("native_commit_bind requires standard or sample data3 objects")
        if not host_only:
            options.update(native_read_mode=read_mode, native_read_trusted=trusted)
    if "extent_pages" in config:
        count = config["extent_pages"]
        if type(count) is not int or not 1 <= count <= 1024:
            raise ValueError("invalid extent_pages")
        options["extent_pages"] = count
    if "request_index_format" in config:
        index_format = config["request_index_format"]
        if (index_format not in ("compact", "hsp3", "json")
                or (index_format == "json" and options.get("extent_pages", 1) > 1)):
            raise ValueError("invalid request_index_format for extent_pages")
        options["request_index_format"] = index_format
    if not host_only:
        for key in ("native_read_prebind", "native_read_prebind_bytes", "native_commit_bind"):
            if key in config:
                options[key] = config[key]
        policy = options.get("native_read_prebind", "lazy")
        budget = options.get("native_read_prebind_bytes", 0)
        bind = options.get("native_commit_bind", False)
        if (policy not in ("all", "prefetch", "lazy") or type(budget) is not int or budget < 0
                or (policy == "prefetch" and not budget) or (policy != "lazy" and read_mode == "off")
                or type(bind) is not bool or (bind and read_mode != "client")):
            raise ValueError("invalid physical grant configuration")
    if "expected_owner_id" in config:
        options["expected_owner_id"] = config["expected_owner_id"]
    mode = _read_mode(config.get("rh2d_mode", "staged"))
    provider = config.get("rh2d_provider")
    cache_options = dict(config["host_cache"]) if "host_cache" in config and not host_only else None
    fill_path = cache_options.pop("fill_path", "copy") if cache_options is not None else "copy"
    if fill_path not in ("copy", "dualreg"):
        raise ValueError("host_cache.fill_path must be copy or dualreg")
    if fill_path == "dualreg":
        if read_mode != "off":
            raise ValueError("native READ is incompatible with external cache fill providers")
        if mode != "staged" or provider not in (None, "multirail"):
            raise ValueError("dualreg requires staged with a native or registered multirail provider")
        if not all(callable(getattr(HiSparseStore, k, None)) for k in ("register_host_cache", "read_into_host_cache")):
            raise RuntimeError("upgrade DataSystem to use registered host-cache slots")
    if "rh2d_multirail" in config and provider != "multirail":
        raise ValueError("rh2d_multirail settings require rh2d_provider=multirail")
    if host_only:
        mode = "staged"
    if mode != "staged":
        if provider == "multirail" and not callable(getattr(HiSparseStore, "device_read_stats", None)):
            raise RuntimeError("multirail requires a DataSystem SDK with device read plan preflight")
        if callable(getattr(HiSparseStore, "acquire_device_read", None)):
            options["rh2d_mode"] = mode
        elif mode == "required" or provider is not None:
            raise RuntimeError("this DataSystem SDK lacks RH2D read support")
    if "candidate_journal_dir" in config:
        if not callable(getattr(HiSparseStore, "reconcile_journal_offline", None)):
            raise RuntimeError(
                "Upgrade the DataSystem SDK to use candidate_journal_dir."
            )
        options["candidate_journal_dir"] = config["candidate_journal_dir"]
    local = dict(config["local"])
    owner = dict(config.get("owner", local))
    if "client_options_file" in config:
        if "client_options" in config:
            raise ValueError("configure only one client options source")
        common = json.loads(
            Path(config["client_options_file"]).read_text(encoding="utf-8")
        )
    else:
        common = config.get("client_options", {})
    if not isinstance(common, dict):
        raise TypeError("client options must be a JSON object")

    kv = import_module("yr.datasystem.kv_client")
    reader_options = {**common, **local}
    writer_options = {**common, **owner}
    if read_mode != "off":
        clients = (reader_options, writer_options)
        endpoints = [(params.get("host"), params.get("port")) for params in clients]
        if (not all(host and port for host, port in endpoints) or endpoints[0] == endpoints[1]
                or any(params.get("service_discovery") is not None for params in clients)):
            raise ValueError("native READ requires explicit and distinct local and remote worker endpoints")
        if "fast_transport_mem_size" in config:
            raise ValueError("put fast_transport_mem_size in client_options for both DataSystem clients")
        default = getattr(kv, "DEFAULT_FAST_TRANSPORT_MEM_SIZE", 256 << 20)
        limit = getattr(kv, "MAX_FAST_TRANSPORT_MEM_SIZE", 2 << 30)
        sizes = [params.setdefault("fast_transport_mem_size", default) for params in clients]
        if any(type(size) is not int or not 1 <= size <= limit for size in sizes) or sizes[0] != sizes[1]:
            raise ValueError(f"DataSystem clients must share fast_transport_mem_size in [1, {limit}] bytes")
    placement = getattr(kv, "DataPlacementPolicy", None)
    if placement is None:
        for params in (reader_options, writer_options):
            if (
                not params.get("host")
                or not params.get("port")
                or params.get("service_discovery") is not None
            ):
                raise ValueError(
                    "This DataSystem SDK requires explicit local and owner worker endpoints"
                )
            params["enable_cross_node_connection"] = False
    else:
        reader_options["enable_local_cache"] = True
        writer_options.update(
            enable_local_cache=False, data_placement_policy=placement.REQUIRED_SAME_NODE
        )

    def connect(params):
        client = kv.KVClient(**params)
        client.init()
        return client

    reader = connect(reader_options)
    if mode == "required" and provider is None and not callable(
        getattr(reader, "acquire_verified_device_read", None)
    ):
        raise RuntimeError("RH2D required: configure rh2d_provider or use a reader with verified device reads")
    writer = connect(writer_options)
    profile = config.get("profile", os.getenv("HISPARSE_PROFILE") == "1")
    if provider == "multirail" and (fill_path == "dualreg" or mode != "staged"):
        key = "host_cache_provider" if fill_path == "dualreg" else "device_read_provider"
        options[key] = open_multirail_provider(
            config.get("rh2d_multirail"), reader, writer, profile=profile, **integrity
        )
    elif mode != "staged" and provider is not None:
        options["device_read_provider"] = resolve_device_read_provider(
            provider, reader, writer
        )
    store = HiSparseStore(
        reader,
        config["window_bytes"],
        owner_client=writer,
        namespace=config["namespace"],
        durable=config.get("durable", False),
        profile=profile,
        **options,
    )
    if not host_only and read_mode != "off" and getattr(store, "native_read_mode", None) != read_mode:
        raise RuntimeError("DataSystem SDK did not enable the requested native READ mode")
    if mode == "required" and getattr(store, "rh2d_mode", None) != mode:
        raise RuntimeError("DataSystem SDK did not enable required RH2D reads")
    if mode != "staged" and provider == "multirail":
        limit = config["rh2d_multirail"].get("device_gather_limit", 0)
        if limit and (mode != "required" or getattr(store, "device_gather_limit", 0) != limit
                      or not callable(getattr(store, "gather_device_batch", None))):
            raise RuntimeError("owner device gather requires required mode and the matching SDK capability")
    store._hisparse_backend = backend
    if not host_only and read_mode != "off":
        store._hisparse_native_profile = bool(profile)
    store._hisparse_host_fill = fill_path if cache_options is not None else "none"
    return _configure_host_cache(store, cache_options, mode, fill_path, profile)


def _configure_host_cache(store, cache_options, mode, fill_path, profile):
    if cache_options is not None:
        admission = cache_options.pop("admission_hits", 2)
        hybrid = cache_options.pop("allow_required_hits", False)
        lookahead = cache_options.pop("group_lookahead", True)
        _validate_cache(store, mode, admission, hybrid, lookahead, cache_options.get("reuse_window_bytes", 0))
        if "pin_memory" in cache_options or "register_with" in cache_options:
            raise ValueError("field host_cache always uses CUDA-pinned storage")
        cache = HostPageCache(**cache_options, register_with=store if fill_path == "dualreg" else None)
        store._hisparse_host_cache_profile = bool(profile)
        store._hisparse_host_cache_settings = (cache, admission, hybrid, lookahead)
    return store


def _validate_cache(store, mode, threshold, hybrid, lookahead, reuse_window=0):
    if type(lookahead) is not bool:
        raise ValueError("group_lookahead must be boolean")
    if type(threshold) is not int or threshold < 1 or type(hybrid) is not bool:
        raise ValueError("host cache requires positive admission_hits and boolean allow_required_hits")
    if reuse_window and threshold < 2:
        raise ValueError("a reuse window requires at least two demand observations")
    if mode == "auto" or (mode == "required" and not hybrid):
        raise ValueError("use staged or explicitly allow_required_hits with the required cold path")
    if not all(callable(getattr(store, name, None)) for name in ("acquire_cached_read_guard", "cached_read_version")):
        raise RuntimeError("host cache requires DataSystem scoped read guards and per-object versions")


class _CachedRead:
    def __init__(self, guard, lease):
        self.guard = guard
        self.lease = lease

    def release(self):
        self.lease.release()
        self.guard.release()


class PageTransfer:
    def __init__(self, store, *, mapped=None, profile=None, host_cache=None, admission_hits=2,
                 allow_required_hits=False, group_lookahead=True, read_policy=None, write_base=None):
        self.store = store
        self.native_read_mode = getattr(store, "native_read_mode", "off")
        self.rh2d_mode = _read_mode(getattr(store, "rh2d_mode", "staged"))
        configured = getattr(store, "_hisparse_host_cache_settings", None)
        if configured is not None:
            if host_cache is not None:
                raise ValueError("configure the host cache once per reader session")
            host_cache, admission_hits, allow_required_hits, group_lookahead = configured
        self.host_cache = host_cache
        self.admission_hits = admission_hits
        self.allow_required_hits = allow_required_hits
        if host_cache is not None:
            _validate_cache(store, self.rh2d_mode, admission_hits, allow_required_hits, group_lookahead,
                            getattr(host_cache, "reuse_window_bytes", 0))
            if host_cache.fill_path == "dualreg" and self.rh2d_mode != "staged":
                raise ValueError("registered cache fills require staged reads")
        self.request_affinity = getattr(store, "supports_request_affinity", False) is True
        self.mapped = (
            os.getenv("HISPARSE_MAP_HOST") == "1" if mapped is None else mapped
        )
        if profile is None and self.native_read_mode != "off":
            profile = getattr(store, "_hisparse_native_profile", None)
        if profile is None:
            profile = store._hisparse_host_cache_profile if configured is not None else os.getenv("HISPARSE_PROFILE") == "1"
        self.profile = profile
        self.read_stages = self.write_stages = None
        timeline = os.getenv("HISPARSE_READ_TIMELINE") == "1"
        if profile and (timeline or os.getenv("HISPARSE_READ_PROFILE") == "1"):
            from .read_stages import ReadStages

            self.read_stages = ReadStages(timeline=timeline)
        if profile and os.getenv("HISPARSE_WRITE_PROFILE") == "1":
            from .read_stages import ReadStages

            self.write_stages = ReadStages(prefix="write_stage_")
        native = self.native_read_mode != "off"
        if native and any(k.startswith("HISPARSE_LAB_") and v not in ("", "0") for k, v in os.environ.items()):
            raise ValueError("native READ does not accept legacy Lab overrides")
        if native and (self.rh2d_mode != "staged" or getattr(store, "packed_intervals", None) is not True
                       or (host_cache is not None and host_cache.fill_path == "dualreg")):
            raise ValueError("native READ requires staged packed reads without external cache fills")
        if read_policy is None and native and "HISPARSE_READ_POLICY" not in os.environ:
            read_policy = ReadPolicy(mode="exact")
        self.read_policy = ReadPolicy.from_env() if read_policy is None else read_policy
        if not isinstance(self.read_policy, ReadPolicy):
            raise TypeError("expected ReadPolicy")
        self.group_lookahead = host_cache is not None and group_lookahead and self.read_policy.mode != "exact"
        self.range_history = RangeHistory.from_env(self.read_policy, self.rh2d_mode, host_cache)
        self.sparse_staged = self.rh2d_mode == "staged" and self.read_policy.mode != "page"
        self.observe_cache = os.getenv("HISPARSE_CACHE_OBSERVE", "1") != "0" and type(host_cache) is HostPageCache
        self.ds_map_bytes = int(os.getenv("HISPARSE_DS_MAP_BYTES", "0"))
        map_setting = os.getenv("HISPARSE_DS_MAP_REQUIRED", "0")
        if not 0 <= self.ds_map_bytes < 1 << 63 or map_setting not in ("0", "1"):
            raise ValueError("invalid DS mapping settings")
        self.ds_map_required = map_setting == "1"
        if self.ds_map_required and not self.ds_map_bytes:
            raise ValueError("required DS mapping needs HISPARSE_DS_MAP_BYTES")
        if self.ds_map_bytes and (self.rh2d_mode != "staged" or not callable(getattr(store, "read_mapping_cache", None))):
            raise ValueError("DS mapping requires staged reads and a compatible SDK")
        self.batch_cache = os.getenv("HISPARSE_CACHE_BATCH") == "1"
        self.batch_acquire = os.getenv("HISPARSE_BATCH_ACQUIRE", "1") != "0"
        self.pack_reads = os.getenv("HISPARSE_PACK_READS") == "1"
        lease_bytes = int(os.getenv("HISPARSE_LAB_LEASE_BYTES", "0"))
        reserve = int(os.getenv("HISPARSE_LAB_LEASE_RESERVE_BYTES", "0"))
        if reserve and not lease_bytes:
            raise ValueError("lease reserve requires retained SDK reads")
        self.acquire_pages, self.submit_pages, budget, entries, threshold = tuning(
            self.rh2d_mode, host_cache, self.range_history, lease_bytes=lease_bytes)
        if (self.acquire_pages or self.submit_pages) and not self.batch_acquire:
            raise ValueError("staged widths require batch acquire")
        self.staged_cache = SelectionCache(budget, entries, self.profile, threshold) if budget else None
        range_budget = int(os.getenv("HISPARSE_RANGE_CACHE_BYTES", os.getenv("HISPARSE_LAB_RANGE_CACHE_BYTES", "0")))
        self.lease_cache = None
        if lease_bytes:
            if (budget or range_budget or self.read_policy.mode != "page" or not self.batch_acquire
                    or self.rh2d_mode != "staged" or host_cache is not None or self.range_history is not None):
                raise ValueError("retained SDK leases require staged whole pages without other caches")
            self.lease_cache = LeaseCache(store, lease_bytes, entries, reserve, threshold, self.profile,
                                          self._release_read)
            self.staged_cache = self.lease_cache
        if range_budget:
            from .range_cache import RangeCache

            if self.ds_map_bytes:
                raise ValueError("range reuse copies compact bytes and cannot retain DS window mappings")
            if (not self.sparse_staged or self.read_policy.mode != "exact" or budget
                    or self.host_cache is not None or self.range_history is not None):
                raise ValueError("range reuse requires staged exact without other caches")
            self.staged_cache = RangeCache(range_budget, entries, self.profile)
        if self.staged_cache is not None:
            self.staged_cache.check(store)
        self.cache_overlap = (host_cache is not None and os.getenv("HISPARSE_CACHE_OVERLAP") == "1"
                              and not self.group_lookahead)
        eligible = host_cache is None or (self.cache_overlap and host_cache.fill_path == "copy")
        self.scoped_reads = (self.batch_acquire and eligible and self.rh2d_mode == "staged"
                             and (not self.sparse_staged or (host_cache is None and self.range_history is None
                                  and callable(getattr(store, "acquire_scoped_sparse_reads", None))))
                             and os.getenv("HISPARSE_SCOPED_READS", "1" if native else "0") == "1"
                             and callable(getattr(store, "acquire_scoped_reads", None))
                             and callable(getattr(store, "shares_read_session", None))
                             and store.shares_read_session(store) is True)
        setting = os.getenv("HISPARSE_NATIVE_ROWS", "0")
        self.native_rows_min = int(os.getenv("HISPARSE_NATIVE_ROWS_MIN", "8"))
        if setting not in ("0", "1", "required") or self.native_rows_min < 1:
            raise ValueError("invalid native row settings")
        self.native_rows = (setting != "0" and native and self.scoped_reads and self.read_policy.mode == "exact"
                            and not self.request_affinity and self.staged_cache is None and self.host_cache is None
                            and self.range_history is None and getattr(store, "supports_native_rows", lambda: False)() is True)
        if setting == "required" and not self.native_rows:
            raise ValueError("native rows require the updated SDK, scoped exact READ and no secondary cache")
        indexing = os.getenv("HISPARSE_NATIVE_INDEX", "0")
        if indexing not in ("0", "1", "required"):
            raise ValueError("invalid native index setting")
        self.native_index = (indexing != "0" and self.native_rows
                             and getattr(store, "supports_native_index", lambda: False)() is True)
        self.indexed_pairs = (self.native_index and os.getenv("HISPARSE_INDEXED_PAIRS", "1") != "0"
                              and getattr(store, "supports_indexed_pairs", lambda: False)() is True)
        if indexing == "required" and not self.native_index:
            raise ValueError("native index requires native rows and the updated SDK and bindings")
        tail_bytes = int(os.getenv("HISPARSE_PRIVATE_TAIL_BYTES", "0"))
        self.tail_pool = TailPool(tail_bytes) if tail_bytes else None
        self.write_tail_batch = None
        if self.tail_pool and os.getenv("HISPARSE_TAIL_BATCH") == "1":
            from .tail_batch import write_tail_batch

            self.write_tail_batch = write_tail_batch
        self.index_chunk = int(os.getenv("HISPARSE_INDEX_CHUNK", "0")) if self.native_index else 0
        self.index_stages = int(os.getenv("HISPARSE_INDEX_STAGES", "1")) if self.native_index else 1
        self.index_stripe = int(os.getenv("HISPARSE_INDEX_STRIPE", "0")) if self.native_index else 0
        if not 0 <= self.index_stripe <= self.index_chunk:
            raise ValueError("invalid indexed stripe width")
        if not 0 <= self.index_chunk <= 10000 or self.index_stages not in (1, 2, 3, 4, 8):
            raise ValueError("invalid indexed window or pipeline depth")
        self.index_readers = None
        workers = int(os.getenv("HISPARSE_INDEX_READERS", "0")) if self.native_index else 0
        self.index_workers = workers
        self.index_gpu_group = int(os.getenv("HISPARSE_INDEX_GPU_GROUP", "1"))
        if self.index_gpu_group not in (1, 2, 4, 8):
            raise ValueError("GPU event group width must be 1, 2, 4 or 8")
        self.index_defer_last = int(os.getenv("HISPARSE_INDEX_DEFER_LAST", "0")) if workers else 0
        if self.index_defer_last not in (0, 1, 2):
            raise ValueError("invalid indexed completion policy")
        self.index_ready_first = os.getenv("HISPARSE_INDEX_READY_FIRST") == "1"
        self.index_dynamic = os.getenv("HISPARSE_INDEX_ADAPTIVE") == "1"
        self.index_lookahead = int(os.getenv("HISPARSE_INDEX_LOOKAHEAD", "0")) if workers else 0
        self.index_native_min = int(os.getenv("HISPARSE_INDEX_NATIVE_MIN_WINDOWS", "1")) if workers else 1
        if not 0 <= self.index_lookahead <= 8 or not 1 <= self.index_native_min <= 65536:
            raise ValueError("invalid indexed lookahead or native window threshold")
        self.index_min_bytes = int(os.getenv("HISPARSE_INDEX_MIN_BYTES", "0")) if workers else 0
        if self.index_min_bytes < 0:
            raise ValueError("negative READ threshold")
        self.index_min_windows = int(os.getenv("HISPARSE_INDEX_MIN_WINDOWS", "2")) if workers else 2
        if workers:
            if not self.index_chunk or not 1 <= workers <= min(8, self.index_stages) or self.index_min_windows < 2:
                raise ValueError("invalid indexed read concurrency or missing chunk")
            from concurrent.futures import ThreadPoolExecutor

            self.index_readers = ThreadPoolExecutor(workers, thread_name_prefix="hs-read")
        self.merge_tails = bool(tail_bytes and self.scoped_reads and os.getenv("HISPARSE_MERGE_TAILS", "1") == "1")
        self.write_base = write_base if self.tail_pool is None and self.rh2d_mode == "staged" else None
        self.direct_pipeline = None
        self.device_gather_limit = self._device_limit(store)
        if self.read_policy.mode == "exact":
            if self.rh2d_mode == "auto":
                raise ValueError("exact reads require an explicit staged or required route")
            if self.rh2d_mode == "required" and (not self.device_gather_limit or
                    getattr(store, "device_read_policy", None) != self.read_policy.signature()):
                raise ValueError("exact RH2D requires a matching device gather policy")
        if self.rh2d_mode == "required" and host_cache is None:
            from .direct_pipeline import configured_pipeline

            self.direct_pipeline = configured_pipeline(store)
        self._counts = Counter()
        self._lock = Lock()

    @staticmethod
    def _device_limit(store):
        limit = getattr(store, "device_gather_limit", 0)
        if type(limit) is not int or not limit:
            return 0
        if (not 1 <= limit <= 64 or getattr(store, "rh2d_mode", None) != "required"
                or not callable(getattr(store, "gather_device_batch", None))
                or os.getenv("HISPARSE_DIRECT_DEPTH", "1") != "1"):
            raise ValueError("device gather requires required mode, SDK batch support and direct depth 1")
        return limit

    def for_store(self, store):
        mode = _read_mode(getattr(store, "rh2d_mode", self.rh2d_mode))
        if self.native_read_mode != "off" and getattr(store, "native_read_mode", None) != self.native_read_mode:
            raise ValueError("native READ mode changed across scopes")
        if self.rh2d_mode != "auto" and mode != self.rh2d_mode:
            raise ValueError(f"{self.rh2d_mode} transfer cannot bind a {mode} store")
        if self.host_cache is not None:
            _validate_cache(store, mode, self.admission_hits, self.allow_required_hits, self.group_lookahead)
        if self.staged_cache is not None:
            self.staged_cache.check(store)
        transfer = copy(self)
        transfer.store = store
        if self.write_base is not None and getattr(store, "_parent", None) is not self.store:
            transfer.write_base = None
        transfer.rh2d_mode = mode
        transfer.sparse_staged = mode == "staged" and transfer.read_policy.mode != "page"
        if self.device_gather_limit and self._device_limit(store) != self.device_gather_limit:
            raise ValueError("device gather capability changed across scopes")
        if (self.device_gather_limit and self.read_policy.mode == "exact"
                and getattr(store, "device_read_policy", None) != self.read_policy.signature()):
            raise ValueError("device gather policy changed across scopes")
        if self.scoped_reads:
            transfer.scoped_reads = self.store.shares_read_session(store) is True
        return transfer

    def stats(self):
        with self._lock:
            result = dict(self._counts)
        if self.read_stages is not None:
            result.update(self.read_stages.snapshot())
        if self.write_stages is not None:
            result.update(self.write_stages.snapshot())
        if self.staged_cache is not None:
            result.update(self.staged_cache.stats())
        if self.tail_pool:
            result.update(tail_capacity_bytes=self.tail_pool.capacity, tail_used_bytes=self.tail_pool.used,
                          tail_peak_bytes=self.tail_pool.peak)
        return result

    def close_index_readers(self):
        if self.index_readers is not None:
            self.index_readers.shutdown(wait=True)
            self.index_readers = None
        drain = getattr(self.store, "drain_indexed_rows", None)
        if callable(drain):
            drain()

    def new_row_index(self, layout):
        if not self.native_index or not self.scoped_reads or not 1 <= layout.page_rows <= 64:
            return None
        from .row_batch import RowIndex

        return RowIndex(self, layout)

    def try_native_rows(self, rows, targets, lookup, stream=None, *, layout, indexes=None):
        if not self.native_rows or not self.scoped_reads or len(rows) < self.native_rows_min:
            return False
        from .row_batch import gather

        return gather(self, rows, targets, lookup, stream, layout, indexes)

    def _record(self, direction, started, bound, copied, path, times, pages=1):
        with self._lock:
            self._counts[direction + "_pages"] += pages
            self._counts[direction + "_" + path + "_pages"] += pages
            self._counts.update(times)
            self._counts[direction + "_object_bytes"] += bound
            self._counts[direction + "_selected_bytes"] += copied
            self._counts[direction + "_ns"] += perf_counter_ns() - started

    def gather(self, ref, dst_tensor, src_layout, dst_layout, pairs, *, stream=None, request_id=None):
        item = (ref, dst_tensor, src_layout, dst_layout, pairs)
        if self.host_cache is not None:
            self._cached_chunk([item], stream, request_id)
        else:
            self._gather_source(item, stream, request_id)

    def _gather_source(self, item, stream, request_id, admit=False):
        ref, dst_tensor, src_layout, dst_layout, pairs = item
        if self.sparse_staged or self.staged_cache is not None:
            return self._gather_selected([item], stream, (ref,) if admit else ())
        started = perf_counter_ns() if self.profile else 0
        if self.rh2d_mode != "staged":
            if len(pairs) == 0:
                compile_spans(src_layout, dst_layout, pairs, ref.size, 0)
                return
            try:
                with request_scope(request_id) if request_id is not None and self.request_affinity else nullcontext():
                    self._gather_rh2d(ref, dst_tensor, src_layout, dst_layout, pairs, stream, started)
                return
            except _RH2DUnavailable:
                if self.rh2d_mode == "required":
                    raise
                if self.profile:
                    with self._lock:
                        self._counts["read_rh2d_fallback_pages"] += 1
        try:
            lease = self.store.acquire_read(ref)
        except BufferError as exc:
            if not getattr(exc, "window_reservation_failed", False) or self.host_cache is None:
                raise
            self.host_cache.wait_prefetch()
            lease = self.store.acquire_read(ref)
        acquired = perf_counter_ns() if self.profile else 0
        if self.ds_map_bytes:
            return self._copy_group([lease], [item], stream, started, acquired, (ref,) if admit else ())
        self._copy_read(lease, item, stream, started, acquired, admit)

    def _copy_read(self, lease, item, stream, started, acquired, admit=False):
        ref, dst, src_layout, dst_layout, pairs = item
        admission_ns = 0
        try:
            done = gather_rows(
                lease.view, dst, src_layout, dst_layout, pairs, stream=stream, mapped=self.mapped
            )
            submitted = perf_counter_ns() if self.profile else 0
            if admit:
                try:
                    self.host_cache.admit(self.store, ref, lease.view)
                    if self.profile:
                        admission_ns = perf_counter_ns() - submitted
                finally:
                    done.wait()
            else:
                done.wait()
        except DrainError:
            _quarantined.append(lease)
            raise
        except BaseException:
            self._release_read(lease)
            raise
        self._release_read(lease)
        if self.profile:
            times = {
                "acquire_ns": acquired - started,
                "gather_submit_ns": submitted - acquired,
                "gather_drain_release_ns": perf_counter_ns() - submitted - admission_ns,
            }
            if admit:
                times["host_cache_admission_ns"] = admission_ns
            self._record("read", started, ref.size, done.copied_bytes, done.path, times)

    @staticmethod
    def _release_read(lease):
        try:
            lease.release()
        except BaseException as exc:
            _quarantined.append(lease)
            raise DrainError("source read lease release was not confirmed") from exc

    def prefetch(self, refs):
        """Offer causal future page hints. Demand does not depend on a hint succeeding."""
        if self.host_cache is None or self.read_policy.mode == "exact":
            return 0
        submitted = 0
        for ref in refs:
            submitted += self.host_cache.prefetch(
                self.store, ref, validate=lambda ref=ref: self.store.acquire_cached_read_guard(ref).release()
            )
        return submitted

    def prefetch_next_group(self, ref):
        if self.group_lookahead and (self.admission_hits == 1 or
                                     self.host_cache.should_admit(self.store, ref, self.admission_hits - 1)):
            submitted = self.prefetch((ref,))
            if self.profile:
                with self._lock:
                    self._counts["known_group_hints"] += 1
                    self._counts["known_group_submitted"] += submitted

    def discard_ref(self, ref, discard):
        """Retire one immutable version and drain its accepted fills before owner deletion."""
        if self.lease_cache is not None:
            self.lease_cache.clear(self.store, ref)
        with self.host_cache.retire_ref(self.store, ref) if self.host_cache is not None else nullcontext():
            discard(ref)
        if self.staged_cache is not None and self.lease_cache is None:
            self.staged_cache.clear(self.store, ref)

    def trim_read_leases(self, target_bytes=0):
        """Drop idle pins on memory pressure and return bytes still charged to retained leases."""
        return self.lease_cache.trim(target_bytes) if self.lease_cache is not None else 0

    def clear_staged_cache(self):
        if self.staged_cache is not None:
            self.staged_cache.clear()

    def discard_host_cache(self):
        if self.write_base is not None:
            self.write_base.discard(self.store)
        if self.staged_cache is not None:
            self.staged_cache.clear(self.store)
        if self.host_cache is not None:
            self.host_cache.discard_scope(self.store)

    def _observe_cache(self, ref):
        if self.read_policy.mode == "exact":
            return self._cached_read(ref), False
        if not self.observe_cache:
            loan = self._cached_read(ref)
            return loan, loan is None and self.host_cache.should_admit(self.store, ref, self.admission_hits)
        guard = self.store.acquire_cached_read_guard(ref)
        try:
            lease, admit = self.host_cache.observe(self.store, ref, self.admission_hits)
            if lease is not None:
                return _CachedRead(guard, lease), False
        except BaseException:
            guard.release()
            raise
        guard.release()
        return None, admit

    def _cached_read(self, ref, *, join=False, fill=False, ticket=None):
        guard = self.store.acquire_cached_read_guard(ref)
        try:
            lookup = self.host_cache.acquire_pending if join else self.host_cache.try_acquire
            if fill:
                try:
                    if ticket is not None:
                        lease = self.host_cache.take_fill(ticket)
                    else:
                        lease = self.host_cache.fill_for_read(self.store, ref)
                except BufferError as exc:
                    if not getattr(exc, "window_reservation_failed", False):
                        raise
                    self.host_cache.wait_prefetch()
                    lease = self.host_cache.fill_for_read(self.store, ref)
            else:
                lease = lookup(self.store, ref)
            if lease is not None:
                return _CachedRead(guard, lease)
        except BaseException:
            guard.release()
            raise
        guard.release()
        return None

    @staticmethod
    def _drain_unused_fill(ticket):
        try:
            lease = ticket.result()
        except DrainError:
            raise
        except Exception:
            # The chunk has already failed. Preserve its error unless DMA is still uncertain.
            return
        if lease is not None:
            lease.release()

    def _copy_cached(self, loan, item, stream, joined):
        ref, dst, src, target, pairs = item
        started = perf_counter_ns() if self.profile else 0
        try:
            if loan.lease.tensor is not None:
                done = gather_cached_rows(loan.lease.tensor, dst, src, target, pairs, stream=stream)
            else:
                if _tensor(dst) and dst.is_cuda:
                    raise ValueError("CUDA host-cache hits require pinned cache storage")
                done = gather_rows(loan.lease.view, dst, src, target, pairs)
            submitted = perf_counter_ns() if self.profile else 0
            done.wait()
        except DrainError:
            _quarantined.append(loan)
            raise
        except BaseException:
            self._release_read(loan)
            raise
        self._release_read(loan)
        if self.profile:
            counters = dict(read_host_cache_selected_bytes=done.copied_bytes,
                            host_cache_submit_ns=submitted - started,
                            host_cache_drain_release_ns=perf_counter_ns() - submitted)
            counters.update(getattr(done, "lab_counters", {}))
            if joined:
                counters.update(read_host_cache_join_pages=1, read_host_cache_join_bytes=done.copied_bytes)
            self._record("read", started, ref.size, done.copied_bytes, "host_cache", counters)

    def _copy_cached_batch(self, loans, items, stream):
        started = perf_counter_ns() if self.profile else 0
        try:
            done = gather_cached_batch(((loan.lease.tensor, *item[1:]) for loan, item in zip(loans, items)),
                                       stream=stream)
            submitted = perf_counter_ns() if self.profile else 0
            done.wait()
        except DrainError:
            _quarantined.append(loans)
            loans = ()
            raise
        finally:
            with ExitStack() as releases:
                for loan in loans:
                    releases.callback(self._release_read, loan)
        if self.profile:
            counters = dict(read_host_cache_selected_bytes=done.copied_bytes,
                            host_cache_submit_ns=submitted - started,
                            host_cache_drain_release_ns=perf_counter_ns() - submitted,
                            host_cache_batch_fences=1, host_cache_batch_pages=len(items))
            counters.update(getattr(done, "lab_counters", {}))
            self._record("read", started, sum(item[0].size for item in items), done.copied_bytes,
                         "host_cache", counters, pages=len(items))

    def _cached_chunk(self, chunk, stream, request_id, *, preclassified=None):
        # Classify immutable source reads up front, but preserve the caller's destination write order.
        held, admissions, cold, tickets = {}, {}, [], {}
        observations = Counter()
        try:
            if preclassified is not None:
                admissions = preclassified
            for idx, (ref, _, src, target, pairs) in enumerate(chunk if preclassified is None else ()):
                if not len(pairs):
                    compile_spans(src, target, pairs, ref.size, 0)
                    continue
                lookup_start = perf_counter_ns() if self.profile else 0
                loan, admit = self._observe_cache(ref)
                if loan is not None:
                    held[idx] = loan
                elif admit:
                    admissions[ref] = None
                if self.profile:
                    observations["host_cache_lookup_ns"] += perf_counter_ns() - lookup_start
                    kind = "host_cache_hit" if loan is not None else "host_cache_miss"
                    observations[kind + "_pages"] += 1
                    observations[kind + "_selected_bytes"] += len(pairs) * sum(s.length for s in src.segments)

            pipeline = self.host_cache.fill_workers > 1 and len(admissions) > 1
            candidates = deque(admissions) if pipeline else None
            early_promotion = self.group_lookahead and bool(held) and not pipeline
            if early_promotion:
                submitted = self.prefetch(admissions)
                if self.profile:
                    observations.update(known_group_hints=len(admissions), known_group_submitted=submitted)

            copy_admissions = admissions if self.host_cache.fill_path == "copy" else ()

            def flush():
                if cold:
                    if self.device_gather_limit:
                        self._owner_gather(cold, stream, request_id)
                    elif self.rh2d_mode == "staged" and self.batch_acquire and callable(getattr(self.store, "acquire_reads", None)):
                        self._gather_chunk(cold, stream, request_id, copy_admissions)
                    else:
                        for item in cold:
                            self._gather_source(item, stream, request_id, item[0] in copy_admissions)
                    cold.clear()

            consumed = 0
            for idx, item in enumerate(chunk):
                if idx < consumed:
                    continue
                ref, _, _, _, pairs = item
                if not len(pairs):
                    continue
                if candidates:
                    while candidates and len(tickets) < self.host_cache.fill_workers:
                        candidate = candidates[0]
                        ticket = self.host_cache.start_fill(self.store, candidate)
                        if ticket is None:
                            if candidate == ref:
                                candidates.popleft()
                            break
                        candidates.popleft()
                        tickets[candidate] = ticket
                joined = False
                if idx not in held and ref in tickets:
                    started = perf_counter_ns() if self.profile else 0
                    loan = self._cached_read(ref, fill=True, ticket=tickets[ref])
                    del tickets[ref]
                    if loan is not None:
                        held[idx] = loan
                    if self.profile:
                        observations["host_cache_pipeline_wait_ns"] += perf_counter_ns() - started
                elif idx not in held and self.rh2d_mode == "staged":
                    join_start = perf_counter_ns() if self.profile else 0
                    loan = self._cached_read(ref, join=True)
                    if self.profile:
                        observations["host_cache_pending_lookup_ns"] += perf_counter_ns() - join_start
                    if loan is not None:
                        held[idx] = loan
                        joined = True
                    elif self.host_cache.fill_path == "dualreg" and ref in admissions:
                        started = perf_counter_ns() if self.profile else 0
                        loan = self._cached_read(ref, fill=True)
                        if self.profile:
                            observations["host_cache_admission_ns"] += perf_counter_ns() - started
                        if loan is not None:
                            held[idx] = loan
                        elif self.profile:
                            observations["host_cache_demand_fill_bypasses"] += 1
                if idx in held:
                    flush()
                    end = idx
                    if self.batch_cache and not joined:
                        while (end in held and held[end].lease.tensor is not None
                               and _tensor(chunk[end][1]) and chunk[end][1].is_cuda):
                            end += 1
                    if end > idx + 1:
                        self._copy_cached_batch([held.pop(i) for i in range(idx, end)], chunk[idx:end], stream)
                        consumed = end
                    else:
                        self._copy_cached(held.pop(idx), item, stream, joined)
                else:
                    cold.append(item)
            flush()
            if self.rh2d_mode == "required" and not early_promotion:
                self.prefetch(admissions)
            if self.profile:
                with self._lock:
                    self._counts.update(observations)
        finally:
            with ExitStack() as cleanup:
                for ticket in tickets.values():
                    cleanup.callback(self._drain_unused_fill, ticket)
                for loan in held.values():
                    cleanup.callback(self._release_read, loan)

    def gather_batch(self, items, *, stream=None, request_id=None):
        """Copy ordered (reference, destination, source layout, destination layout, pairs) entries."""
        if self.host_cache is not None:
            for chunk in self._window_chunks(items, self.store.window_bytes):
                if self.cache_overlap and len(chunk) > 1:
                    from .cache_overlap import gather_mixed
                    gather_mixed(self, [(self, request_id, item) for item in chunk], stream)
                else:
                    self._cached_chunk(chunk, stream, request_id)
            return
        if self.device_gather_limit:
            return self._owner_gather(items, stream, request_id)
        if self.rh2d_mode == "required" and self.direct_pipeline is not None:
            return self.direct_pipeline.gather(self, items, stream, request_id)
        if (
            self.rh2d_mode != "staged"
            or not self.batch_acquire
            or not callable(getattr(self.store, "acquire_reads", None))
        ):
            for item in items:
                self.gather(*item, stream=stream, request_id=request_id)
            return

        for chunk in self._read_chunks(items):
            self._gather_chunk(chunk, stream, request_id)

    def _read_chunks(self, items, *, scoped=False):
        if self.acquire_pages or (self.read_policy.mode == "exact" and self.host_cache is None):
            # Reserve the actual union. Whole-page estimates fragment sparse batches.
            from itertools import islice
            source = iter(items)
            while batch := list(islice(source, self.acquire_pages or 10000)):
                yield batch
        else:
            yield from self._window_chunks(items, self.store.window_bytes, scoped=scoped)

    def _gather_scoped_chunk(self, chunk, stream, admissions=()):
        transfer, request_id, _ = chunk[0]
        if self.profile and len(chunk) > 1:
            targets = len({id(item[1]) for _, _, item in chunk})
            if targets > 1:
                with self._lock:
                    self._counts["read_scoped_multi_target_chunks"] += 1
                    self._counts["read_scoped_multi_targets"] += targets
        items = [entry[2] for entry in chunk]
        if all(entry[0] is transfer and entry[1] == request_id for entry in chunk):
            return transfer._gather_chunk(items, stream, request_id, admissions)
        if self.sparse_staged or self.staged_cache is not None:
            scopes = [tx.store for tx, _, _ in chunk]
            return self._gather_selected(items, stream, admissions, scopes)
        started = perf_counter_ns() if self.profile else 0
        try:
            leases = self.store.acquire_scoped_reads((tx.store, item[0]) for tx, _, item in chunk)
        except BufferError as exc:
            if getattr(exc, "window_reservation_failed", False) is not True:
                raise
            if self.profile:
                with self._lock:
                    self._counts["read_scoped_window_splits"] += 1
            mid = len(chunk) // 2
            self._gather_scoped_chunk(chunk[:mid], stream, admissions)
            self._gather_scoped_chunk(chunk[mid:], stream, admissions)
            return
        acquired = perf_counter_ns() if self.profile else 0
        if self.profile:
            with self._lock:
                self._counts["read_scoped_batches"] += 1
                self._counts["read_scoped_pages"] += len(items)
        if len(leases) != len(items) or not admissions:
            return self._copy_leases(leases, items, stream, started, acquired, ())
        # One native GET can span several destinations. Keep each contiguous tensor group packable.
        begin = 0
        try:
            while begin < len(items):
                end = begin + 1
                writer = chunk[begin][0]
                while (end < len(items) and items[end][1] is items[begin][1]
                       and (not admissions or chunk[end][0].store is writer.store)):
                    end += 1
                group, targets = leases[begin:end], items[begin:end]
                begin = end
                writer._copy_leases(group, targets, stream, started, acquired, admissions)
                if self.profile:
                    started = acquired = perf_counter_ns()
        except BaseException:
            with ExitStack() as cleanup:
                for lease in leases[begin:]:
                    cleanup.callback(self._release_read, lease)
            raise

    def _gather_chunk(self, items, stream, request_id, admissions=()):
        if len(items) == 1 and not (self.acquire_pages or self.submit_pages):
            if self.host_cache is None:
                return self.gather(*items[0], stream=stream, request_id=request_id)
            return self._gather_source(items[0], stream, request_id, items[0][0] in admissions)
        if self.sparse_staged or self.staged_cache is not None:
            return self._gather_selected(items, stream, admissions)
        started = perf_counter_ns() if self.profile else 0
        try:
            leases = self.store.acquire_reads([item[0] for item in items])
        except BufferError as exc:
            if len(items) == 1 or getattr(exc, "window_reservation_failed", False) is not True:
                raise
            if self.profile:
                with self._lock:
                    self._counts["read_window_splits"] += 1
            mid = len(items) // 2
            self._gather_chunk(items[:mid], stream, request_id, admissions)
            self._gather_chunk(items[mid:], stream, request_id, admissions)
            return
        acquired = perf_counter_ns() if self.profile else 0
        self._copy_leases(leases, items, stream, started, acquired, admissions)

    def _gather_selected(self, items, stream, admissions, scopes=None):
        active, owners = [], [] if scopes is not None else None
        for index, item in enumerate(items):
            if len(item[4]):
                active.append(item)
                if owners is not None:
                    owners.append(scopes[index])
            else:
                compile_spans(item[2], item[3], item[4], item[0].size, 0)
        if not active:
            return
        started = perf_counter_ns() if self.profile else 0
        try:
            leases, mapped = acquire_staged(self, active, admissions, owners)
        except BufferError as exc:
            if getattr(exc, "window_reservation_failed", False) is not True:
                raise
            if len(active) > 1:
                if self.profile:
                    with self._lock:
                        key = "read_scoped_window_splits" if owners is not None else "read_window_splits"
                        self._counts[key] += 1
                mid = len(active) // 2
                self._gather_selected(active[:mid], stream, admissions, owners[:mid] if owners else None)
                return self._gather_selected(active[mid:], stream, admissions, owners[mid:] if owners else None)
            if self.host_cache is None:
                raise
            self.host_cache.wait_prefetch()
            leases, mapped = acquire_staged(self, active, admissions, owners)
        acquired = perf_counter_ns() if self.profile else 0
        if owners is not None and self.profile:
            with self._lock:
                self._counts["read_scoped_batches"] += 1
                self._counts["read_scoped_pages"] += len(active)
        self._copy_leases(leases, mapped, stream, started, acquired, admissions)

    def _copy_leases(self, leases, items, stream, started, acquired, admissions):
        if self.profile:
            with self._lock:
                self._counts["read_staged_acquire_batches"] += 1
                self._counts["read_staged_acquire_pages"] += len(items)
        if (len(leases) != len(items)
                or (not self.ds_map_bytes and not self.submit_pages and not (self.pack_reads and self.scoped_reads))):
            return self._copy_group(leases, items, stream, started, acquired, admissions)
        begin = 0
        try:
            while begin < len(items):
                end = begin + 1
                limit = min(len(items), begin + (self.submit_pages or len(items)))
                while end < limit and items[end][1] is items[begin][1]:
                    end += 1
                group, targets = leases[begin:end], items[begin:end]
                begin = end
                self._copy_group(group, targets, stream, started, acquired, admissions)
                if self.profile:
                    started = acquired = perf_counter_ns()
        except BaseException:
            with ExitStack() as cleanup:
                for lease in leases[begin:]:
                    cleanup.callback(self._release_read, lease)
            raise

    def _copy_group(self, leases, items, stream, started, acquired, admissions):
        if self.profile:
            with self._lock:
                self._counts["read_staged_submit_batches"] += 1
                self._counts["read_staged_submit_pages"] += len(items)
        remaining = iter(leases)
        try:
            if len(leases) != len(items):
                raise RuntimeError("SDK returned an incomplete batch of read leases")
            if self.ds_map_bytes:
                from .mapped_read import gather_registered

                dst = items[0][1]
                mapped = None
                if _tensor(dst) and dst.is_cuda:
                    try:
                        mapped = gather_registered(self, leases, items, stream)
                    except DrainError:
                        _quarantined.append(leases)
                        remaining = ()
                        raise
                elif self.ds_map_required:
                    raise RuntimeError("DS mapped gather requires a CUDA destination")
                if mapped is not None:
                    copied, submitted = mapped
                    for lease, item in zip(leases, items):
                        if item[0] in admissions:
                            self.host_cache.admit(self.store, item[0], lease.view)
                    with ExitStack() as releases:
                        for lease in remaining:
                            releases.callback(self._release_read, lease)
                    if self.profile:
                        times = dict(acquire_ns=acquired - started, gather_submit_ns=submitted - acquired,
                                     gather_drain_release_ns=perf_counter_ns() - submitted)
                        self._record("read", started, sum(item[0].size for item in items),
                                     copied, "mapped", times, pages=len(items))
                    return
            if self.pack_reads and self.rh2d_mode == "staged" and not self.mapped:
                from .packed_reads import gather_packed

                try:
                    packed = gather_packed(self, leases, items, stream, admissions)
                except DrainError:
                    _quarantined.append(leases)
                    remaining = ()
                    raise
                if packed is not None:
                    with ExitStack() as releases:
                        for lease in remaining:
                            releases.callback(self._release_read, lease)
                    if self.profile:
                        copied, submitted, times = packed
                        times.update(acquire_ns=acquired - started, gather_submit_ns=submitted - acquired,
                                     gather_drain_release_ns=perf_counter_ns() - submitted
                                     - times.get("host_cache_admission_ns", 0))
                        self._record("read", started, sum(item[0].size for item in items),
                                     copied, "staging", times, pages=len(items))
                    return
                if self.profile:
                    with self._lock:
                        self._counts["read_pack_fallback_batches"] += 1
            for item in items:
                self._copy_read(next(remaining), item, stream, started, acquired, item[0] in admissions)
                if self.profile:
                    # Charge the shared acquire once, to the first copy.
                    started = acquired = perf_counter_ns()
        except BaseException:
            with ExitStack() as cleanup:
                for lease in remaining:
                    cleanup.callback(self._release_read, lease)
            raise

    @staticmethod
    def _window_chunks(items, window, *, scoped=False):
        budget = max(1, window // 2)
        chunk, seen, used = [], set(), 0
        for item in items:
            ref = item[2][0] if scoped else item[0]
            if chunk and ref not in seen and used + ref.size > budget:
                yield chunk
                chunk, seen, used = [], set(), 0
            if ref not in seen:
                used += ref.size
                seen.add(ref)
            chunk.append(item)
        if chunk:
            yield chunk

    def _owner_gather(self, items, stream, request_id):
        from .owner_gather import gather_plans

        with request_scope(request_id) if request_id is not None and self.request_affinity else nullcontext():
            gather_plans(self, items, stream)

    def _gather_rh2d(self, ref, tensor, src_layout, dst_layout, pairs, stream, started):
        if self.device_gather_limit:
            return self._owner_gather(((ref, tensor, src_layout, dst_layout, pairs),), stream, None)
        if self.direct_pipeline is not None:
            item = (ref, tensor, src_layout, dst_layout, pairs)
            return self.direct_pipeline.gather(self, (item,), stream, None)
        plan = self._plan_rh2d(ref, tensor, src_layout, dst_layout, pairs, stream)
        self._finish_rh2d(self._submit_rh2d(plan, started))

    @staticmethod
    def _plan_rh2d(ref, tensor, src_layout, dst_layout, pairs, stream):
        destination, stream = _rh2d_destination(tensor, stream)
        spans = compile_spans(src_layout, dst_layout, pairs, ref.size, len(destination))
        spans = merge_adjacent_spans(spans)
        spans.setflags(write=False)
        return ref, destination, spans, stream

    def _submit_rh2d(self, plan, started):
        ref, destination, spans, stream = plan
        expected = int(spans[:, 2].sum())
        acquire = getattr(self.store, "acquire_device_read", None)
        if not callable(acquire):
            raise _RH2DUnavailable("this store does not support RH2D reads")
        try:
            lease = acquire(ref)
        except NotImplementedError as exc:
            raise _RH2DUnavailable(str(exc)) from exc
        try:
            if callable(getattr(type(lease), "prepare_plan", None)):
                lease.prepare_plan(destination, spans, stream=stream)
            else:
                prepare = getattr(lease, "prepare_destination", None)
                if prepare is not None:
                    prepare(destination, stream=stream)
        except NotImplementedError as exc:
            _release_device_read(lease, destination, stream)
            raise _RH2DUnavailable(str(exc)) from exc
        except BaseException:
            _release_device_read(lease, destination, stream)
            raise
        acquired = perf_counter_ns() if self.profile else 0
        try:
            done = lease.submit_gather(destination, spans, stream=stream)
        except BaseException as exc:
            _quarantined.append((lease, destination, spans, stream))
            raise DrainError("RH2D submission was not confirmed") from exc
        submitted = perf_counter_ns() if self.profile else 0
        return plan, lease, done, expected, started, acquired, submitted

    def _finish_rh2d(self, ticket, *, deferred=False):
        (ref, destination, spans, stream), lease, done, expected, started, acquired, submitted = ticket
        draining = perf_counter_ns() if self.profile and deferred else submitted
        try:
            visible = done.wait_visible()
            if (
                not isinstance(visible, Integral)
                or isinstance(visible, bool)
                or not 0 <= visible <= expected
            ):
                raise ValueError("invalid RH2D completion byte count")
        except DrainedWriteError:
            _release_device_read(lease, destination, stream)
            raise
        except BaseException as exc:
            _quarantined.append((lease, destination, spans, stream, done))
            raise DrainError("RH2D transfer did not confirm device visibility") from exc
        _release_device_read(lease, destination, stream)
        if visible != expected:
            raise RuntimeError(
                f"short RH2D transfer: {visible} of {expected} bytes visible"
            )
        if self.profile:
            queued = draining - submitted
            self._record(
                "read",
                started + queued,
                ref.size,
                expected,
                "rh2d",
                {
                    "read_rh2d_spans": len(spans),
                    "read_rh2d_selected_bytes": int(visible),
                    "acquire_ns": acquired - started,
                    "gather_submit_ns": submitted - acquired,
                    "gather_drain_release_ns": perf_counter_ns() - draining,
                    **({"read_direct_queued_ns": queued} if deferred else {}),
                },
            )

    def write_extent(self, op_id, src_tensor, src_layout, dst_layout, page_pairs, page_bytes, *, stream=None):
        """Gather complete private pages into a single DS write window and seal once."""
        import numpy as np
        from .layout import row_pairs

        count = len(page_pairs)
        size = count * page_bytes
        if (not 2 <= count <= getattr(self.store, "extent_pages", 1)
                or page_bytes != dst_layout.page_bytes or size > 64 << 20
                or not callable(getattr(self.store, "commit_extent", None))):
            raise ValueError("expected a bounded private extent with one physical stride")
        started = perf_counter_ns() if self.profile else 0
        rows = dst_layout.page_rows
        mapping = np.empty((count * rows, 2), dtype=np.int64)
        for i, pairs in enumerate(page_pairs):
            part = row_pairs(pairs)
            if len(part) != rows or int(part[:, 1].max()) >= rows:
                raise ValueError("extent writes require every logical row")
            target = mapping[i * rows:(i + 1) * rows]
            target[:] = part
            target[:, 1] += i * rows
        if self.lease_cache is not None:
            self.lease_cache.make_space(size)
        write = self.store.begin_write(op_id, size)
        try:
            bound = perf_counter_ns() if self.profile else 0
            done = write_blocks(src_tensor, write.view, src_layout, dst_layout, mapping,
                                stream=stream, mapped=self.mapped)
            submitted = perf_counter_ns() if self.profile else 0
            done.wait()
            drained = perf_counter_ns() if self.profile else 0
            refs = self.store.commit_extent(write, page_bytes)
        except DrainError:
            _quarantined.append(write)
            raise
        except BaseException:
            self.store.abort(write)
            raise
        if self.profile:
            times = dict(write_bind_ns=bound - started, write_submit_ns=submitted - bound,
                         write_drain_ns=drained - submitted, commit_ns=perf_counter_ns() - drained,
                         write_extents=1, write_extent_pages=count)
            self._record("write", started, size, done.copied_bytes, done.path, times, pages=count)
        return refs


    def write(
        self,
        op_id,
        src_tensor,
        src_layout,
        dst_layout,
        pairs,
        size,
        *,
        stream=None,
        base_ref=None,
        base_store=None,
        executor=None,
        tail_valid=None,
        tail_exclusive=False,
        defer_seal=False,
    ):
        """Submit on the caller's stream. An executor owns wait and commit until its future resolves."""
        started = perf_counter_ns() if self.profile else 0
        original = write = None
        base_read_ns = 0
        if base_store is not None and base_ref is None:
            raise ValueError("base_store requires base_ref")
        reader = self.store if base_store is None else base_store
        if self.tail_pool and tail_valid is not None:
            tail = append_tail(self, src_tensor, src_layout, dst_layout, pairs, size, tail_valid, tail_exclusive,
                               base_ref, reader, stream, executor, started, defer_seal)
            if tail is not None:
                return tail
        mask, lookup_ns = None, 0
        if self.write_base is not None and executor is None and tail_valid is None and not defer_seal:
            mask, original = self.write_base.take(self.store, reader, base_ref, dst_layout, pairs, size)
            if mask is not None and self.profile:
                lookup_ns = perf_counter_ns() - started
        if base_ref is not None:
            if base_ref.size != size:
                raise ValueError("copy-on-write page size changed")
            if isinstance(base_ref, PrivateTail):
                if base_ref.transfer.tail_pool is not self.tail_pool or base_ref.transfer.store is not reader:
                    raise ValueError("private tail outside source scope")
                reader.check_local_access()
                original = base_ref.data
                base_ref = None
                if self.profile:
                    with self._lock:
                        self._counts["write_tail_flush_bytes"] += size
            elif original is not None:
                base_ref = None
            else:
                if self.lease_cache is not None:
                    self.lease_cache.make_space(size)
                try:
                    with reader.acquire_read(base_ref) as base:
                        if (getattr(self.store, "confirm_created", False)
                                and self.store.window_bytes - self.store.window_used >= size):
                            try:
                                write = self.store.begin_write(op_id, size)
                            except BufferError as exc:
                                if not getattr(exc, "window_reservation_failed", False):
                                    raise
                        if write is None:
                            original = bytes(base.view)
                        else:
                            write.view[:] = base.view
                except BaseException:
                    if write is not None:
                        self.store.abort(write)
                    raise
                if self.profile:
                    base_read_ns = perf_counter_ns() - started - lookup_ns
                    with self._lock:
                        self._counts["write_cow_direct_bytes" if write is not None else "write_cow_snapshot_bytes"] += size
        if write is None:
            if self.lease_cache is not None:
                self.lease_cache.make_space(size)
            write = self.store.begin_write(op_id, size)
        try:
            if original is not None:
                write.view[:] = original
                del original
            bound = perf_counter_ns() if self.profile else 0
            done = write_blocks(
                src_tensor,
                write.view,
                src_layout,
                dst_layout,
                pairs,
                stream=stream,
                mapped=self.mapped,
            )
            submitted = perf_counter_ns() if self.profile else 0
        except DrainError:
            _quarantined.append(write)
            raise
        except BaseException:
            self.store.abort(write)
            raise
        args = (op_id, write, done, size, base_ref, started, base_read_ns, bound, submitted, mask, lookup_ns)
        if executor is None:
            return self._finish_write(*args)
        try:
            return executor.submit(self._finish_write, *args)
        except BaseException as exc:
            _quarantined.append((write, done))
            raise DrainError("write worker did not confirm ownership") from exc

    def _finish_write(self, op_id, write, done, size, base_ref, started, base_read_ns, bound, submitted,
                      mask=None, lookup_ns=0):
        try:
            done.wait()
            drained = perf_counter_ns() if self.profile else 0
            committing = drained
            if mask is not None:
                snapshot = self.write_base.freeze(write, mask)
                committing = perf_counter_ns() if self.profile else 0
            ref = commit_confirmed(self.store, write, op_id, size)
        except DrainError:
            _quarantined.append(write)
            raise
        except BaseException:
            self.store.abort(write)
            raise
        committed = perf_counter_ns() if self.profile else 0
        if mask is not None:
            stored = self.write_base.remember(self.store, op_id, ref, snapshot, mask)
        if self.profile:
            times = {
                "write_base_read_bytes": base_ref.size if base_ref is not None else 0,
                "write_base_read_ns": base_read_ns,
                "write_bind_ns": bound - started - base_read_ns - lookup_ns,
                "write_submit_ns": submitted - bound,
                "write_drain_ns": drained - submitted,
                "commit_ns": committed - committing,
            }
            if mask is not None:
                hit = mask > 1 and base_ref is None
                times.update(
                    write_base_cache_hits=int(hit),
                    write_base_cache_hit_bytes=size if hit else 0,
                    write_base_cache_misses=int(mask > 1 and not hit),
                    write_base_cache_store_bytes=size if stored else 0,
                    write_base_cache_bypasses=int(not mask),
                    write_base_cache_ns=lookup_ns + committing - drained + perf_counter_ns() - committed,
                )
            self._record(
                "write",
                started,
                size,
                done.copied_bytes,
                done.path,
                times,
            )
        return ref
