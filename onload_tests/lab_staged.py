"""Run the original Lab C4 workload against an existing, explicitly selected staged session."""

import argparse
from collections import Counter
from contextlib import ExitStack, nullcontext
from functools import partial
from hashlib import sha256
import json
import mmap
import os
from pathlib import Path
from time import perf_counter_ns, thread_time_ns
from uuid import uuid4

import hisparse_onload as ops
from hisparse_onload.ops import _quarantined, gather_cached_batch
from hisparse_onload.page_store import HiSparseStore

from .lab_source import LAB_HEAD, VLLM_HEAD, Resolver, digest, source_tree
from .owner_hint_bench import _latency
from .sparse_probe import ProbeError, Unsupported
from .staged_c4_probe import _PackedKV
from .staged_c4_sweep import settings


_MEMORY = ("hbm", "pinned", "mapped", "native")
_DIRECT = ("urma-read", "urma-write")
_RESIDENT = _DIRECT + ("local-direct",)
_DS = _RESIDENT + ("lab-rows", "lab-pairs", "lab-pins", "lab-width", "page", "lease", "page-copy", "exact", "repeat", "overlap", "registered")
_PITCH = 37440


def _options(a, *, mock_direct=False):
    exact = a.arm in ("exact", "repeat", "overlap")
    direct = a.arm in _DIRECT
    lab = a.arm.startswith("lab-")
    resident = a.arm in _RESIDENT
    if (a.pipeline != "sync" and not resident) or not 1 <= a.tile_pages <= 65:
        raise ProbeError("pipeline requires a resident arm and 1..65 pages per tile")
    if a.tail == "private" and (not resident or a.sequence != "decode"):
        raise ProbeError("private tails require a resident decode replay")
    if not 0 <= a.seal_every <= 32 or a.seal_every and a.tail != "private":
        raise ProbeError("use --tail private with --seal-every 0..32")
    if a.arm == "local-direct":
        if a.placement not in ("fixture", "local") or a.direct_config:
            raise ProbeError("local leases require local placement without an URMA config")
        if a.window_bytes < 66 * _PITCH:
            raise ProbeError("local-direct needs --window-bytes >= 2471040 for 64 history pages and write reserve")
    if not 0 <= a.overread_bps <= 10000 or (a.overread_bps != 500 and a.direct_policy != "adaptive"):
        raise ProbeError("use --overread-bps 0..10000 with the adaptive policy")
    if mock_direct:
        if not direct or a.direct_config or a.device != "cpu" or a.resolver_lib or a.attention_lib:
            raise ProbeError("loopback requires a CPU direct model without hardware endpoints")
    elif direct:
        if not a.direct_config or a.placement not in ("local", "remote"):
            raise ProbeError("URMA replay requires --direct-config with local or remote placement")
        if a.device != "cuda":
            raise Unsupported("direct URMA replay requires a CUDA consumer")
        if (a.acquire, a.submit) != (2, 2):
            raise ProbeError("configure URMA queue/chain limits in --direct-config, not SDK read widths")
    elif a.direct_config or not resident and a.direct_policy != "exact":
        raise ProbeError("direct options require an URMA replay arm")
    mapped = a.arm == "mapped" or a.mapped
    if not 1 <= a.iterations <= 100000 or not 0 <= a.warmup <= 10000 or not 1 <= a.steps <= 128:
        raise ProbeError("invalid steps, iterations or warmup")
    if not 1 <= a.submit <= a.acquire <= 10000 or not 0 < a.cache_bytes < 1 << 63:
        raise ProbeError("invalid read, submit or cache limit")
    if lab and a.standard:
        raise ProbeError("Lab reference reads require strict integrity")
    if not mock_direct and a.device == "cpu" and (mapped or a.arm in ("native", "registered") or a.resolver_lib or a.attention_lib):
        raise Unsupported("selected path requires CUDA")
    if a.arm == "native" and not a.resolver_lib:
        raise Unsupported("native Lab copy requires its CUDA resolver")
    if a.mapped and not resident and a.arm not in ("page", "lease", "page-copy", "exact", "repeat", "overlap", "registered"):
        raise ProbeError("use the mapped arm for the pinned comparison")
    if a.lease_reserve_bytes and a.arm != "lease":
        raise ProbeError("retained-window reserve requires --arm lease")
    if a.arm == "lease" and not (0 <= a.lease_reserve_bytes <= a.window_bytes - _PITCH
                                  and a.window_bytes >= 2 * _PITCH and a.cache_bytes >= _PITCH):
        raise ProbeError("reserve at least one retained page and one working page")
    gpu_hits = os.getenv("HISPARSE_LAB_GPU_HITS", "0")
    if gpu_hits not in ("0", "1") or gpu_hits == "1" and (
            not a.worker or a.arm not in ("local-direct", "urma-read") or a.mapped or a.pipeline != "sync"
            or a.direct_policy != "exact" or a.row_cache_bytes
            or a.device == "cuda" and not a.resolver_lib):
        raise ProbeError("GPU hits require synchronous Worker, exact local/READ and no CPU row cache")
    keep = os.getenv("HISPARSE_LAB_KEEP_NEWEST", "0")
    if keep not in ("0", "1") or keep == "1" and (gpu_hits != "1" or a.sequence != "decode"):
        raise ProbeError("keeping the latest slot requires immutable GPU history and decode")
    join = os.getenv("HISPARSE_LAB_JOIN_NEWEST", "0")
    if join not in ("0", "1") or join == "1" and (
            not resident or a.sequence != "decode" or a.direct_policy != "exact"):
        raise ProbeError("joining the newest row requires resident exact decode")
    queue = os.getenv("HISPARSE_LAB_MISS_QUEUE", "0")
    graph = os.getenv("HISPARSE_LAB_GRAPH", "0")
    for key in ("EARLY", "NATIVE"):
        option = os.getenv("HISPARSE_LAB_QUEUE_" + key, "0")
        if option not in ("0", "1") or option == "1" and queue != "1":
            raise ProbeError("issuer options require the miss queue")
    if a.tail != "commit" and gpu_hits == "1" and queue != "1":
        raise ProbeError("private GPU tail requires an immutable queue directory")
    if queue not in ("0", "1") or queue == "1" and (
            gpu_hits != "1" or join == "1" or (a.sequence == "decode" and keep != "1")
            or (a.device == "cuda" and graph != "1")):
        raise ProbeError("queue requires the GPU directory, graph on CUDA, retained decode tail and no join")
    if graph not in ("0", "1") or graph == "1" and (
            not a.worker or a.device != "cuda" or a.arm != "native" and gpu_hits != "1"):
        raise ProbeError("graph requires a CUDA Worker and native or GPU directory")
    burst = int(os.getenv("HISPARSE_LAB_GRAPH_BURST", "0"))
    if burst and (a.sequence != "second" or a.fence or graph != "1" or not 1 <= burst <= 256
                  or queue != "1" and a.arm != "native"):
        raise ProbeError("burst requires unfenced second native-graph or queue and 1..256 launches")
    hybrid = os.getenv("HISPARSE_LAB_HYBRID", "0")
    overlap = int(os.getenv("HISPARSE_LAB_ROW_OVERLAP_MIN", "0"))
    if not 0 <= overlap <= 512 or overlap and (
            not a.row_cache_bytes or not a.mapped or not direct or hybrid == "1"
            or a.row_auto or os.getenv("HISPARSE_LAB_ROW_ENGINE") == "python"
            or os.getenv("HISPARSE_LAB_ROW_FAST") == "0"):
        raise ProbeError("overlap requires fixed, mapped, native URMA row caching without hybrid")
    if overlap:
        from hisparse_onload.lab_row_cache import overlap_granule
        overlap_granule()
    if hybrid not in ("0", "1") or (hybrid == "1" and
            (not a.row_cache_bytes or not a.mapped or a.row_cache_direct_fill or a.device != "cuda")):
        raise ProbeError("hybrid requires mapped CUDA row caching without direct fill")
    if a.row_auto:
        from hisparse_onload.lab_row_auto import routes
        if (not a.row_cache_bytes or a.mapped or a.row_cache_direct_fill or a.row_cache_policy != "segmented"
                or a.admission_hits != 1 or not 4 <= a.row_epoch <= 256
                or os.getenv("HISPARSE_LAB_PLAN") == "python"
                or os.getenv("HISPARSE_LAB_ROW_ENGINE") == "python"):
            raise ProbeError("automatic rows need a native segmented compact baseline, budget and epoch 4..256")
        try:
            routes(a.placement, a.row_routes, a.device == "cuda")
        except ValueError as exc:
            raise ProbeError(str(exc)) from exc
    elif a.row_routes is not None or a.row_epoch != 16:
        raise ProbeError("route and epoch selection require --row-auto")
    if a.row_cache_bytes:
        if not resident or a.direct_policy != "exact" or a.row_cache_bytes < 584:
            raise ProbeError("row cache needs a resident exact arm and at least 584 bytes")
        if a.row_cache_direct_fill and not a.mapped:
            raise ProbeError("direct row placement needs a mapped consumer")
    elif a.row_cache_direct_fill or a.row_cache_policy != "segmented":
        raise ProbeError("row placement or eviction options require --row-cache-bytes")
    if a.admission_hits != 1 and not a.row_cache_bytes and a.arm not in ("lease", "repeat", "page-copy"):
        raise ProbeError("unsupported cache admission policy")
    if a.ipc != "configured" and not a.config:
        raise ProbeError("IPC selection requires a DataSystem deployment")
    if a.lab_client and (not a.config or not (lab or a.arm in ("page", "lease", "page-copy"))):
        raise ProbeError("historical KVClient only supports real whole-page groups")
    if a.arm in _DS:
        if a.placement == "fixture":
            if a.config or a.owner_id or a.consumer_id or a.arm == "registered":
                raise ProbeError("fixture is not a deployment")
        elif (not a.config or not a.owner_id or not a.consumer_id or a.owner_id == a.consumer_id):
            raise ProbeError("a deployment requires a private config and distinct A/B IDs")
    elif a.placement != "fixture" or a.config or a.owner_id or a.consumer_id:
        raise ProbeError("in-memory arms take no DataSystem arguments")
    if a.arm == "registered" and a.placement != "remote":
        raise ProbeError("the registered arm requires a remote source")
    if a.arm == "lab-width":
        if a.sequence != "second" or a.acquire not in (2, 4, 8, 14, 28) or a.submit not in (2, a.acquire):
            raise ProbeError("HS-090 requires step two and a supported acquisition/submission pair")
    elif lab and (a.acquire, a.submit) != (2, 2):
        raise ProbeError("Lab controls require --acquire 2 --submit 2")
    return dict(HISPARSE_READ_POLICY="exact" if exact or resident else "page",
                HISPARSE_INTEGRITY_MODE="standard" if exact or resident or a.standard else "strict",
                HISPARSE_PACKED_INTERVALS=str(int(exact)), HISPARSE_SCOPED_READS=str(int(not lab)),
                HISPARSE_PACK_READS=str(int(a.device == "cuda" and not lab and not resident)),
                HISPARSE_MAP_HOST="0", HISPARSE_BATCH_ACQUIRE="1",
                HISPARSE_STAGED_ACQUIRE_PAGES=str(0 if lab or resident or a.arm == "registered" else a.acquire),
                HISPARSE_STAGED_SUBMIT_PAGES=str(0 if lab or resident or a.arm == "registered" else a.submit),
                HISPARSE_LAB_MAPPED_GATHER=str(int(mapped and not mock_direct)), HISPARSE_STAGED_CACHE_ADMISSION_HITS=str(1 if a.row_cache_bytes else a.admission_hits),
                HISPARSE_STAGED_CACHE_BYTES=str(a.cache_bytes if a.arm in ("repeat", "page-copy") else 0),
                HISPARSE_LAB_LEASE_BYTES=str(a.cache_bytes if a.arm == "lease" else 0),
                HISPARSE_LAB_LEASE_RESERVE_BYTES=str(a.lease_reserve_bytes),
                HISPARSE_LAB_RANGE_CACHE_BYTES=str(a.cache_bytes if a.arm == "overlap" else 0),
                HISPARSE_STAGED_CACHE_ENTRIES=str(a.cache_entries), HISPARSE_PRIVATE_TAIL_BYTES=str(_PITCH if a.tail == "private" else 0), HISPARSE_ASYNC_SEAL_DEPTH="0",
                HISPARSE_READ_PROMOTE_RANGES="0", HISPARSE_READ_PROMOTE_BUDGET_BYTES="0",
                HISPARSE_SPARSE_CHUNK_BYTES="0", HISPARSE_CHUNK_INDEX_MAX_BPS="0")


def _legacy_store(config):
    from yr.datasystem.kv_client import KVClient

    options = config.get("client_options", {})
    if "client_options_file" in config:
        if "client_options" in config:
            raise ProbeError("configure only one client options source")
        options = json.loads(Path(config["client_options_file"]).read_bytes())

    def connect(node):
        params = {**options, **node}
        if params.get("service_discovery") is not None:
            raise ProbeError("historical client requires explicit worker endpoints")
        params["enable_cross_node_connection"] = False
        client = KVClient(**params)
        client.init()
        return client

    local, owner = connect(config["local"]), connect(config["owner"])
    return HiSparseStore(local, config["window_bytes"], owner_client=owner, namespace=config["namespace"],
                         expected_owner_id=config["expected_owner_id"], profile=True, packed_intervals=False)


def _store(a):
    window = a.window_bytes
    if a.arm.startswith("lab-"):
        window = (36 if a.arm in ("lab-pins", "lab-width") else 4) * _PITCH
    if window < _PITCH:
        raise ProbeError("window cannot hold one C4 page")
    packed = os.environ["HISPARSE_PACKED_INTERVALS"] == "1"
    if not a.config:
        return HiSparseStore(_PackedKV(), window, packed_intervals=packed, profile=True)
    config = json.loads(a.config.read_bytes())
    if config.get("backend", "datasystem") != "datasystem" or config.get("rh2d_mode", "staged") != "staged":
        raise ProbeError("use only a staged DataSystem configuration")
    endpoints = [(config[k]["host"], config[k]["port"]) for k in ("local", "owner")]
    if endpoints[0] == endpoints[1]:
        raise ProbeError("expected different local and remote workers")
    if a.arm in _DIRECT and a.direct_config is not None:
        expected = a.consumer_id if a.placement == "local" else a.owner_id
        direct = json.loads(a.direct_config.read_bytes())
        if direct.get("owner_id") != expected:
            raise ProbeError("URMA owner configuration does not match the requested placement")
        if direct.get("source") == "pool":
            from hisparse_onload.lab_direct import settings as direct_settings

            direct_settings(direct)
            if a.arm != "urma-read":
                raise ProbeError("registered SHM pools require one-sided READ")
    if a.placement == "local":
        config["owner"] = dict(config["local"])
    if a.ipc != "configured":
        from inspect import signature

        from yr.datasystem.kv_client import KVClient

        if "enable_exclusive_connection" not in signature(KVClient.__init__).parameters:
            raise Unsupported("this client has no exclusive IPC option")
        config["local"] = dict(config["local"], enable_exclusive_connection=a.ipc == "exclusive")
    if a.arm == "registered":
        if config.get("host_cache", {}).get("fill_path") != "dualreg":
            raise ProbeError("registered arm needs a configured dualreg host cache")
    elif config.get("host_cache"):
        raise ProbeError("reserve host_cache for the registered arm")
    config.pop("candidate_journal_dir", None)
    config.update(namespace="lab-" + uuid4().hex, window_bytes=window, profile=True, durable=False,
                  expected_owner_id=a.consumer_id if a.placement == "local" else a.owner_id,
                  rh2d_mode="staged", packed_intervals=packed, integrity_mode=os.environ["HISPARSE_INTEGRITY_MODE"])
    if a.lab_client:
        return _legacy_store(config)
    store = ops.open_store(config, host_only=a.arm != "registered")
    if a.arm in _DIRECT:
        store._lab_namespace = config["namespace"]
    return store


def _placement(a, pages, initial=False):
    if not a.config:
        return None
    count = 0
    for page in pages:
        (size, ids), = page.transfer.store.locations([page.ref])
        ids = set(ids)
        owner = a.consumer_id if a.placement == "local" else a.owner_id
        if (size != _PITCH or owner not in ids or ids - {owner, a.consumer_id}
                or ((initial or a.arm in _DIRECT) and ids != {owner})):
            raise ProbeError("unexpected C4 page size or placement")
        count += a.consumer_id in ids
    return count


class Reader:
    def __init__(self, a, work, pairs, pins):
        self.a, self.work, self.handles = a, work, None
        self.reclaim_keys = []
        self.data_receipt = os.getenv("HISPARSE_PRIVATE_DATA_RECEIPT") == "1"
        self.join_newest = os.getenv("HISPARSE_LAB_JOIN_NEWEST") == "1"
        self.tail = None
        if a.tail == "private":
            from .lab_tail import SnapshotWriter
            self.tail = SnapshotWriter(a.seal_every)
        self.direct = None
        self.keep_newest = os.getenv("HISPARSE_LAB_KEEP_NEWEST") == "1"
        self.kept_row = None
        self.store = _store(a)
        write_base = None
        capacity = int(os.getenv("HISPARSE_LAB_WRITE_BASE_BYTES", "0"))
        if capacity:
            from hisparse_onload.lab_write_base import WriteBase

            write_base = WriteBase(capacity)
        self.tx = ops.PageTransfer(self.store, mapped=False, profile=True, write_base=write_base)
        if a.arm == "registered" and getattr(self.tx.host_cache, "fill_path", None) != "dualreg":
            raise Unsupported("registered path was not activated")
        self.source = work.Source(self.tx, num_pages=66)
        if a.arm in ("lab-pins", "lab-width"):
            self.handles = pins.HandleCache(self.store, 32, batch_pages=a.acquire)
        if a.arm == "lab-width":
            self.copies = []
            self.source.private_batch = partial(pairs.gather, self.store, merge=True, cache=self.handles,
                                                submit_pages=a.submit, submitted_pages=self.copies)
        elif a.arm in ("lab-pairs", "lab-pins"):
            self.source.private_batch = partial(pairs.gather, self.store, merge=True, cache=self.handles)
        elif a.arm not in _RESIDENT + ("registered", "lab-rows") and not self.tx.scoped_reads:
            raise Unsupported("SDK lacks cross-scope acquisition for this policy")

    def prepare_direct(self):
        from hisparse_onload.lab_direct import open_direct
        from hisparse_onload.lab_local import HostConsumer, LocalSession
        from hisparse_onload.lab_ranges import C4Consumer, DirectGather, planner_backend

        opened = perf_counter_ns()
        local = self.a.arm == "local-direct"

        auto = None
        if self.a.row_auto:
            from hisparse_onload.lab_row_auto import AutoRows
            auto = AutoRows(self.a.placement, self.a.row_routes, self.a.device == "cuda",
                            self.a.row_cache_bytes, self.a.row_epoch)

        def consumer(mapped=False, hybrid=False):
            if local and self.work.hot.device.type == "cpu":
                return HostConsumer()
            instance = (C4Consumer(self.work.hot.device, True, hybrid=True) if hybrid
                        else C4Consumer(self.work.hot.device, mapped or self.a.mapped))
            if self.a.diagnose and hasattr(instance, "measure"):
                instance.measure()
            return instance

        def consumers(hybrid):
            return (consumer(True, hybrid), consumer(True, hybrid) if self.a.pipeline != "sync" else None)

        try:
            first = consumer()
            second = consumer() if self.a.pipeline != "sync" else None
            mapped = consumers(False) if auto and set(auto.routes).intersection(("mapped", "direct")) else None
            hybrid = consumers(True) if auto and "hybrid" in auto.routes else None
            session = (LocalSession(self.store, self.work.hot.device) if local else
                       open_direct(self.a.direct_config, self.store, self.a.arm.removeprefix("urma-")))
        except NotImplementedError as exc:
            raise Unsupported(str(exc)) from exc
        try:
            budget = 0 if auto and len(auto.routes) == 1 else self.a.row_cache_bytes
            self.direct = DirectGather(self.store, session, first, self.a.direct_policy, self.a.overread_bps,
                                       pipeline=self.a.pipeline, tile_pages=self.a.tile_pages, second=second,
                                       row_cache_bytes=budget, admission_hits=self.a.admission_hits,
                                       row_cache_policy=self.a.row_cache_policy, direct_fill=self.a.row_cache_direct_fill)
            if auto and budget:
                self.direct.enable_auto(auto, mapped, hybrid)
        except BaseException:
            session.close()
            raise
        self.source.private_batch = self.direct.gather
        if self.direct.worker_slots and self.a.worker:
            self.source.worker_slots = self.direct
        prepared = perf_counter_ns()
        self.direct.prepare(self.source.pages.values())
        finished = perf_counter_ns()
        fields = ("source", "max_pages", "slab_bytes", "chain", "depth", "cq_batch", "max_sge", "timeout_ms",
                  "tp_type", "compact_io", "version", "binding_cache_entries", "pool_bytes", "pool_isolated",
                  "pool_chunk_bytes", "pool_split_bindings")
        return dict(direct_open_ns=prepared - opened, direct_prepare_ns=finished - prepared,
                    **({"row_auto": auto.snapshot()} if auto and not budget else {}),
                    direct_options=dict(overread_bps=self.a.overread_bps, planner=planner_backend(),
                                        slow_scatter=os.getenv("HISPARSE_LAB_SLOW_SCATTER") == "1",
                                        **{k: session.config[k] for k in fields if k in session.config}),
                    direct_policy=self.a.direct_policy, direct_initial=session.stats())

    def mirror(self, start, count):
        if self.handles and start >= 4096 and 65 in self.source.pages:
            self.handles.invalidate(self.source.pages[65].ref)
        if self.direct and not self.tail and not self.keep_newest and 65 in self.source.pages:
            self.direct.retire(self.source.pages[65])
        base = getattr(self.tx, "write_base", None)
        scope = base.exclusive(self.source.pages.get(65)) if (
            base is not None and start >= 4096 and count == 1 and self.tail is None) else nullcontext()
        with scope:
            if hasattr(self, "worker_mirror"):
                self.worker_mirror(start, count)
            else:
                self.source.mirror(self.work.full.squeeze(2), [(start, 64 + start, count)])
        if self.direct:
            if self.tail:
                self.tail.append(self.source.pages[65], start - 4095)
            elif not self.keep_newest:
                self.direct.prepare([self.source.pages[65]])

    def snapshot(self):
        values = self.tx.stats()
        if self.direct:
            values.update(self.direct.session.stats())
        for key, value in self.store.profile_snapshot().items():
            if key in values:
                raise ProbeError("SDK and transfer metrics overlap")
            values[key] = value
        if self.handles:
            values.update(handle_hits=self.handles.hits, handle_evictions=self.handles.evictions)
        return values

    def track_versions(self, blocks):
        if self.a.verify_reclaim:
            for index in blocks:
                page = self.source.pages[index]
                self.track_ref(page.transfer.store, page.ref)

    def track_ref(self, scope, ref):
        if self.a.verify_reclaim:
            if getattr(scope, "_data_receipt", False) != self.data_receipt:
                raise ProbeError("unexpected private commit format")
            self.reclaim_keys.extend((ref.key, scope._key("intent", ref.op_id), scope._key("receipt", ref.op_id)))

    def check_live_keys(self):
        if not self.a.verify_reclaim:
            return
        sample = self.reclaim_keys[:3] + self.reclaim_keys[-3:]
        for client in (self.store._reader, self.store._writer):
            query = getattr(client, "query_object_sizes", None)
            if not callable(query):
                raise Unsupported("reclaim audit requires the size query")
            sizes = query(sample)
            if (len(sizes) != len(sample) or any(size != _PITCH for size in sizes[::3])
                    or min(sizes[1::3]) <= 0 or any((size != 0 if self.data_receipt else size <= 0)
                                                 for size in sizes[2::3])):
                raise ProbeError("live private data or commit metadata is missing")

    def verify_reclaimed(self):
        if self.source.pages or self.source.retired:
            raise ProbeError("private pages not retired")
        keys = self.reclaim_keys
        if len(set(keys)) != len(keys):
            raise ProbeError("duplicate private page version")
        for client in (self.store._reader, self.store._writer):
            for i in range(0, len(keys), 64):
                group = keys[i:i+64]
                sizes = client.query_object_sizes(group)
                if len(sizes) != len(group) or any(sizes):
                    raise ProbeError("private data or commit metadata still visible")
        width = 2 if self.data_receipt else 3
        versions = len(keys) // 3
        return dict(versions=versions, keys=versions*width, probed_keys=len(keys), clients=2,
                    live_sample=2*width, data_receipt=self.data_receipt, remaining=0)

    def reset_handles(self):
        if self.handles:
            for ref in tuple(self.handles.pins):
                self.handles.discard(ref)

    def close(self):
        if self.tail:
            try:
                self.tail.close()
            finally:
                self._close_pages()
        else:
            self._close_pages()

    def _close_pages(self):
        self.reset_handles()
        if self.direct:
            self.direct.close()
        self.source.close()
        if self.tx.host_cache:
            self.tx.host_cache.close()
        if self.store.window_used or self.tx.stats().get("read_staged_cache_used_bytes", 0):
            raise ProbeError("undrained staged storage")


def _delta(old, new):
    return {k: v - old.get(k, 0) for k, v in new.items()
            if v != old.get(k, 0) and not k.endswith(("_used_bytes", "_entries", "_peak_bytes", "_capacity_bytes", "_reserve_bytes"))}


def _copy(work, reader, arm, group, blocks, extra):
    if not group:
        return
    if reader:
        start = perf_counter_ns()
        if hasattr(reader, "worker_copy"):
            reader.worker_copy(group)
        else:
            reader.source.gather_misses(work.hot, blocks, group)
        extra["framework_gather_ns"] += perf_counter_ns() - start
        return
    if arm == "mapped":
        ticket = gather_cached_batch([(work.host, work.hot, work.layout, work.layout, group)])
    else:
        ticket = ops.gather_rows(work.dram, work.hot, work.layout, work.layout, group, mapped=False)
    ticket.wait()
    extra.update(getattr(ticket, "lab_counters", {}))
    if ticket.copied_bytes != len(group) * 584:
        raise ProbeError("incomplete host copy")


def _decode(work, query, full):
    if hasattr(work, "worker_decode"):
        return work.worker_decode(query, full)
    work.decode(query=query, compressed_kv_cache=work.full if full else work.cache,
                extra_sparse_indices=(work.top if full else work.output).view(1, 1, 512), **work.args)


def _restore(work, ref):
    import torch

    work.hot.copy_(ref["hot"])
    for tensor, field in ((work.tags, "tags"), (work.order, "order")):
        tensor[0].copy_(torch.tensor(ref[field], dtype=tensor.dtype))


def _step(work, resolver, reader, a, step, blocks, events, baseline):
    import torch

    index, ref = step - 1, work.refs[step - 1]
    query = work.queries[index:index + 1]
    work.top.copy_(work.selected[index:index + 1])
    work.output.fill_(-1)
    work.lengths.fill_(4096 + step // 4)
    work.plan["counts"].fill_(-1)
    out = work.args["out"]
    out.fill_(float("nan"))
    if not work.bound and a.arm != "hbm":
        work.output[0].copy_(torch.tensor(ref["slots"], dtype=work.output.dtype))
    before = reader.snapshot() if reader else {}
    work.sync()
    extra = Counter()
    rows, latest = ref["pairs"], ref["latest"]
    newest = len(latest)
    path = getattr(work, "replay_path", None)
    queue = path.queue if path else None
    graph = bool(path and path.cuda)
    fused = bool(graph and path.fused)
    if reader and reader.keep_newest and (step % 4 == 0 or queue and step == 1):
        if latest != [(reader.kept_row, 512)]:
            raise ProbeError("missing latest C4 device row")
        extra["gpu_kept_newest"] = 1
        reader.kept_row = None
    native = a.arm == "native"
    gpu = reader.direct.gpu_hits if reader and reader.direct else None
    trace = None
    if reader and reader.direct and a.diagnose:
        trace = reader.direct.trace = []
    cpu = thread_time_ns()
    start = perf_counter_ns()
    if events:
        events[0].record()
    if a.arm != "hbm" and work.bound:
        if latest:
            work.tags[0, 512] = latest[0][0]
        if not fused:
            work.bound.resolve()
    if events:
        events[1].record()
    resolved = perf_counter_ns()
    if work.bound and a.arm != "hbm" and not native and not gpu:
        rows = resolver.export(work.plan)
    exported = perf_counter_ns()
    if a.arm != "hbm":
        if extra.get("gpu_kept_newest"):
            latest = []
        if queue:
            if latest:
                raise ProbeError("unexpected uncached latest row")
            if not graph:
                queue.reference(rows)
            elif not fused:
                queue.capture(path.stream.cuda_stream)
        elif gpu:
            if latest and not reader.join_newest:
                _copy(work, reader, a.arm, latest, blocks, extra)
            rows = gpu.split(None if gpu.cuda else rows, extra, trace)
        joined = bool(latest and rows and reader and getattr(reader, "join_newest", False))
        if joined:
            extra["read_joined_calls"] = 1
        elif not gpu or reader.join_newest:
            _copy(work, reader, a.arm, latest, blocks, extra)
        if fused:
            path.launch(query, extra)
        elif native:
            before_copy = perf_counter_ns()
            work.bound.copy()
            extra["native_copy_submit_ns"] = perf_counter_ns() - before_copy
        elif not queue:
            _copy(work, reader, a.arm, [*latest, *rows] if joined else rows, blocks, extra)
    if events:
        events[2].record()
    if a.fence:
        work.sync()
    gathered = perf_counter_ns()
    if not graph:
        _decode(work, query, a.arm == "hbm")
    elif not fused:
        path.launch(query, extra)
    if events:
        events[3].record()
    work.sync()
    if reader and reader.direct and not queue:
        reader.direct.drain()
        auto = reader.direct.auto
        if auto and len(auto.routes) > 1:
            decide = perf_counter_ns()
            reader.direct.complete_step(gathered-exported, decide-exported)
            extra["row_auto_decision_ns"] = perf_counter_ns()-decide
            extra["row_auto_drain_ns"] = decide-gathered
    end = perf_counter_ns()
    cpu = thread_time_ns() - cpu
    if path:
        path.observe(extra, len(ref["pairs"]))
    totals = _delta(before, reader.snapshot()) if reader else {}
    if "framework_gather_ns" in extra and reader.direct:
        extra["framework_outside_direct_ns"] = extra["framework_gather_ns"] - totals.get("read_ns", 0)
    totals.update(extra)
    if trace is not None:
        reader.direct.trace = None
    if not torch.equal(out, baseline[step]) or not torch.isfinite(out).all():
        if graph:
            raise ProbeError(f"attention mismatch or failed graph (device error {path.audit[2].item()})")
        raise ProbeError("attention output differs from full history")
    if a.arm != "hbm":
        if native or gpu and work.bound:
            rows = resolver.export(work.plan)
        elif gpu:
            rows = ref["pairs"]
        if gpu and (gpu.pending or totals["gpu_hit_rows"] + totals["gpu_miss_rows"] != len(rows)):
            raise ProbeError("GPU partition or cache admission mismatch")
        if rows != ref["pairs"] or not torch.equal(work.hot.cpu(), ref["hot"]):
            raise ProbeError("wrong C4 selection, values, scales, padding or newest row")
        if work.bound and any(t[0].tolist() != ref[k] for t, k in (
                (work.tags, "tags"), (work.order, "order"), (work.output, "slots"))):
            raise ProbeError("invalid GPU tags, LRU or attention slots")
        if reader and totals.get("read_selected_bytes", 0) + totals.get("gpu_hit_rows", 0)*584 != (len(rows) + len(latest)) * 584:
            raise ProbeError("read volume does not match selected rows")
    if events:
        for key, left, right in zip(("resolve", "onload", "attention"), events, events[1:]):
            totals["stream_" + key + "_ns"] = round(left.elapsed_time(right) * 1e6)
    service = {}
    if queue and a.diagnose and extra["gpu_miss_rows"]:
        left, right = queue.issuer.last[2:4]
        if not start <= left <= right <= end:
            raise ProbeError("service interval outside replay")
        service["issuer_interval"] = [left, right]
        if getattr(queue.issuer, "stages", None) is not None:
            service["issuer_stages"] = list(queue.issuer.stages)
    return dict(step=step, start_ns=start, end_ns=end, wall_ns=end - start, thread_cpu_ns=cpu, **service,
                **({"subphases": trace} if trace is not None else {}),
                resolve_submit_ns=resolved-start, plan_export_ns=exported-resolved, onload_ns=gathered-exported,
                attention_and_drain_ns=end-gathered, misses=len(rows), newest=newest, pages=len(ref["pages"]),
                output_sha256=digest(out), metrics=totals)


def _mirror(work, reader, arm, start, count):
    if arm == "hbm":
        return 0
    before = perf_counter_ns()
    if reader:
        reader.mirror(start, count)
    else:
        pairs = [(k, k) for k in range(start, start+count)]
        ops.write_blocks(work.raw.flatten(), work.dram, work.layout, work.layout, pairs, mapped=False).wait()
    work.sync()
    return perf_counter_ns() - before


def _summarize(rows):
    stats = {k: _latency([row[k] for row in rows]) for k in (
        "wall_ns", "thread_cpu_ns", "resolve_submit_ns", "plan_export_ns",
        "onload_ns", "attention_and_drain_ns", "incremental_write_ns")}
    keys = set().union(*(r["metrics"] for r in rows))
    totals = {k: sum(row["metrics"].get(k, 0) for row in rows) for k in sorted(keys)}
    payload = sum((r["misses"] + r["newest"])*584 for r in rows)
    return dict(samples=len(rows), selected_bytes=payload, totals=totals, timings=stats,
                output_sha256=sha256("".join(r["output_sha256"] for r in rows).encode()).hexdigest())


def _classify(rows, samples, writer_tid=None, retire_tid=None):
    from bisect import bisect_right

    starts = [r["write_begin_ns"] for r in rows]
    for call in samples:
        i = bisect_right(starts, call["start_ns"]) - 1
        if i < 0:
            raise ProbeError("read outside step")
        row = rows[i]
        begin = row["start_ns"] + row["resolve_submit_ns"] + row["plan_export_ns"]
        end = begin + row["onload_ns"]
        stage = ("async_write" if writer_tid and call.get("tid") == writer_tid else
                 "async_retire" if retire_tid and call.get("tid") == retire_tid else
                 "write" if call["start_ns"] < row["start_ns"] else
                 "read" if begin <= call["start_ns"] < end else "other")
        call.update(ordinal=i, step=row["step"], stage=stage, warmup=row["warmup"])
    walls = [c["wall_ns"] for c in samples if not c["warmup"] and c["stage"] == "read"]
    return dict(sdk_samples=len(samples), sdk_reads=len(walls), sdk_over_3ms=sum(t > 3000000 for t in walls),
                sdk_per_call_ns=_latency(walls) if walls else None)


def _arm(a, seq, work, resolver, pairs, pins, *, worker=None):
    import torch

    from hisparse_onload.lab_rpc import ClientTrace

    rows, baseline = [], {}
    reader = Reader(a, work, pairs, pins) if a.arm in _DS else None
    trace = ClientTrace(reader.store) if a.diagnose and reader else None
    events = None
    if a.diagnose and a.device == "cuda":
        events = [torch.cuda.Event(enable_timing=True) for _ in range(4)]
        for event in events:
            event.record()
    summary = {}
    work.replay_path = None
    with ExitStack() as cleanup:
        if work.bound:
            cleanup.callback(lambda: work.bound.binding.close())
        if reader:
            cleanup.callback(reader.close)
        try:
            if worker:
                worker.attach(reader)
            work.reset()
            summary["history_ns"] = _mirror(work, reader, a.arm, 0, 4096)
            if reader:
                reader.track_versions(range(1, 65))
                summary["history_metrics"] = reader.snapshot()
                refs = (list(reader.source.pages.values()) if a.arm in _RESIDENT else
                        [reader.source.pages[p+1] for p in work.refs[1]["pages"]])
                summary["placement_sample_pages"] = len(refs)
                summary["a_replicas_initial"] = _placement(a, refs, True)
                if a.arm in _RESIDENT:
                    summary.update(reader.prepare_direct())
                    if os.getenv("HISPARSE_LAB_GPU_HITS") == "1":
                        from hisparse_onload.lab_gpu_hits import GpuHits

                        setup = perf_counter_ns()
                        gpu = GpuHits(reader.direct, reader.source, work, resolver,
                                      int(os.getenv("HISPARSE_LAB_GPU_BYTES", "262144")))
                        if reader.direct.fuse_h2d:
                            reader.direct.consumer.bind_slot(reader.direct.session.slab[:gpu.scratch])
                        work.sync()
                        summary["gpu_directory"] = dict(rows=gpu.capacity, cache_bytes=gpu.cache.numel(),
                                                        scratch_bytes=gpu.scratch, setup_ns=perf_counter_ns()-setup,
                                                        keep_newest=reader.keep_newest,
                                                        backend="cuda" if gpu.cuda else "cpu_oracle")
                    summary["direct_setup_profile"] = _delta(summary["history_metrics"], reader.snapshot())
                if a.placement == "replica":
                    for page in refs:
                        page.transfer.store.acquire_read(page.ref).release()
                summary["a_replicas_ready"] = _placement(a, refs)
                if a.placement == "replica" and summary["a_replicas_ready"] != len(refs):
                    raise ProbeError("replica control did not materialize on A")
            if a.sequence == "second":
                indices = [2] * (a.warmup + a.iterations)
            else:
                indices = range(1, a.steps+1)
            for step in dict.fromkeys(indices):
                work.top.copy_(work.selected[step-1:step])
                _decode(work, work.queries[step-1:step], True)
                baseline[step] = work.args["out"].clone()
            work.sync()
            if os.getenv("HISPARSE_LAB_MISS_QUEUE") == "1" or os.getenv("HISPARSE_LAB_GRAPH") == "1":
                from .lab_queue_graph import ReplayPath

                work.replay_path = ReplayPath(a, work, worker, reader)
            start_snapshot = reader.snapshot() if reader else {}
            from .lab_gc import SequenceCollections

            sequence_begin = perf_counter_ns()
            collections = SequenceCollections(summary)
            cleanup.callback(collections.close)
            measured_start = a.warmup if a.sequence == "second" else 0
            with trace if trace else nullcontext():
                for iteration, step in enumerate(indices):
                    if iteration == measured_start:
                        collections.start()
                    if a.sequence == "second":
                        _restore(work, work.refs[0])
                    if a.arm == "lab-width":
                        reader.reset_handles()
                        reader.copies.clear()
                    elapsed = 0
                    incremental = reader and reader.direct and step % 4 == 0
                    if incremental:
                        old = reader.snapshot()
                    write_begin = perf_counter_ns()
                    if reader and reader.tail:
                        reader.tail.check()
                        elapsed = perf_counter_ns() - write_begin
                    if step % 4 == 0:
                        elapsed += _mirror(work, reader, a.arm, 4095 + step // 4, 1)
                        if reader and not reader.tail:
                            reader.track_versions((65,))
                    if incremental:
                        update = _delta(old, reader.snapshot())
                    step_fn = worker.step if worker else _step
                    row = step_fn(work, resolver, reader, a, step, seq.BLOCKS, events, baseline)
                    if incremental:
                        row["direct_update"] = update
                    if a.arm == "lab-width":
                        if (reader.copies != [min(a.submit, 28-i) for i in range(0, 28, a.submit)]
                                or row["metrics"].get("read_native_calls") != (27 // a.acquire) + 1
                                or reader.handles.hits):
                            raise ProbeError("HS-090 batch or cold handle coverage mismatch")
                    row.update(ordinal=iteration, write_begin_ns=write_begin, incremental_write_ns=elapsed,
                               warmup=a.sequence == "second" and iteration < a.warmup)
                    rows.append(row)
            if reader and reader.tail:
                summary["tail_write"] = reader.tail.finish(reader.track_ref)
            collections.close()
            summary["sequence_wall_ns"] = perf_counter_ns() - sequence_begin
            if work.replay_path:
                burst = int(os.getenv("HISPARSE_LAB_GRAPH_BURST", "0"))
                if burst:
                    summary["graph_burst"] = work.replay_path.burst(burst, baseline[2])
                work.replay_path.close(summary)
                work.replay_path.verify(rows)
            if reader:
                summary["write_profile"] = {k: v for k, v in _delta(start_snapshot, reader.snapshot()).items()
                                            if k.startswith(("write_", "commit"))}
                reader.check_live_keys()
                if reader.direct:
                    refs = [p for k, p in reader.source.pages.items() if k != 65 or not reader.tail]
                    if reader.direct.gpu_hits:
                        reader.direct.gpu_hits.check_scope(reader.source)
                    summary["direct_final"] = reader.direct.session.stats()
                    if reader.direct.auto:
                        summary["row_auto"] = reader.direct.auto.snapshot()
                    if reader.direct.row_cache:
                        summary["row_cache"] = dict(reader.direct.row_cache.snapshot(), policy=a.row_cache_policy,
                                                    join_enabled=reader.join_newest,
                                                    hybrid=bool(getattr(reader.direct.consumer, "hybrid", False)),
                                                    admission_hits=a.admission_hits, direct_fill=a.row_cache_direct_fill)
                summary.update(a_replicas_final=_placement(a, refs), window_bytes=reader.store.window_bytes,
                               peak_window_bytes=reader.store.peak_window_bytes)
                if a.arm == "registered":
                    cache = reader.tx.host_cache.stats()
                    summary["registered_cache"] = {k: cache[k] for k in (
                        "slab_registrations", "registered_fill_pages", "registered_fill_bytes",
                        "cpu_copy_bytes", "peak_used_bytes", "capacity_bytes", "quarantined_bytes")}
                    summary["registration"] = cache["registration"]
                if reader.tx.staged_cache is not None:
                    summary["before_close_window_bytes"] = reader.store.window_used
                    summary["cache"] = reader.tx.staged_cache.stats()
        except BaseException as error:
            try:
                if work.replay_path:
                    work.replay_path.close(summary)
                if isinstance(error, ops.DrainError):
                    raise error
            except ops.DrainError:
                _quarantined.append((cleanup.pop_all(), reader, work, resolver, events))
                raise
            raise
        release = perf_counter_ns()
    summary.update(release_ns=perf_counter_ns() - release, window_used=reader.store.window_used if reader else None)
    if a.arm == "registered":
        summary["registration_after_close"] = reader.tx.host_cache.stats()["registration"]
    if reader and reader.direct:
        summary["direct_after_close"] = reader.direct.session.stats()
        if reader.direct.row_cache:
            after = reader.direct.row_cache.snapshot()
            summary["row_cache_after_close"] = after
            if after["rows"] or after["pages"] or after["held_rows"]:
                raise ProbeError("cache entries survived owner release")
    if reader and a.verify_reclaim:
        summary["reclaim"] = reader.verify_reclaimed()
    if reader and reader.tx.staged_cache is not None:
        summary["cache_after_close"] = reader.tx.staged_cache.stats()
    if trace:
        samples = trace.snapshot()
        tail = summary.get("tail_write", {})
        retire_tid = tail.get("async_retirement", {}).get("retire_tid")
        summary.update(_classify(rows, samples, tail.get("writer_tid"), retire_tid), trace_dropped=trace.dropped)
    else:
        samples = []
    if a.row_auto and summary["row_auto"]["routes"] == ["off"]:
        for row in rows:
            totals = row["metrics"]
            totals.update(row_auto_off_tiles=totals.get("direct_transfers", 0),
                          row_auto_bypass_rows=totals.get("direct_bytes", 0) // 584)
    measured = [row for row in rows if not row["warmup"]]
    summary.update(_summarize(measured))
    summary["critical_path_ns"] = sum(r["wall_ns"] + r["incremental_write_ns"] for r in measured) + (
        summary.get("tail_write", {}).get("drain_ns", 0))
    if a.sequence == "decode" and len(measured) > 1:
        summary["later_steps"] = _summarize(measured[1:])
    totals = summary["totals"]
    if reader and reader.direct and reader.direct.row_cache:
        hits, misses = totals.get("row_cache_hits", 0), totals.get("row_cache_misses", 0)
        batches = totals.get("row_cache_batches", 0)
        if not reader.direct.auto and (not hits + misses or not batches):
            raise ProbeError("no row cache lookups")
        summary["row_cache"].update(hit_fraction=hits / (hits + misses) if hits + misses else None,
                                    full_batch_fraction=totals.get("row_cache_full_batches", 0) / batches if batches else None,
                                    skipped_source_bytes=hits * 584)
    if reader and reader.direct and a.pipeline != "sync" and a.device == "cuda":
        expected = (totals.get("row_cache_tiles", 0) + totals.get("row_auto_off_tiles", 0) if reader.direct.auto
                    else totals.get("row_cache_tiles", totals.get("direct_transfers")))
        if totals.get("direct_slot_completions", 0) != expected:
            raise ProbeError("unconfirmed GPU slot recycling")
    if a.row_auto and reader.direct.row_cache:
        summary["row_cache"].update(hybrid=reader.direct.auto.current == "hybrid",
                                    direct_fill=reader.direct.auto.current == "direct")
    if a.mapped or a.arm == "mapped":
        summary["mapped_confirmed"] = (totals.get("read_lab_mapped_payload_bytes", 0) == summary["selected_bytes"] - totals.get("read_tail_pages", 0) * 584
                                       and not totals.get("read_lab_mapped_fallback_batches"))
    return summary, rows, samples


def _check_direct(arm, totals, policy=None, overread_bps=0):
    batches, wrs = totals.get("direct_transfers", 0), totals.get("direct_wr_count", 0)
    local = arm == "local-direct"
    if local and (wrs or totals.get("direct_control_calls") or totals.get("direct_local_copy_bytes") != totals.get("direct_bytes")):
        raise ProbeError("local lease path or copy evidence missing")
    hits, misses = totals.get("row_cache_hits", 0), totals.get("row_cache_misses", 0)
    cached = bool(totals.get("row_cache_tiles"))
    full = cached and hits > 0 and not misses
    if "gpu_status_calls" in totals:
        full = not totals.get("read_selected_bytes")
    moved = totals.get("direct_bytes", 0)
    if cached and (misses * 584 != moved or totals["row_cache_tiles"] != batches + totals.get("row_cache_full_tiles", 0)
                   or hits < 0 or misses < 0 or not 0 < (hits + misses) * 584 <= totals["read_selected_bytes"]):
        raise ProbeError("inconsistent row-cache coverage")
    if ((full and (batches or wrs or totals.get("direct_cqe_count") or moved or totals.get("direct_metadata_hits")))
            or (not full and (batches <= 0 or moved <= 0 or (not local and (wrs <= 0 or totals.get("direct_cqe_count") != wrs))))
            or moved != totals.get("read_direct_planned_bytes", 0)
            or batches != totals.get("read_submits", 0) or totals.get("read_native_calls") or totals.get("materializations")
            or totals.get("direct_prepare_calls") or totals.get("direct_retire_calls")
            or totals.get("direct_source_copy_bytes") or totals.get("direct_owner_registrations")
            or totals.get("direct_imports") or totals.get("direct_pool_registered_bytes")
            or totals.get("direct_pool_accounted_bytes") or totals.get("direct_pool_split_pages")
            or totals.get("direct_pool_reused_bindings")):
        raise ProbeError("incomplete URMA evidence or unexpected SDK access in reader")
    if policy is not None:
        useful, extra = totals.get("read_direct_useful_bytes", 0), totals.get("read_direct_extra_bytes", 0)
        if ((not full and not 0 < useful <= totals["read_selected_bytes"]) or extra < 0 or useful + extra != moved
                or (policy == "exact" and extra) or (policy == "adaptive" and extra * 10000 > useful * overread_bps)):
            raise ProbeError("inconsistent or excessive registered payload")
    if totals.get("direct_metadata_hits", 0) < batches:
        raise ProbeError("missing resident metadata lookups")
    if arm == "urma-read" and (totals.get("direct_control_calls") or totals.get("direct_write_requests")):
        raise ProbeError("one-sided read used a control request during onload")
    if arm == "urma-write" and (totals.get("direct_write_requests", 0) != batches
                                or totals.get("direct_control_calls", 0) != batches):
        raise ProbeError("missing owner WRITE requests")


def _check_gpu_submits(summary, rows=None):
    directory = summary.get("gpu_directory")
    flag = summary.get("runtime", {}).get("flags", {}).get("HISPARSE_LAB_GPU_HITS")
    flags = summary.get("runtime", {}).get("flags", {})
    queue = summary.get("miss_queue")
    if ((flags.get("HISPARSE_LAB_MISS_QUEUE") == "1") != bool(queue)
            or (flags.get("HISPARSE_LAB_GRAPH") == "1") != bool(summary.get("cuda_graph"))
            or queue and (not directory or summary["device"] == "cuda" and not summary.get("cuda_graph"))):
        raise ProbeError("missing queue or graph evidence")
    if bool(directory) != (flag == "1"):
        raise ProbeError("missing GPU directory activation evidence")
    if directory:
        size = directory["cache_bytes"]
        if (not rows or size != directory["rows"] // 64 * _PITCH or directory["rows"] % 64
                or not 0 < directory["rows"] < 4096 or directory["scratch_bytes"] < 513 * 632
                or size + directory["scratch_bytes"] != summary["direct_options"]["slab_bytes"]
                or directory["backend"] != ("cuda" if summary["device"] == "cuda" else "cpu_oracle")
                or summary["arm"] not in ("local-direct", "urma-read") or not summary.get("worker")):
            raise ProbeError("invalid GPU directory scope")
        keep = summary["runtime"]["flags"].get("HISPARSE_LAB_KEEP_NEWEST") == "1"
        if keep != directory.get("keep_newest", False):
            raise ProbeError("latest-slot configuration mismatch")
        native = flags.get("HISPARSE_LAB_QUEUE_NATIVE") == "1"
        early = flags.get("HISPARSE_LAB_QUEUE_EARLY") == "1"
        if queue and (queue.get("native", False) != native or queue.get("early", False) != early):
            raise ProbeError("issuer dispatch flags mismatch")
        seq = 0
        for row in rows:
            m = row["metrics"]
            kept = int(keep and (row["step"] % 4 == 0 or bool(queue) and row["step"] == 1))
            if m.get("gpu_kept_newest", 0) != kept or kept > row["newest"]:
                raise ProbeError("wrong device-local newest count")
            hit, miss = m["gpu_hit_rows"], m["gpu_miss_rows"]
            cold = (miss + row["newest"] - kept) * 584
            seq += int(miss > 0)
            if queue and (m.get("direct_issuer_batches", 0) != int(native and miss > 0)
                          or m.get("gpu_credit_bytes", 0) != (4 if early and miss else 0)
                          or m.get("gpu_copy_window_ns", 0) + m.get("gpu_exposed_wait_ns", m.get("gpu_queue_wait_ns")) != m.get("gpu_queue_wait_ns")
                          or bool(m.get("gpu_copy_window_ns")) != bool(early and hit and miss and summary["device"] == "cuda")
                          or m.get("gpu_queue_seq") != seq or m.get("gpu_scatter_bytes") != cold
                          or bool(m.get("gpu_service_ns")) != bool(miss)
                          or bool(m.get("gpu_queue_wait_ns")) != bool(miss and summary["device"] == "cuda")
                          or m.get("read_direct_h2d_calls") or m.get("read_direct_h2d_bytes")):
                raise ProbeError("unexpected notification, wait or duplicate H2D")
            expected = (8 + 8*miss if miss else 0) if queue else 4 + 8*miss
            if (min(hit, miss) < 0 or hit + miss != row["misses"] or m["gpu_status_calls"] != int(not queue)
                    or m["gpu_plan_bytes"] != expected or m["gpu_notice_calls"] != int(miss > 0)
                    or m.get("gpu_refill_rows", 0) != min(miss, directory["rows"])
                    or m.get("read_selected_bytes", 0) != cold or m.get("direct_bytes", 0) != cold
                    or m.get("direct_transfers", 0) != bool(miss) + row["newest"] - kept - m.get("read_joined_calls", 0)):
                raise ProbeError("mismatched GPU hits, CPU notifications or physical reads")
        if queue:
            if (queue["planner"] not in (("native_bitmap",) if native else ("miss_plan", "worker_plan"))
                    or queue["notifications"] != seq or queue["replays"] != len(rows) or queue["mailbox_bytes"] != 16640
                    or queue["backend"] != directory["backend"] or queue["thread_ns"] <= 0
                    or queue["polls"] < seq or queue["parks"] > queue["polls"]):
                raise ProbeError("cold service accounting mismatch")
            return
    if "row_auto" in summary:
        from hisparse_onload.lab_row_auto import audit_steps
        if rows is None:
            raise ProbeError("automatic routing needs per-step evidence")
        audit_steps(summary, rows)
        return
    if summary["device"] != "cuda" or summary["arm"] not in _RESIDENT:
        return
    counts = summary["totals"]
    mapped = summary.get("mapped_confirmed") is True
    fused = summary.get("runtime", {}).get("fuse_h2d", False) and not mapped
    batches = counts.get("row_cache_tiles", counts.get("direct_transfers", 0))
    size = counts.get("direct_bytes", 0) + 584 * counts.get("row_cache_hits", 0) + counts.get("read_direct_descriptor_bytes", 0)
    overlap = counts.get("row_cache_overlap_tiles", 0)
    cutoff = (summary.get("row_cache") or {}).get("overlap_min", 0)
    if cutoff or overlap:
        hot = counts.get("row_cache_overlap_selected_bytes", 0)
        if (not mapped or not cutoff or not 0 <= overlap <= counts.get("direct_transfers", 0)
                or counts.get("read_lab_mapped_launches") != batches + overlap
                or not overlap * cutoff * 584 <= hot <= counts["read_selected_bytes"] - counts.get("direct_bytes", 0)
                or bool(hot) != bool(overlap) or hot % 584):
            raise ProbeError("unconfirmed overlap on a mixed C4 tile")
    if (summary.get("row_cache") or {}).get("hybrid"):
        cold = counts.get("direct_bytes", 0)
        transfers = counts.get("direct_transfers", 0)
        if (not mapped or counts.get("read_lab_hybrid_tiles") != batches
                or counts.get("read_direct_fused_h2d_calls", 0)
                or counts.get("read_lab_hybrid_calls", 0) != transfers
                or counts.get("read_direct_h2d_calls", 0) != transfers
                or counts.get("read_lab_hybrid_cold_bytes", 0) != cold
                or counts.get("read_direct_h2d_bytes", 0) != cold):
            raise ProbeError("hybrid H2D must copy only the cold payload once per cold tile")
        return
    if (counts.get("read_direct_h2d_calls", 0) != (0 if mapped else (1 if fused else 2) * batches)
            or counts.get("read_direct_fused_h2d_calls", 0) != (batches if fused else 0)
            or counts.get("read_direct_h2d_bytes", 0) != (0 if mapped else size)):
        raise ProbeError("C4 submit count or payload/descriptor byte mismatch")


_POOL_SPLIT_COUNTERS = ("direct_pool_split_pages", "direct_pool_reused_bindings",
                        "direct_pool_split_transfers", "direct_pool_split_ranges", "direct_pool_plan_ns",
                        "direct_pool_native_plans", "direct_pool_native_plan_ns")


def _check_pool_snapshot(options, stats, prepared, live):
    from hisparse_onload.lab_pool import pool_settings

    try:
        pool_settings(options)
    except (ValueError, PermissionError) as exc:
        raise ProbeError("invalid SHM registration settings") from exc
    count = stats.get("direct_owner_registrations", 0)
    size = stats.get("direct_pool_registered_bytes", 0)
    accounted = stats.get("direct_pool_accounted_bytes", 0)
    hits = stats.get("direct_pool_hits", -1)
    split = options.get("pool_split_bindings", False)
    if (options.get("version") != (4 if split else 3)
            or stats.get("direct_source_copy_bytes") != 0 or stats.get("direct_arena_capacity_bytes") != 0
            or stats.get("direct_prepared_pages") != prepared or stats.get("direct_entries") != live
            or stats.get("direct_owner_lease_used_bytes") != live * _PITCH
            or stats.get("direct_pool_live_bytes") != (size if live else 0)
            or stats.get("direct_pool_register_ns", -1) < 0 or stats.get("direct_pool_import_ns", -1) < 0
            or stats.get("direct_pool_resolve_ns", -1) < 0
            or not 0 < size <= accounted <= options.get("pool_bytes", 0)
            or accounted % mmap.PAGESIZE or accounted - size >= count * mmap.PAGESIZE
            or not 0 < count <= prepared or stats.get("direct_imports") != count
            or hits < 0 or hits + count != prepared):
        raise ProbeError("missing SHM registration, copy, lease or import evidence")
    if not split:
        if any(stats.get(k) for k in _POOL_SPLIT_COUNTERS):
            raise ProbeError("split evidence on a single-region binding")
        return
    if (options["pool_chunk_bytes"] < _PITCH
            or any(type(stats.get(k)) is not int or stats[k] < 0 for k in _POOL_SPLIT_COUNTERS)):
        raise ProbeError("missing split binding evidence or invalid chunk size")
    pages, reused, transfers, ranges, plan_ns, native, native_ns = (stats[k] for k in _POOL_SPLIT_COUNTERS)
    if (pages > prepared or reused > hits or (pages and count < 2)
            or transfers > stats.get("direct_transfers", 0) or (transfers and not pages)
            or (ranges and not transfers) or native > transfers or (native_ns and not native)
            or plan_ns > stats.get("direct_validate_ns", 0)):
        raise ProbeError("inconsistent split binding counters")


def _check_direct_lifetime(summary):
    before = summary.get("direct_initial", {})
    closed = summary.get("direct_after_close", {})
    local = summary.get("direct_options", {}).get("source") == "local-lease"
    if (before.get("direct_entries") != 64 or before.get("direct_prepare_calls") != 1
            or (not local and closed.get("direct_registrations") != 1) or closed.get("direct_entries") != 0
            or closed.get("direct_closed") != 1 or summary.get("sdk_reads")):
        raise ProbeError("incomplete direct preparation, isolation or release evidence")
    keep = summary.get("gpu_directory", {}).get("keep_newest", False)
    if keep and (closed["direct_prepare_calls"] != 1 or summary["direct_final"].get("direct_retire_calls")
                 or closed["direct_prepared_pages"] != 64):
        raise ProbeError("unexpected preparation of write-only tail")
    opts = summary.get("direct_options", {})
    if opts.get("source") != "pool":
        return
    if summary.get("arm") != "urma-read":
        raise ProbeError("SHM pool evidence requires READ")
    updates = summary["samples"] // 4 if not keep and summary["sequence"] == "decode" and summary["tail_mode"] == "commit" else 0
    final = summary["direct_final"]
    _check_pool_snapshot(opts, before, 64, 64)
    _check_pool_snapshot(opts, final, 64 + updates, 64 + int(updates > 0))
    _check_pool_snapshot(opts, closed, 64 + updates, 0)
    counters = ("direct_pool_registered_bytes", "direct_pool_accounted_bytes",
                "direct_pool_hits", "direct_owner_registrations")
    if opts.get("pool_split_bindings"):
        counters += _POOL_SPLIT_COUNTERS
    if (closed["direct_prepare_calls"] != 1 + updates or closed["direct_retire_calls"] != max(0, updates - 1)
            or any(not before[k] <= final[k] == closed[k] for k in counters)):
        raise ProbeError("unexpected SHM pool re-registration or version churn")


def _runtime_profile(torch):
    from threading import get_native_id

    return dict(hoist_shape=os.getenv("HISPARSE_LAB_HOIST_SHAPE", "1") == "1",
                fuse_h2d=os.getenv("HISPARSE_LAB_FUSE_H2D", "0") == "1",
                threads=torch.get_num_threads(), interop_threads=torch.get_num_interop_threads(),
                main_tid=get_native_id(), cpu_count=len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
                flags={name: os.getenv(name) for name in (
                    "OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "HISPARSE_LAB_MULTI_OMP",
                    "HISPARSE_LAB_GC_TRACE", "HISPARSE_LAB_WORKER_SLOTS", "HISPARSE_LAB_FAST_BINDINGS", "HISPARSE_LAB_ROW_GRANULE",
                    "HISPARSE_LAB_HOIST_SHAPE", "HISPARSE_LAB_PLAN", "HISPARSE_LAB_SLOW_SCATTER",
                    "HISPARSE_LAB_REUSE_ATTENTION", "HISPARSE_LAB_FUSE_H2D", "HISPARSE_LAB_FUSED_TILES",
                    "HISPARSE_LAB_LOCAL_BINDINGS", "HISPARSE_LAB_ROW_ENGINE", "HISPARSE_LAB_ROW_FILL",
                    "HISPARSE_LAB_MISS_QUEUE", "HISPARSE_LAB_GRAPH", "HISPARSE_LAB_GRAPH_BURST",
                    "HISPARSE_LAB_QUEUE_NATIVE", "HISPARSE_LAB_QUEUE_EARLY", "HISPARSE_LAB_GC_POLICY",
                    "HISPARSE_LAB_WRITE_BASE_BYTES", "HISPARSE_PRIVATE_DATA_RECEIPT", "HISPARSE_NATIVE_NX_BATCH",
                    "HISPARSE_LAB_QUEUE_MAX_PARK_NS",
                    "HISPARSE_LAB_GPU_HITS", "HISPARSE_LAB_GPU_BYTES", "HISPARSE_LAB_KEEP_NEWEST",
                    "HISPARSE_LAB_JOIN_NEWEST", "HISPARSE_LAB_ROW_FAST", "HISPARSE_LAB_ROW_OVERLAP_MIN",
                    "HISPARSE_LAB_ROW_TEMPLATES", "HISPARSE_LAB_ROW_REUSE", "HISPARSE_LAB_HYBRID")})


def run(a):
    import torch

    if any(os.getenv(key, "0") not in {"0", "1"} for key in (
            "HISPARSE_LAB_FUSE_H2D", "HISPARSE_LAB_FUSED_TILES", "HISPARSE_LAB_SLOW_SCATTER",
            "HISPARSE_LAB_WORKER_SLOTS", "HISPARSE_LAB_FAST_BINDINGS", "HISPARSE_LAB_GC_TRACE",
            "HISPARSE_PRIVATE_DATA_RECEIPT")):
        raise ProbeError("Lab C4 switches require 0 or 1")
    if a.device == "cuda" and not torch.cuda.is_available():
        raise Unsupported("CUDA unavailable")
    trace_gc = os.getenv("HISPARSE_LAB_GC_TRACE") == "1"
    if trace_gc and not a.diagnose:
        raise ProbeError("GC tracing requires --diagnose")
    switches = _options(a)
    with source_tree(a.lab_root, a.vllm_root) as source, settings(switches), torch.inference_mode():
        seq, pairs, pins, layer, fixture, dsv4, decode = source
        if a.attention_lib:
            from v4_sm89 import SM89Decode
            decode = SM89Decode(str(a.attention_lib))
        adapter = Resolver(dsv4(str(a.resolver_lib)) if a.resolver_lib else None, a.export == "packed")
        inputs = {}
        work = seq.Sequence({"probe": {"fixture": fixture}}, (ops, None, None, layer), adapter, decode, a.device, inputs)
        inputs.pop("window_pages")
        if len(work.refs[1]["pairs"]) != 108 or len(work.refs[1]["pages"]) != 28:
            raise ProbeError("unexpected HS-023 trace")
        if a.worker:
            from .lab_worker import bridge
            context = bridge(a, work, layer, adapter)
        else:
            context = nullcontext(None)
        from .lab_gc import CollectionTrace
        with context as worker:
            with CollectionTrace() if trace_gc else nullcontext() as collections:
                result, rows, traces = _arm(a, seq, work, adapter, pairs, pins, worker=worker)
        if collections:
            result["gc_trace"] = collections.join(rows)
        result.update(worker=worker.evidence if worker else None, pipeline=a.pipeline, tile_pages=a.tile_pages,
                      tail_mode=a.tail, seal_every=a.seal_every)
        if a.arm in ("exact", "repeat", "overlap"):
            m = result["totals"]
            if (not m.get("read_sparse_pages") or m.get("read_sparse_fallback_pages")
                    or m.get("read_sparse_planned_bytes", 0) != m.get("read_sparse_raw_cold_bytes", 0)):
                raise ProbeError("missing exact coverage or unexpected full-page fallback")
        if a.arm in _RESIDENT:
            for row in rows:
                _check_direct(a.arm, row["metrics"], a.direct_policy, a.overread_bps)
        result.update(status="VERIFIED", lab=LAB_HEAD, vllm=VLLM_HEAD, device=a.device, inputs=inputs,
                      placement=a.placement if a.arm in _DS else None, arm=a.arm, sequence=a.sequence,
                      acquire=a.acquire, submit=a.submit, ipc_requested=a.ipc,
                      client=("bundled" if a.lab_client else "installed") if a.config else None,
                      timing="fenced" if a.fence else "end_sync", diagnostic=a.diagnose,
                      resolver="lab_cuda" if a.resolver_lib else "reference_plan",
                      export=("queue" if result.get("miss_queue") else "gpu-misses" if "gpu_directory" in result and a.resolver_lib else
                              a.export if a.resolver_lib and a.arm not in ("native", "hbm") else None),
                      attention="lab_sm89" if a.attention_lib else "torch_reference",
                      route="staged" if a.arm in _DS else "memory", env=switches,
                      runtime=_runtime_profile(torch),
                      physical_urma_verified=None, quantile="nearest_rank",
                      warmup=a.warmup if a.sequence == "second" else 0,
                      pack_reuse_bytes=int(os.getenv("HISPARSE_PACK_REUSE_BYTES", 0)),
                      native_libraries={k: sha256(lib.read_bytes()).hexdigest() for k, lib in (
                          ("resolve", a.resolver_lib), ("attention", a.attention_lib)) if lib})
        if a.arm in _RESIDENT:
            _check_direct_lifetime(result)
        _check_gpu_submits(result, rows)
        if worker:
            from .lab_worker import check_worker
            check_worker(result, rows)
        return result, rows, traces


def arguments(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--lab-root", type=Path, required=True)
    p.add_argument("--vllm-root", type=Path, required=True)
    p.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    p.add_argument("--arm", choices=_MEMORY + _DS, required=True)
    p.add_argument("--sequence", choices=("second", "decode"), default="second")
    p.add_argument("--placement", choices=("fixture", "local", "replica", "remote"), default="fixture")
    p.add_argument("--config", type=Path)
    p.add_argument("--worker", action="store_true", help="run the Lab Worker and patched V4 decode method")
    p.add_argument("--pipeline", choices=("sync", "event", "tiled"), default="sync")
    p.add_argument("--tile-pages", type=int, default=8)
    p.add_argument("--tail", choices=("commit", "private"), default="commit")
    p.add_argument("--seal-every", type=int, default=0)
    p.add_argument("--direct-config", type=Path, help="private jetty and owner-service settings")
    p.add_argument("--direct-policy", choices=("exact", "scale-span", "adaptive"), default="exact")
    p.add_argument("--overread-bps", type=int, default=500, help="adaptive scale padding budget in basis points")
    p.add_argument("--verify-reclaim", action="store_true", help="audit all private versions after close")
    p.add_argument("--ipc", choices=("configured", "shared", "exclusive"), default="configured")
    p.add_argument("--lease-reserve-bytes", type=int, default=0)
    p.add_argument("--admission-hits", type=int, choices=(1, 2), default=1)
    p.add_argument("--cache-entries", type=int, default=512)
    p.add_argument("--row-auto", action="store_true", help="adapt only at completed decode boundaries")
    p.add_argument("--row-epoch", type=int, default=16)
    p.add_argument("--row-routes", help="comma-separated approved candidates besides off")
    p.add_argument("--row-cache-bytes", type=int, default=0, help="reserve C4 rows within the registered staging slab")
    p.add_argument("--row-cache-policy", choices=("segmented", "lru"), default="segmented")
    p.add_argument("--row-cache-direct-fill", action="store_true", help="mapped consumer reads directly placed rows")
    p.add_argument("--lab-client", action="store_true", help="historical KVClient with the bundled page adapter")
    p.add_argument("--owner-id")
    p.add_argument("--consumer-id")
    p.add_argument("--resolver-lib", type=Path)
    p.add_argument("--attention-lib", type=Path)
    p.add_argument("--export", choices=("legacy", "packed"), default="packed")
    for key, default in (("steps", 128), ("warmup", 2), ("iterations", 8), ("cache-bytes", 1 << 20),
                         ("acquire", 2), ("submit", 2), ("window-bytes", 4 * _PITCH)):
        p.add_argument("--" + key, type=int, default=default)
    for flag in ("mapped", "standard", "diagnose", "fence"):
        p.add_argument("--" + flag, action="store_true")
    p.add_argument("--out", required=True, type=Path)
    return p.parse_args(argv)


def main(argv=None):
    a = arguments(argv)
    a.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    try:
        result, rows, traces = run(a)
        for name, items in (("steps", rows), ("client", traces)):
            if items:
                with (a.out / (name + ".jsonl")).open("x") as log:
                    for row in items:
                        print(json.dumps(row, allow_nan=False, sort_keys=True), file=log)
        code = 0
        if a.arm == "registered":
            reg = result["registered_cache"]
            if (not reg["registered_fill_bytes"] or reg["cpu_copy_bytes"] or reg["quarantined_bytes"]
                    or reg["slab_registrations"] != 1):
                result.update(status="PARTIAL", reason="missing clean registered fill evidence")
                code = 77
        if (result.get("mapped_confirmed") is False or result.get("trace_dropped", 0)
                or result.get("gc_trace", {}).get("dropped")):
            result.update(status="PARTIAL", reason="mapped fallback or incomplete diagnostic trace")
            code = 77
    except Exception as exc:
        code = 77 if isinstance(exc, Unsupported) else 1
        result = dict(status="BLOCKED" if code == 77 else "FAILED",
                      reason=str(exc) if isinstance(exc, (Unsupported, ProbeError)) else type(exc).__name__)
        import traceback
        traceback.print_exc()
    (a.out / "summary.json").write_text(json.dumps(result, sort_keys=True, allow_nan=False) + "\n")
    print(result["status"], a.arm)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
