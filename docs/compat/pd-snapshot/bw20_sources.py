"""Admission and retirement for a real vLLM SourceLayer. One D process, no laboratory server."""

import json
import os
from collections import Counter
from contextlib import ExitStack, contextmanager
from pathlib import Path
from time import perf_counter_ns as now, process_time_ns, thread_time_ns
from uuid import uuid4

import numpy as np

from hisparse_onload import DrainError, PageTransfer, open_store
from hisparse_onload.ops import _quarantined
from hisparse_onload.resident import ResidentSource

from cold_decode import role


_STAGES = os.environ.get("BW23_SOURCE_STAGES") == "1"
_STAGE_NS = {}
_STAGE_COST = {}


def _stage(name, fn, *args, **kwargs):
    """Diagnostic-only sub-stage timer (BW23_SOURCE_STAGES=1); otherwise a plain call."""
    if not _STAGES:
        return fn(*args, **kwargs)
    thread, process = thread_time_ns(), process_time_ns()
    begin = now()
    try:
        return fn(*args, **kwargs)
    finally:
        elapsed = now() - begin
        _STAGE_NS[name] = _STAGE_NS.get(name, 0) + elapsed
        row = _STAGE_COST.setdefault(name, Counter())
        row.update(calls=1, wall_ns=elapsed, thread_ns=thread_time_ns() - thread, process_ns=process_time_ns() - process)


def _take_stages(prefix, info, phase):
    if not _STAGES:
        return None
    out = {prefix + "_" + k: v for k, v in _STAGE_NS.items()}
    total = info.setdefault("source_cost", {}).setdefault(phase, {})
    for name, cost in _STAGE_COST.items():
        total.setdefault(name, Counter()).update(cost)
    _STAGE_NS.clear()
    _STAGE_COST.clear()
    return out


def index_stats(layer):
    row_index = getattr(layer, "_row_index", None)
    table = getattr(getattr(row_index, "sdk", None), "_table", None)
    stats = getattr(table, "storage_stats", None)
    return dict(stats()) if callable(stats) else {}


def _install(primary, first, pages, transfer, binding, page_type):
    if getattr(primary._row_index, "batch_history", False):
        primary.install_history([
            (i, page_type(ref, transfer, primary.full_mask, binding=binding, users=1))
            for i, ref in enumerate(pages, first)
        ])
    else:
        for i, ref in enumerate(pages, first):
            primary.install_page(i, page_type(ref, transfer, primary.full_mask, binding=binding, users=1))


def extent_history(owner, rank, context, width, pattern):
    refs = []
    cap = getattr(getattr(owner, "store", None), "extent_batch", 0)
    if cap:
        cap = min(cap, min(owner.store.window_bytes, 64 << 20) // (4096 * width))
    pending = []
    for pos in range(0, context, 4096):
        block = _stage("generate_history", pattern, rank, pos, 4096, width).reshape(64, -1)
        if cap:
            pending.append((role(pos // 64), memoryview(block).cast("B").toreadonly()))
            if len(pending) == cap or pos + 4096 >= context:
                refs.extend(_stage("put_extents", owner.put_extents, pending, 64 * width))
                pending.clear()
        else:
            refs.extend(_stage("put_extent", owner.put_extent, role(pos // 64), block))
    return refs


def _lifecycle(stores):
    return {role: {k: v for k, v in store.profile_snapshot().items()
                   if k.startswith(("pd_", "write_", "extent")) and type(v) is int}
            for role, store in stores.items() if store}


def remote_claim(p, d, rank, context, width, pattern, journal, *, first_remote):
    ticket = uuid4().hex
    journal("ticket", ticket)
    owner = _stage("private_request", p.private_request)
    journal("private", owner.secret)
    refs = _stage("history_put_extent", extent_history, owner, rank, context, width, pattern)
    metadata = {"layout": "linear/64", "rank": rank, "pages": len(refs), "page_bytes": width * 64}
    roles = _stage("make_roles", lambda: {role(i): (owner.store, ref) for i, ref in enumerate(refs)})
    _stage("publish_request", p.publish_request, ticket, roles, metadata)
    del roles
    _stage("owner_close", owner.close, batch_size=128)
    claim = _stage("claim_request", d.claim_request, ticket, uuid4().hex, expected_metadata=metadata)
    reader = _stage("claim_adopt", claim.adopt)
    pages = _stage("expand_pages", lambda: [claim.shards[role(i)] for i in range(len(refs))])
    if first_remote and d.native_read_mode == "client":
        journal("recovery_hex", d.native_read_recovery_ticket(pages[0]).hex())
    if _stage("prepare_native_reads", reader.prepare_native_reads) != context // 4096:
        raise RuntimeError("incomplete READ grant")
    _stage("claim_ack", claim.ack)
    _stage("finish_request", p.finish_request, ticket)
    return reader, pages, ticket


def fill_cache(source, binding, refs, first, offset, count):
    if not count:
        return offset
    limit = max(1, min(64, source.public.store.window_bytes // refs[0].size))
    start = offset
    for i in range(0, count, limit):
        batch = binding.acquire_reads(refs[i : min(count, i + limit)])
        try:
            for lease in batch:
                end = offset + len(lease.view)
                source.cache.numpy()[offset:end] = np.frombuffer(lease.view, dtype=np.uint8)
                offset = end
        finally:
            for lease in batch:
                lease.release()
    source.bind_cache(first, start, count)
    return offset


class History:
    def __init__(self, count):
        self.count = count

    def drop(self):
        self.count -= 1
        if self.count < 0:
            raise RuntimeError("double release of attached history")


def placement(batch, fraction, seed):
    count, rem = divmod(batch * fraction, 100)
    if rem or not 0 <= fraction <= 100:
        raise ValueError("need a whole number of equal-sized requests")
    # Nested selections let an increase in local share only migrate requests toward A.
    return set(np.random.default_rng(seed).permutation(batch)[:count].tolist())


@contextmanager
def source_layer(case, config, path, device, pattern, info):
    if case.mode in ("hbm", "pinned"):
        yield None
        return
    import torch
    from hisparse_onload.mapped_history import MappedHistoryPool
    from vllm.v1.hisparse.external_source import Page, SourceLayer, TransferGuard
    from vllm.v1.hisparse.plan_export import HostPlanExporter

    _STAGE_NS.clear()
    _STAGE_COST.clear()
    cfg = json.loads(Path(config).read_text())
    if (
        cfg.get("durable")
        or cfg.get("integrity_mode") != "standard"
        or cfg["owner"] == cfg["local"]
        or cfg.get("native_read_trusted")
        or cfg.get("backend", "datasystem") != "datasystem"
    ):
        raise ValueError("use the untrusted B089 BW18 base config, standard integrity, two workers")
    width = case.row_bytes
    stride = (case.context + case.steps + 63) // 64
    count = case.batch * stride + 1
    local = placement(case.batch, case.local_pct, case.seed)
    remotes = case.batch - len(local)
    history_bytes = case.context * width
    if remotes and (
        os.getenv("BW5_TRUSTED") != "1"
        or remotes * (case.context // 4096 + (case.steps + 63) // 64)
        > int(os.getenv("DS_NATIVE_READ_WINDOW_KEYS", "32768"))
    ):
        raise ValueError("direct READ requires explicit trust and enough grant capacity")
    cfg.update(
        namespace="runtime-" + uuid4().hex,
        extent_pages=64,
        request_index_format="compact",
        native_read_mode="client",
        native_read_trusted=True,
        native_read_prebind="all",
        native_read_prebind_bytes=0,
        native_commit_bind=case.commit_bind,
        profile=True,
    )
    if cfg["window_bytes"] < 4096 * width:
        raise ValueError("DS window cannot hold a full extent")
    journal_path = path.with_suffix(".private")
    cleanup = ExitStack()
    with os.fdopen(os.open(journal_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as handle:

        def journal(kind, value):
            handle.write(json.dumps([kind, value]) + "\n")
            handle.flush()
            _stage("journal_sync", os.fsync, handle.fileno())

        journal("namespace", cfg["namespace"])
        guard = TransferGuard(HostPlanExporter(mode=case.export))
        guard.exporter.counters = Counter()
        start = now()
        selected = np.zeros(count, bool)
        for r in local:
            selected[1 + r * stride : 1 + (r + 1) * stride] = True
        here = far = pool = cache = p = None
        history = []
        claims = []
        if local:
            options = dict(
                cfg,
                owner=cfg["local"],
                namespace=cfg["namespace"] + "-local",
                native_read_mode="off",
                native_read_trusted=False,
                native_read_prebind="lazy",
                native_commit_bind=False,
                window_bytes=cfg["window_bytes"] + history_bytes * len(local),
            )
            options.pop("expected_owner_id", None)
            here = open_store(options)
            pool = MappedHistoryPool(device=device, budget_bytes=case.local_mib << 20)
        if remotes:
            p = open_store(dict(cfg, native_read_prebind="lazy", native_commit_bind=False))
            far = open_store(cfg)

        def layer(store):
            return SourceLayer(PageTransfer(store, profile=True), 64, width, count, guard)

        local_layer = layer(here) if here else None
        if local_layer:
            # Mutable DS tails use ordinary gather to avoid a second registration of overlapping SHM.
            local_layer.public.ds_map_bytes = 0
            local_layer.public.ds_map_required = False
        primary = layer(far) if far else local_layer
        if far and (primary._row_index is None or not primary.native_rows_min):
            raise RuntimeError("real native indexed SourceLayer required")
        if case.cache_pages:
            cache = torch.empty(remotes * case.cache_pages * 64 * width, dtype=torch.uint8, pin_memory=True)
        src = (
            ResidentSource(primary, local_layer, local_blocks=selected, cache=cache, overlap=case.overlap)
            if here or cache is not None
            else primary
        )
        info["open_ns"] = now() - start
        if _STAGES:
            _take_stages("open", info, "open")
        offset = 0
        for rank in range(case.batch):
            start = now()
            first = 1 + rank * stride
            if rank in local:
                owner = _stage("private_request", here.private_request)
                journal("local", owner.secret)
                cleanup.callback(_stage, "local_owner_close", owner.close, batch_size=128)
                pages = _stage("history_put_extent", extent_history, owner, rank, case.context, width, pattern)
                parents = list(dict.fromkeys(r.parent for r in pages))
                binding = _stage("bind_addresses", pool.bind_addresses, owner.store, parents)
                cleanup.callback(_stage, "local_binding_close", binding.close)
                _stage("bind_table", src.bind, first, pages, binding)
                if _STAGES:
                    stages = info.setdefault("local_admit_stages", {})
                    for k, v in _take_stages("admit", info, "local").items():
                        stages[k] = stages.get(k, 0) + v
                info["local_admit_ns"] = info.get("local_admit_ns", 0) + now() - start
            else:
                reader, pages, ticket = remote_claim(
                    p, far, rank, case.context, width, pattern, journal, first_remote=not claims
                )
                claims.append((reader, ticket))
                transfer = primary.public.for_store(reader)
                binding = History(len(pages))
                history.append(binding)
                _stage("install_pages", _install, primary, first, pages, transfer, binding, Page)
                if primary._row_index is not None and (_STAGES or getattr(primary._row_index, "batch_history", False)):
                    stats = info.setdefault("remote_admit_counts", {})
                    stats["history_batches"] = getattr(primary._row_index.sdk, "history_batches", 0)
                if primary._row_index is None:
                    raise RuntimeError("lost physical row index at admission")
                info["remote_admit_ns"] = info.get("remote_admit_ns", 0) + now() - start
                stages = _take_stages("admit", info, "remote")
                if stages:
                    merged = info.setdefault("remote_admit_stages", {})
                    for k, v in stages.items():
                        merged[k] = merged.get(k, 0) + v
                if case.cache_pages:
                    begin = now()
                    offset = _stage("fill_cache", fill_cache, src, reader, pages, first, offset, case.cache_pages)
                    if _STAGES:
                        _take_stages("fill", info, "cache")
                    info["cache_fill_ns"] = info.get("cache_fill_ns", 0) + now() - begin
        info.update(local_requests=len(local), remote_requests=remotes, cached_bytes=offset)
        if pool:
            info["local_map"] = pool.stats()
            if pool.cuda and pool.stats()["mapped_history_shm_leases"] != len(local) * case.context // 4096:
                raise RuntimeError("unproven local SHM")
        if here:
            here_before = here.profile_snapshot()
        if far:
            info["index_before"] = index_stats(primary)
            before = far.native_read_stats()
            if before.get("held_keys") != remotes * case.context // 4096:
                raise RuntimeError("incomplete physical prebind")
            counters = far.profile_snapshot()
        if _STAGES:
            stores = dict(producer=p, consumer=far, local=here)
            info["admission_sdk"] = _lifecycle(stores)
            info["extent_width"] = {
                key: min(store._pd_extents, min(store.window_bytes, 64 << 20) // (4096 * width))
                for key, store in stores.items() if store and key != "consumer" and hasattr(store, "_pd_extents")
            }
        try:
            yield src
        finally:
            if guard.error is not None:
                _quarantined.append((src, pool, history, claims, cleanup))
                raise DrainError("source still in use, keep its private journal")
            if _STAGES:
                end_decode = _lifecycle(stores)
            start = now()
            info["plan"] = dict(guard.exporter.counters)
            if src is not primary:
                info["routes"] = dict(src.counters)
                _stage("src_close", src.close)
            if far:
                info["index_after"] = index_stats(primary)
                info["native"] = difference(before, far.native_read_stats())
                info["sdk"] = difference(counters, far.profile_snapshot())
                info["remote_tx"] = primary.public.stats()
                _stage("primary_close", primary.close)
                if any(b.count for b in history):
                    raise RuntimeError("unreleased snapshot block")
                for reader, _ in claims:
                    _stage("reader_close", reader.close)
                _stage("far_release_native_reads", far.release_native_reads)
                final = far.native_read_stats()
                if far.window_used or any(
                    final.get(k)
                    for k in ("resident_keys", "pending_drops", "held_keys", "inflight", "grant_sets")
                ):
                    raise RuntimeError("leaked READ grants")
                purge_start = p.profile_snapshot()
                _stage("purge_requests_offline", p.purge_requests_offline, [ticket for _, ticket in claims])
                info["purge"] = difference(purge_start, p.profile_snapshot())
                _stage("p_release_native_reads", p.release_native_reads)
            if here:
                info["local_tx"] = local_layer.public.stats()
                info["local_sdk"] = difference(here_before, here.profile_snapshot())
                _stage("local_layer_close", local_layer.close)
                _stage("cleanup_close", cleanup.close)
                _stage("here_release_native_reads", here.release_native_reads)
                if (
                    here.window_used
                    or pool.stats()["mapped_history_leases"]
                    or pool.stats()["mapped_history_registered_bytes"]
                ):
                    raise RuntimeError("leaked SHM binding")
            info["retire_ns"] = now() - start
            if _STAGES:
                info["retirement_sdk"] = {k: difference(end_decode[k], v) for k, v in _lifecycle(stores).items()}
                info["pd_profile"] = {
                    role: {k: v for k, v in store.profile_snapshot().items() if k.startswith("pd_")}
                    for role, store in (("producer", p), ("consumer", far), ("local", here)) if store
                }
            stages = _take_stages("retire", info, "retire")
            if stages:
                info["retire_stages"] = stages
    journal_path.unlink()


def difference(before, after):
    return {k: v - before.get(k, 0) for k, v in after.items() if type(v) is int and v != before.get(k, 0)}
