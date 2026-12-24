"""Run one isolated, byte-checked HiSparse admission and multi-step sparse onload trace."""

import argparse
from contextlib import ExitStack
from dataclasses import asdict
from hashlib import sha256
from importlib import import_module
import json
from pathlib import Path
import sys
from time import perf_counter_ns, thread_time_ns
from uuid import uuid4

import numpy as np

from hisparse_onload import MissingRows, PageSchema, PageTransfer, RowLayout, ShardLayout, admit_prefix, negotiate, open_store
from .residency_counters import STAGED_GAUGES, owner_all_hot, staged_all_hot


_quarantine = []
_BAR1_GAUGES = {"pull_bar1_windows", "pull_bar1_registered_bytes"}
_ROW_GAUGES = {"row_capacity_bytes", "row_used_bytes", "row_peak_bytes", "row_entries", "row_pending_bytes",
               "row_slots", "row_live_slots", "row_history_entries", "row_resident_pages", "row_resident",
               "row_protected", "row_slot_bytes", "row_slab_bytes", "row_scratch_slots", "row_inflight", "row_resident_slot_bytes"}
_GAUGES = _BAR1_GAUGES | _ROW_GAUGES | set(STAGED_GAUGES)


def _stats(values):
    median, p95, p99 = np.percentile(values, [50, 95, 99])
    return dict(n=len(values), p50=float(median), p95=float(p95), p99=float(p99), max=max(values))


def _counters(tx):
    rails = tx.store.device_read_stats()
    return dict(sdk=tx.store.profile_snapshot(), transfer=tx.stats(),
                rails={f"rail_{i}": counters for i, counters in enumerate(rails.values())},
                host={} if tx.host_cache is None else tx.host_cache.stats())


def _delta(after, before):
    changes = {}
    for key, value in after.items():
        if isinstance(value, dict):
            changes[key] = _delta(value, before.get(key, {}))
        elif type(value) is int:
            changes[key] = value if key in _GAUGES else value - before.get(key, 0)
    return changes


def _settings(config, other, mode, device, hybrid=False):
    if mode not in ("staged", "required") or device not in ("cpu", "cuda"):
        raise ValueError("select staged or required and cpu or cuda")
    rows = config.get("row_cache")
    pages = config.get("host_cache")
    if rows is not None and (not isinstance(rows, dict) or pages is not None):
        raise ValueError("select one host cache")
    if hybrid and (mode != "required" or not (pages or rows or {}).get("background_read")):
        raise ValueError("hybrid replay requires explicit background READ")
    if mode == "required" and (device != "cuda" or ((pages is not None or rows is not None) and not hybrid)):
        raise ValueError("strict required needs a CUDA destination without host caching")
    if config.get("rh2d_mode", mode) != mode:
        raise ValueError("configured route differs from requested route")
    if other is not None:
        for key, default in (("namespace", None), ("backend", "datasystem"), ("durable", False)):
            if config.get(key, default) != other.get(key, default):
                raise ValueError("writer and reader must share backend, namespace and durability")
        if config.get("backend") == "mooncake":
            for key in ("master_server_addr", "tenant_id"):
                if config["mooncake"].get(key) != other["mooncake"].get(key):
                    raise ValueError("writer and reader must share Mooncake master and tenant")


def _destination(device, size, *, factory=None, lease=None):
    if factory is not None and device != "cuda":
        raise ValueError("holder targets require CUDA")
    if device == "cpu":
        dst = np.empty(size, np.uint8)
        return dst, lambda: dst.fill(255), lambda: None, lambda: dst
    import torch
    if not torch.cuda.is_available():
        raise RuntimeError("CUDA unavailable")
    if factory is None:
        dst = torch.empty(size, device="cuda", dtype=torch.uint8)
    else:
        module, _, name = factory.partition(":")
        if not name.isidentifier() or not all(x.isidentifier() for x in module.split(".")):
            raise ValueError("expected module:callable for the GPU target")
        loan = getattr(import_module(module), name)(nbytes=size)
        dst = lease.enter_context(loan)
        if (not isinstance(dst, torch.Tensor) or not dst.is_cuda or dst.device.index != torch.cuda.current_device()
                or dst.dtype != torch.uint8 or tuple(dst.shape) != (size,) or not dst.is_contiguous()
                or dst.layout != torch.strided or dst.is_neg()):
            raise ValueError("expected a contiguous uint8 view on the current GPU")
    return dst, lambda: dst.fill_(255), torch.cuda.current_stream().synchronize, lambda: dst.cpu().numpy()


def aligned_gpu_storage(nbytes, *, alignment=2 << 20):
    """Return a whole, owned BAR1 window. Only the requested prefix is a logical target."""
    import torch
    size = ((nbytes + alignment - 1) // alignment) * alignment
    storage = torch.empty(size + alignment - 1, device="cuda", dtype=torch.uint8)
    return storage.narrow(0, -storage.data_ptr() % alignment, size)


def _payload(seed, page, rows, width):
    return np.random.default_rng([seed, page]).integers(0, 255, (rows, width), dtype=np.uint8)


def _c4_bytes(data, poison):
    pages = (len(data) + 63) // 64
    result = np.full((pages, 37440), poison, dtype=np.uint8)
    for page in range(pages):
        rows = data[64*page:64*page+64]
        result[page, :576*len(rows)] = rows[:, :576].ravel()
        result[page, 36864:36864+8*len(rows)] = rows[:, 576:].ravel()
    return result.ravel()


def _plan(step, seed, objects, ranges, pattern, rows, width, cold_groups, fanout=1):
    sticky = pattern == "sticky"
    tail = pattern in ("burst", "spread", "phase", "onehot")
    hot = pattern == "hot" or (pattern == "mixed" and step % 2 == 0)
    position = 0 if hot else step if pattern == "cold" else step // 2
    group = 0 if hot or sticky or tail else int(pattern == "mixed") + position % cold_groups
    expected = np.full((objects * fanout * ranges * 2 + 1, width), 255, np.uint8)
    misses = []
    fixed = max(1, ranges // 2)
    for obj in range(objects):
        page = group * objects + obj
        payload = _payload(seed, page, rows, width)
        if sticky:
            rng = np.random.default_rng([seed, page, abs(step), int(step < 0)])
            slide = int(rng.integers(rows - fixed))
        for replica in range(fanout):
            i = obj * fanout + replica
            pairs = []
            for j in range(ranges):
                if pattern == "onehot":
                    offset = 0 if obj == j == 0 else 1 + (4 * step + j) % (rows - 1)
                elif pattern == "phase":
                    t = max(0, step) % 64
                    if t < 16:
                        offset = j
                    elif t < 32:
                        offset = 4 * (t - 15) + j
                    elif t < 48 or j < 2:
                        offset = 32 + j
                    else:
                        offset = 4 * (t - 48) + j
                elif tail:
                    k = obj * ranges + j
                    phase = step % 20 if step >= 0 else -1
                    cold = phase == 19 if pattern == "burst" else phase*32//20 <= k < (phase+1)*32//20
                    offset = j + (4 * (1 + (step // 20) % 15) if cold else 0)
                elif sticky:
                    offset = j if j < fixed else fixed + (slide + j - fixed + replica) % (rows - fixed)
                else:
                    offset = position + 2 * (j + replica)
                row = (seed + page + offset) % rows
                slot = 1 + 2 * ((i * ranges + j + step) % 32 if tail else i * ranges + j)
                pairs.append((row, slot))
                expected[slot] = payload[row]
            misses.append(MissingRows(page * fanout + replica, "kv", pairs))
    return pattern if tail or sticky else "hot" if hot else "cold", misses, expected.ravel()


def row_accounting(route, selected, unique, width, pages, steps):
    def count(key):
        value = route.get(key, 0)
        if type(value) is not int or value < 0:
            raise ValueError(f"invalid row cache counter {key}")
        return value

    requests, hits = count("row_requests"), count("row_hits")
    distinct, shared_hits = count("row_unique"), count("row_unique_hits")
    batches, full = count("row_batches"), count("row_full_hit_batches")
    page_hits = count("read_host_cache_pages")
    if (not 0 < distinct <= requests or not 0 <= shared_hits <= min(distinct, hits)
            or requests - hits < distinct - shared_hits or not 0 <= full <= batches == steps
            or requests * width != selected or distinct * width != unique
            or count("row_selected_bytes") != selected or count("row_unique_bytes") != unique
            or count("row_hit_bytes") != hits * width or count("row_unique_hit_bytes") != shared_hits * width
            or count("read_host_cache_selected_bytes") != hits * width
            or not full * (pages // steps) <= page_hits <= pages - (steps - full)
            or not page_hits * (requests // pages) <= hits <= requests - (pages - page_hits)
            or (hits == requests) != (shared_hits == distinct)):
        raise ValueError("inconsistent per-row hit evidence")
    policy = {}
    decisions = {name: count("row_policy_" + name) for name in ("hot", "serial", "parallel", "stream", "bypass")}
    if sum(decisions.values()):
        reread = count("row_reread_bytes")
        duplicate = count("row_reread_unique_bytes")
        if (sum(decisions.values()) != batches or decisions["hot"] != full
                or not 0 <= duplicate <= min(reread, unique - shared_hits * width)
                or reread > selected - hits * width or bool(decisions["bypass"]) != bool(duplicate)
                or not count("row_overlap_batches") <= count("row_parallel_candidates") <= decisions["parallel"] + decisions["stream"]):
            raise ValueError("inconsistent row scheduling evidence")
        policy = dict(decisions=decisions, parallel_candidates=count("row_parallel_candidates"),
                      overlapped=count("row_overlap_batches"), reread_bytes=reread,
                      reread_unique_bytes=duplicate, skipped_admissions=count("row_admission_skipped"))
    return dict(**policy, consumer_hit_ratio=hits / requests, unique_hit_ratio=shared_hits / distinct,
                full_batch_hit_ratio=full / batches, full_page_item_hit_ratio=page_hits / pages,
                cold_selected_bytes=selected - hits * width, cold_unique_bytes=unique - shared_hits * width,
                fill_bytes=count("row_fill_bytes"), evictions=count("row_evictions"))


def run(config, *, writer_config=None, mode, device="cpu", steps=100, warmup=10, seed=1, objects=4,
        ranges=2, row_bytes=576, page_rows=64, pattern="mixed", cold_groups=4, announce=None,
        group_refs=True, warm_ranges=False, fanout=1, step_records=None, hybrid=False, layout="linear",
        gpu_target_factory=None, prepare_bar1=False):
    _settings(config, writer_config, mode, device, hybrid)
    if (any(type(n) is not int or n < 1 for n in (objects, ranges, row_bytes, page_rows, steps, cold_groups, fanout))
            or type(seed) is not int or seed < 0 or type(warmup) is not int or warmup < 0
            or fanout > 64 or ranges > max(1, page_rows // 2) or pattern not in ("hot", "cold", "mixed", "sticky", "burst", "spread", "phase", "onehot")
            or (pattern == "sticky" and ranges < 2)):
        raise ValueError("invalid trace dimensions or seed")
    if layout not in ("linear", "c4") or (layout == "c4" and (page_rows, row_bytes) != (64, 584)):
        raise ValueError("use 64 x 584 for C4")
    if pattern in ("burst", "spread", "phase", "onehot") and (objects, ranges, fanout, page_rows) != (8, 4, 1, 64):
        raise ValueError("tail comparison requires 8 objects, 4 ranges, fanout 1, 64 rows")
    count = objects * (1 if pattern in ("hot", "sticky", "burst", "spread", "phase", "onehot") else cold_groups + int(pattern == "mixed"))
    if layout == "c4":
        from hisparse_onload.layout import Segment
        physical = RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8)))
    else:
        physical = RowLayout.linear(page_rows, row_bytes)
    page = physical.page_bytes
    if any(cfg["window_bytes"] < page for cfg in (config, writer_config or config)):
        raise ValueError("each SDK window must fit one object")
    namespace = "portable-" + uuid4().hex
    if announce:
        announce(namespace, count)
    reader_config = dict(config, namespace=namespace, profile=True, rh2d_mode=mode)
    slots = 2 * ranges * objects * fanout + 1
    destination_bytes = ((slots + 63) // 64) * page if layout == "c4" else slots * row_bytes
    if prepare_bar1 and (mode != "required" or device != "cuda"):
        raise ValueError("BAR1 pre-registration requires GPU READ")
    schema = PageSchema(sha256(b"portable-onload-v1").hexdigest(), 0, 1, 0, 1,
                        (ShardLayout("kv", "u8", (row_bytes,), physical),))
    context = ExitStack()
    inventory, refs = [], []
    target_lease = ExitStack()
    retained = [context, target_lease]
    try:
        start = perf_counter_ns()
        options = dict(factory=gpu_target_factory, lease=target_lease) if gpu_target_factory is not None else {}
        client_read = config.get("read_transport", {}).get("provider") == "datasystem"
        if client_read and prepare_bar1 and gpu_target_factory is None:
            import torch
            window = aligned_gpu_storage(destination_bytes)
            dst = window[:destination_bytes]
            reset, fence, visible = lambda: dst.fill_(255), torch.cuda.current_stream().synchronize, lambda: dst.cpu().numpy()
        else:
            dst, reset, fence, visible = _destination(device, destination_bytes, **options)
            window = dst
        retained.append(window)
        target_ns = perf_counter_ns() - start
        if writer_config is not None:
            writer = open_store(dict(writer_config, namespace=namespace, profile=True), host_only=True)
            retained.append(writer)
        reader = open_store(reader_config)
        retained.append(reader)
        if writer_config is None:
            writer = reader
        tx = PageTransfer(reader, profile=True)
        retained.append(tx)
        caps = negotiate(tx, device, require_direct=mode == "required" and not hybrid, require_client_read=client_read)
        expected = config.get("backend", "datasystem")
        if caps.route != mode or (expected != "plugin" and caps.backend != expected):
            raise RuntimeError("backend or route mismatch")
        prefixes = [f"prefix-{i}" for i in range(count)]
        start = perf_counter_ns()
        for i, prefix in enumerate(prefixes):
            op, pub = f"data-{i}", f"pub-{i}"
            inventory.extend((op, pub))
            payload = _payload(seed, i, page_rows, row_bytes)
            ref = writer.put(op, (_c4_bytes(payload, 254) if layout == "c4" else payload).tobytes())
            writer.publish_manifest(schema.page_key(prefix), {"kv": ref}, op_id=pub, required_roles={"kv"})
            refs.append(ref)
        publication = perf_counter_ns() - start
        writes = {k: v for k, v in writer.profile_snapshot().items() if k.startswith("write_")}
        handles = [prefix for prefix in prefixes for _ in range(fanout)]
        before = _counters(tx)
        start = perf_counter_ns()
        admission = context.enter_context(admit_prefix(tx, schema, schema, handles, device=device,
                                                      group_refs=group_refs, warm_ranges=warm_ranges,
                                                      require_direct=mode == "required" and not hybrid))
        prepare_ns = 0
        if prepare_bar1:
            if not tx.pull_foreground:
                raise ValueError("pre-registration requires the A-initiated GPU READ route")
            import torch
            begin = perf_counter_ns()
            tx.pull.bind.prepare_gpu(window, stream=torch.cuda.current_stream(dst.device))
            prepare_ns = perf_counter_ns() - begin
        admit_ns = perf_counter_ns() - start
        admission_delta = _delta(_counters(tx), before)
        if len(admission) != len(handles) or any(admission.reference(i, "kv") != refs[i // fanout]
                                                 for i in range(len(handles))):
            raise RuntimeError("incomplete or mismatched admission")
        row_cache = getattr(tx, "row_cache", None)
        if ((row_cache is not None) != (config.get("row_cache") is not None)
                or (caps.host_fill == "rows") != (row_cache is not None)):
            raise RuntimeError("configured row cache does not match negotiated route")
        cache = row_cache if row_cache is not None else tx.host_cache
        samples, digest, unique = [], sha256(), 0
        for step in range(-warmup, steps):
            if step == 0:
                if cache is not None:
                    cache.wait_prefetch()
                before = _counters(tx)
                last = before
            label, misses, expected = _plan(step, seed, objects, ranges, pattern, page_rows, row_bytes, cold_groups, fanout)
            if layout == "c4":
                expected = _c4_bytes(expected.reshape(-1, row_bytes), 255)
            prior = tx.stats()
            reset()
            fence()
            started = perf_counter_ns()
            cpu = thread_time_ns()
            admission.gather(misses, {"kv": dst}, request_id=namespace)
            cpu = thread_time_ns() - cpu
            returned = perf_counter_ns()
            fence()
            wall = perf_counter_ns() - started
            actual = visible()
            if not np.array_equal(actual, expected):
                raise AssertionError(f"payload or guard mismatch at step {step}")
            if step >= 0:
                digest.update(actual)
                unique += row_bytes * len({(m.page // fanout, src) for m in misses for src, _ in m.pairs})
                if step_records is not None:
                    now = _counters(tx)
                    step_records.append(dict(step=step, group=label, wall_ns=wall, call_ns=returned - started,
                                             thread_cpu_ns=cpu, evidence=_delta(now, last)))
                    last = now
                stats = _delta(tx.stats(), prior)
                submit = stats.get("gather_submit_ns", 0) + stats.get("host_cache_submit_ns", 0)
                samples.append((label, returned - started, cpu, wall, None if stats.get("read_owner_batches") else submit))
        drain_ns = 0
        if cache is not None:
            start = perf_counter_ns()
            cache.wait_prefetch()
            drain_ns = perf_counter_ns() - start
        end = _counters(tx)
        evidence = _delta(end, before)
        route = evidence["transfer"]
        if prepare_bar1 and (not admission_delta["transfer"].get("pull_bar1_registrations")
                             or route.get("pull_bar1_registrations")):
            raise RuntimeError("BAR1 registration outside admission")
        read_pages = steps * objects * fanout
        selected = read_pages * ranges * row_bytes
        caching = hybrid or row_cache is not None
        local_hits = route.get("read_host_cache_pages", 0) if caching else 0
        if (route.get("read_pages") != read_pages or route.get("read_selected_bytes") != selected
                or route.get("read_rh2d_fallback_pages") or route.get("read_rh2d_pages", 0) !=
                (read_pages - local_hits if mode == "required" else 0)):
            raise RuntimeError("incomplete transfer accounting or route fallback")
        row_metrics = None
        if row_cache is not None:
            row_metrics = row_accounting(route, selected, unique, row_bytes, read_pages, steps)
        if tx.pull_foreground:
            lane = "pull_staged" if mode == "staged" else "pull_gpu"
            raw = planned = route.get("pull_unique_bytes", 0)
            materialized = None  # Admission pinning and B SDK counters belong to the owner.
            target = selected - (route.get("read_host_cache_selected_bytes", 0) if caching else 0)
            if (route.get("pull_selected_bytes", 0) != target or (not caching and raw != unique)
                    or (row_metrics is not None and raw != row_metrics["cold_unique_bytes"])
                    or route.get(lane + "_bytes", 0) != (target if mode == "required" else raw)
                    or route.get(lane + "_completions", 0) != route.get(lane + "_wrs", 0)
                    or route.get("pull_prepare_calls") or route.get("pull_demand_prepare_calls")
                    or route.get("pull_ds_prepare_calls") or route.get("pull_ds_release_calls")
                    or evidence["sdk"].get("read_native_calls") or evidence["sdk"].get("resolve_calls")):
                raise RuntimeError("unexpected pull control work or incomplete READ evidence")
        elif mode == "staged":
            materialized = evidence["sdk"].get("materialized_bytes", 0)
            raw = route.get("read_sparse_raw_cold_bytes")
            planned = route.get("read_sparse_planned_bytes")
        elif route.get("read_owner_batches"):
            def owner_count(key):
                values = [r[key] for r in evidence["rails"].values() if key in r]
                return sum(values) if values else None
            materialized = owner_count("owner_materialized_bytes")
            raw = owner_count("owner_raw_cold_bytes")
            planned = owner_count("owner_planned_bytes")
        else:
            raw = planned = materialized = None
        all_hot = (staged_all_hot(route, read_pages) if mode == "staged"
                   else local_hits == read_pages or owner_all_hot(route, evidence["rails"], read_pages - local_hits))
        if caching and local_hits == read_pages and not tx.pull_foreground:
            if raw or planned or materialized or route.get("read_owner_batches") or evidence["sdk"].get("read_native_calls"):
                raise RuntimeError("local-only trace issued cold reads")
            raw = planned = materialized = 0
            all_hot = True
        if tx.pull_foreground:
            all_hot = local_hits == read_pages
        elif tx.read_policy.mode == "exact" and getattr(reader, "integrity_mode", None) == "standard":
            if all_hot:
                raw = planned = 0
            if (not raw and not all_hot) or planned != raw or materialized is None or materialized > planned:
                raise RuntimeError("missing or inconsistent exact source accounting")
        if row_metrics is not None and mode == "staged" and raw != row_metrics["cold_unique_bytes"]:
            raise RuntimeError("row cache did not read exactly the cold source rows")
        unchanged = tx.stats()
        admission.gather([], {"kv": dst})
        fence()
        if not np.array_equal(visible(), expected) or unchanged != tx.stats():
            raise AssertionError("all-hit step submitted a transfer or changed a slot")
        timing = {}
        for group in ("all", "hot", "cold", "sticky", "burst", "spread", "phase", "onehot"):
            rows = [s for s in samples if group == "all" or s[0] == group]
            if rows:
                metrics = ("call_ns", "thread_cpu_ns", "wall_ns", "submit_accounted_ns")
                timing[group] = {name: _stats([s[i] for s in rows]) for i, name in enumerate(metrics, 1)
                                 if all(s[i] is not None for s in rows)}
        if steps > 1:
            timing["after_first"] = {metric: _stats([r[i] for r in samples[1:]])
                                     for i, metric in enumerate(("call_ns", "thread_cpu_ns", "wall_ns"), 1)}
        timing["first"] = dict(call_ns=samples[0][1], thread_cpu_ns=samples[0][2], wall_ns=samples[0][3])
        start = perf_counter_ns()
        tx.clear_staged_cache()
        context.close()
        release_ns = perf_counter_ns() - start
        start = perf_counter_ns()
        tx.close_reads()
        teardown_ns = perf_counter_ns() - start
        if client_read:
            from .read_replay import validate_client_stats

            closed = tx.stats()
            validate_client_stats(closed, True)
            evidence["client_after_close"] = {k: v for k, v in closed.items() if k.startswith("pull_ds_")}
        if _BAR1_GAUGES.intersection(route):
            closed = tx.stats()
            evidence["bar1_after_close"] = {k: closed.get(k) for k in _BAR1_GAUGES}
            if any(value != 0 for value in evidence["bar1_after_close"].values()):
                raise BufferError("outstanding or unaccounted BAR1 registrations")
        if reader.window_used or writer.window_used:
            raise BufferError("outstanding windows after drain")
        if reader is not writer and callable(getattr(reader, "close", None)):
            reader.close()
        start = perf_counter_ns()
        writer.purge_offline(inventory)
        purge_ns = perf_counter_ns() - start
        if callable(getattr(writer, "close", None)):
            writer.close()
        start = perf_counter_ns()
        target_lease.close()
        target_release_ns = perf_counter_ns() - start
    except BaseException:
        _quarantine.append(retained)
        raise
    return dict(status="verified", namespace=namespace, cleanup="purged", capabilities=asdict(caps),
                trace=dict(steps=steps, warmup=warmup, seed=seed, objects=objects, published=count, ranges=ranges, fanout=fanout,
                           row_bytes=row_bytes, page_rows=page_rows, pattern=pattern, cold_groups=cold_groups, layout=layout),
                holder_target=gpu_target_factory is not None, target_ns=target_ns, target_release_ns=target_release_ns,
                bar1_prepare_ns=prepare_ns, publication_ns=publication, publication=writes, admission_ns=admit_ns, admission=admission_delta,
                unique_source_bytes=unique, cold_group_bytes=raw, planned_source_bytes=planned,
                measured_source_bytes=materialized, all_hot_no_steady_cold_evidence=all_hot,
                source_amplification=None if materialized is None else materialized / unique,
                release_ns=release_ns, teardown_ns=teardown_ns, purge_ns=purge_ns,
                group_refs=group_refs, prepared_range_keys=admission.prepared_keys,
                selected_bytes=selected, output_sha256=digest.hexdigest(), steps=timing, evidence=evidence,
                all_hit_unchanged=True, physical_transport_verified=False, cache_drain_ns=drain_ns,
                **({"row_cache": row_metrics} if row_metrics is not None else {}),
                **({"after_last_step": _delta(end, last)} if step_records is not None else {}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--writer-config", type=Path)
    parser.add_argument("--gpu-target-factory", metavar="module:factory", help="context manager for a CUDA byte view")
    parser.add_argument("--prepare-bar1", action="store_true", help="register the GPU holder mapping during admission")
    parser.add_argument("--step-output", type=Path, help="diagnostic JSONL, sampled outside the gather timer")
    parser.add_argument("--group-refs", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--warm-ranges", action="store_true")
    parser.add_argument("--hybrid", action="store_true", help="allow explicit background READ with required cold misses")
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    parser.add_argument("--mode", choices=("staged", "required"), required=True)
    parser.add_argument("--layout", choices=("linear", "c4"), default="linear")
    parser.add_argument("--pattern", choices=("hot", "cold", "mixed", "sticky", "burst", "spread", "phase", "onehot"), default="mixed")
    for name, default in (("steps", 100), ("warmup", 10), ("seed", 1), ("objects", 4), ("ranges", 2), ("fanout", 1),
                          ("row-bytes", 576), ("page-rows", 64), ("cold-groups", 4)):
        parser.add_argument("--" + name, type=int, default=default)
    args = vars(parser.parse_args())
    output = args.pop("step_output")
    records = [] if output else None
    for key in ("config", "writer_config"):
        if args[key] is not None:
            args[key] = json.loads(args[key].read_text(encoding="utf-8"))

    def announce(namespace, count):
        print(json.dumps(dict(namespace=namespace, objects=count, operations="data-{i},pub-{i}")),
              file=sys.stderr, flush=True)

    try:
        result = run(**args, announce=announce, step_records=records)
        if output:
            with output.open("x") as stream:
                for record in records:
                    print(json.dumps(record, sort_keys=True), file=stream)
        print(json.dumps(result, sort_keys=True))
    except Exception as exc:
        from .r9_read_probe import cqe_diagnostics
        print(json.dumps(dict(status="failed", error=type(exc).__name__, cleanup="inspect-before-recovery",
                              **cqe_diagnostics(exc))),
              file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
