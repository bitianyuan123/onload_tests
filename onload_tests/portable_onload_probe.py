"""Run one isolated, byte-checked HiSparse admission and multi-step sparse onload trace."""

import argparse
from contextlib import ExitStack
from dataclasses import asdict
from hashlib import sha256
from math import gcd
import json
from pathlib import Path
import sys
from time import perf_counter_ns, thread_time_ns
from uuid import uuid4

import numpy as np

from hisparse_onload import MissingRows, PageSchema, PageTransfer, RowLayout, ShardLayout, admit_prefix, negotiate, open_store
from .residency_counters import STAGED_GAUGES, owner_all_hot, staged_all_hot


_quarantine = []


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
            changes[key] = value if key in STAGED_GAUGES else value - before.get(key, 0)
    return changes


def _settings(config, other, mode, device, hybrid=False):
    if mode not in ("staged", "required") or device not in ("cpu", "cuda"):
        raise ValueError("select staged or required and cpu or cuda")
    if hybrid and (mode != "required" or not config.get("host_cache", {}).get("background_read")):
        raise ValueError("hybrid replay requires explicit background READ")
    if mode == "required" and (device != "cuda" or (config.get("host_cache") is not None and not hybrid)):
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


def _destination(device, size):
    if device == "cpu":
        dst = np.empty(size, np.uint8)
        return dst, lambda: dst.fill(255), lambda: None, lambda: dst
    import torch
    if not torch.cuda.is_available():
        raise RuntimeError("CUDA unavailable")
    dst = torch.empty(size, device="cuda", dtype=torch.uint8)
    return dst, lambda: dst.fill_(255), torch.cuda.current_stream().synchronize, lambda: dst.cpu().numpy()


def _payload(seed, page, rows, width):
    return np.random.default_rng([seed, page]).integers(0, 255, (rows, width), dtype=np.uint8)


def _plan(step, seed, objects, ranges, pattern, rows, width, cold_groups, fanout=1):
    hot = pattern == "hot" or (pattern == "mixed" and step % 2 == 0)
    position = 0 if hot else step if pattern == "cold" else step // 2
    group = 0 if hot else int(pattern == "mixed") + position % cold_groups
    expected = np.full((objects * fanout * ranges * 2 + 1, width), 255, np.uint8)
    misses = []
    for i in range(objects * fanout):
        page = group * objects + i // fanout
        payload = _payload(seed, page, rows, width)
        pairs = [((seed + page + position + 2 * (j + i % fanout)) % rows, 1 + 2 * (i * ranges + j)) for j in range(ranges)]
        for row, slot in pairs:
            expected[slot] = payload[row]
        misses.append(MissingRows(page * fanout + i % fanout, "kv", pairs))
    return "hot" if hot else "cold", misses, expected.ravel()


def run(config, *, writer_config=None, mode, device="cpu", steps=100, warmup=10, seed=1, objects=4,
        ranges=2, row_bytes=576, page_rows=64, pattern="mixed", cold_groups=4, announce=None,
        group_refs=True, warm_ranges=False, fanout=1, step_records=None, hybrid=False):
    _settings(config, writer_config, mode, device, hybrid)
    if (any(type(n) is not int or n < 1 for n in (objects, ranges, row_bytes, page_rows, steps, cold_groups, fanout))
            or type(seed) is not int or seed < 0 or type(warmup) is not int or warmup < 0
            or fanout > 64 or ranges > max(1, page_rows // 2) or pattern not in ("hot", "cold", "mixed")):
        raise ValueError("invalid trace dimensions or seed")
    count = objects * (1 if pattern == "hot" else cold_groups + int(pattern == "mixed"))
    page = page_rows * row_bytes
    if any(cfg["window_bytes"] < page for cfg in (config, writer_config or config)):
        raise ValueError("each SDK window must fit one object")
    namespace = "portable-" + uuid4().hex
    if announce:
        announce(namespace, count)
    reader_config = dict(config, namespace=namespace, profile=True, rh2d_mode=mode)
    dst, reset, fence, visible = _destination(device, (2 * ranges * objects * fanout + 1) * row_bytes)
    schema = PageSchema(sha256(b"portable-onload-v1").hexdigest(), 0, 1, 0, 1,
                        (ShardLayout("kv", "u8", (row_bytes,), RowLayout.linear(page_rows, row_bytes)),))
    context = ExitStack()
    inventory, refs = [], []
    retained = [context, dst]
    try:
        if writer_config is not None:
            writer = open_store(dict(writer_config, namespace=namespace, profile=True), host_only=True)
            retained.append(writer)
        reader = open_store(reader_config)
        retained.append(reader)
        if writer_config is None:
            writer = reader
        tx = PageTransfer(reader, profile=True)
        retained.append(tx)
        caps = negotiate(tx, device, require_direct=mode == "required" and not hybrid)
        expected = config.get("backend", "datasystem")
        if caps.route != mode or (expected != "plugin" and caps.backend != expected):
            raise RuntimeError("backend or route mismatch")
        prefixes = [f"prefix-{i}" for i in range(count)]
        start = perf_counter_ns()
        for i, prefix in enumerate(prefixes):
            op, pub = f"data-{i}", f"pub-{i}"
            inventory.extend((op, pub))
            ref = writer.put(op, _payload(seed, i, page_rows, row_bytes).tobytes())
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
        admit_ns = perf_counter_ns() - start
        admission_delta = _delta(_counters(tx), before)
        if len(admission) != len(handles) or any(admission.reference(i, "kv") != refs[i // fanout]
                                                 for i in range(len(handles))):
            raise RuntimeError("incomplete or mismatched admission")
        samples, digest = [], sha256()
        for step in range(-warmup, steps):
            if step == 0:
                if tx.host_cache is not None:
                    tx.host_cache.wait_prefetch()
                before = _counters(tx)
                last = before
            label, misses, expected = _plan(step, seed, objects, ranges, pattern, page_rows, row_bytes, cold_groups, fanout)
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
                if step_records is not None:
                    now = _counters(tx)
                    step_records.append(dict(step=step, group=label, wall_ns=wall, call_ns=returned - started,
                                             thread_cpu_ns=cpu, evidence=_delta(now, last)))
                    last = now
                stats = _delta(tx.stats(), prior)
                submit = stats.get("gather_submit_ns", 0) + stats.get("host_cache_submit_ns", 0)
                samples.append((label, returned - started, cpu, wall, None if stats.get("read_owner_batches") else submit))
        if tx.host_cache is not None:
            tx.host_cache.wait_prefetch()
        evidence = _delta(_counters(tx), before)
        route = evidence["transfer"]
        read_pages = steps * objects * fanout
        selected = read_pages * ranges * row_bytes
        local_hits = route.get("read_host_cache_pages", 0) if hybrid else 0
        if (route.get("read_pages") != read_pages or route.get("read_selected_bytes") != selected
                or route.get("read_rh2d_fallback_pages") or route.get("read_rh2d_pages", 0) !=
                (read_pages - local_hits if mode == "required" else 0)):
            raise RuntimeError("incomplete transfer accounting or route fallback")
        # Each consumer shifts the stride-two selection by one row of the same cycle.
        unique_rows = min(page_rows // gcd(page_rows, 2), ranges + fanout - 1)
        unique = steps * objects * unique_rows * row_bytes
        if tx.pull_foreground:
            lane = "pull_staged" if mode == "staged" else "pull_gpu"
            raw = planned = route.get("pull_unique_bytes", 0)
            materialized = None  # Admission pinning and B SDK counters belong to the owner.
            target = selected - (route.get("read_host_cache_selected_bytes", 0) if hybrid else 0)
            if (route.get("pull_selected_bytes", 0) != target or (not hybrid and raw != unique)
                    or route.get(lane + "_bytes", 0) != (target if mode == "required" else raw)
                    or route.get(lane + "_completions", 0) != route.get(lane + "_wrs", 0)
                    or route.get("pull_prepare_calls") or route.get("pull_demand_prepare_calls")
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
        if hybrid and local_hits == read_pages and not tx.pull_foreground:
            raw = planned = materialized = 0
        if tx.pull_foreground:
            all_hot = local_hits == read_pages
        elif tx.read_policy.mode == "exact" and getattr(reader, "integrity_mode", None) == "standard":
            if all_hot:
                raw = planned = 0
            if (not raw and not all_hot) or planned != raw or materialized is None or materialized > planned:
                raise RuntimeError("missing or inconsistent exact source accounting")
        unchanged = tx.stats()
        admission.gather([], {"kv": dst})
        fence()
        if not np.array_equal(visible(), expected) or unchanged != tx.stats():
            raise AssertionError("all-hit step submitted a transfer or changed a slot")
        timing = {}
        for group in ("all", "hot", "cold"):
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
        if reader.window_used or writer.window_used:
            raise BufferError("outstanding windows after drain")
        if reader is not writer and callable(getattr(reader, "close", None)):
            reader.close()
        start = perf_counter_ns()
        writer.purge_offline(inventory)
        purge_ns = perf_counter_ns() - start
        if callable(getattr(writer, "close", None)):
            writer.close()
    except BaseException:
        _quarantine.append(retained)
        raise
    return dict(status="verified", namespace=namespace, cleanup="purged", capabilities=asdict(caps),
                trace=dict(steps=steps, warmup=warmup, seed=seed, objects=objects, published=count, ranges=ranges, fanout=fanout,
                           row_bytes=row_bytes, page_rows=page_rows, pattern=pattern, cold_groups=cold_groups),
                publication_ns=publication, publication=writes, admission_ns=admit_ns, admission=admission_delta,
                unique_source_bytes=unique, cold_group_bytes=raw, planned_source_bytes=planned,
                measured_source_bytes=materialized, all_hot_no_steady_cold_evidence=all_hot,
                source_amplification=None if materialized is None else materialized / unique,
                release_ns=release_ns, teardown_ns=teardown_ns, purge_ns=purge_ns,
                group_refs=group_refs, prepared_range_keys=admission.prepared_keys,
                selected_bytes=selected, output_sha256=digest.hexdigest(), steps=timing, evidence=evidence,
                all_hit_unchanged=True, physical_transport_verified=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--writer-config", type=Path)
    parser.add_argument("--step-output", type=Path, help="diagnostic JSONL, sampled outside the gather timer")
    parser.add_argument("--group-refs", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--warm-ranges", action="store_true")
    parser.add_argument("--hybrid", action="store_true", help="allow explicit background READ with required cold misses")
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    parser.add_argument("--mode", choices=("staged", "required"), required=True)
    parser.add_argument("--pattern", choices=("hot", "cold", "mixed"), default="mixed")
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
        print(json.dumps(dict(status="failed", error=type(exc).__name__, cleanup="inspect-before-recovery")),
              file=sys.stderr)
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
