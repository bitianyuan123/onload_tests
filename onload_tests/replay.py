"""Replay layer-level sparse KV misses under a measured request arrival schedule."""

import argparse
from contextlib import nullcontext
from dataclasses import asdict
import json
import os
from pathlib import Path
import resource
import sys
from time import perf_counter_ns, process_time_ns, thread_time_ns
from uuid import uuid4

from .replay_workload import ReplaySpec, run_replay
from . import read_replay


CASES = {
    "smoke": {},
    "all-hot": dict(pattern="controlled", miss_count=0),
    "one-miss": dict(pattern="controlled", miss_count=1),
    "all-cold": dict(pattern="controlled", miss_count=4),
    "repeated": dict(pattern="controlled", repeats=2, miss_count=1),
    "hotspot": dict(pattern="hotspot", context_rows=1024, steps=32),
    "sliding": dict(pattern="window", context_rows=1024, steps=32),
    "padded": dict(layout="padded", page_rows=32, heads=4, head_dim=36, dtype="float16"),
    "head-major": dict(layout="head-major", page_rows=32, heads=4, head_dim=36, dtype="float16"),
    "planes": dict(layout="plane-major", page_rows=64, heads=1, head_dim=144),
    "split": dict(layout="split-kv", page_rows=64, heads=1, head_dim=144),
    "wide": dict(page_rows=64, heads=8, head_dim=128, dtype="bfloat16", topk=8),
    "capacity-10g": dict(context_rows=65536, layers=40, heads=8, head_dim=128,
                         dtype="float16", page_rows=256, requests=8, steps=8,
                         hot_rows=64, topk=16, pattern="hotspot"),
}


def parser(argv):
    select = argparse.ArgumentParser(add_help=False)
    select.add_argument("--case", choices=CASES, default="smoke")
    case = select.parse_known_args(argv)[0].case
    p = argparse.ArgumentParser(parents=[select], description=__doc__)
    p.add_argument("--describe", action="store_true", help="print dimensions without allocating KV or opening workers")
    p.add_argument("--backend", choices=("local", "fixture", "datasystem"), default="local")
    p.add_argument("--device", choices=("cuda", "cpu"), default="cpu")
    p.add_argument("--decode-writeback", action=argparse.BooleanOptionalAction, default=False,
                   help="append one freshly generated KV row after every request-layer and grow the visible history")
    p.add_argument("--residency-arm", choices=("hbm", "pinned", "ds-local", "staged", "required", "packed", *read_replay.PULL),
                   help="collect steady batch-layer distributions with strict history placement")
    p.add_argument("--config", type=Path)
    p.add_argument("--read-config", type=Path, help="private foreground read_transport overlay for a pull arm")
    p.add_argument("--gpu-target-factory", help="shared CUDA target lease factory as module:callable")
    p.add_argument("--prepare-bar1", action="store_true", help="pre-register the complete GPU READ slab at admission")
    p.add_argument("--mode", choices=("staged", "required"),
                   help="override only the DataSystem read route in this configuration")
    p.add_argument("--deployment-manifest", type=Path, help="site artifact, configuration and topology manifest")
    p.add_argument("--evidence-key-file", type=Path, help="shared private HMAC key for comparing field runs")
    p.add_argument("--layer-trace", type=Path, help="create a new diagnostic JSONL file of layer timings")
    p.add_argument("--host-cache-bytes", type=int, default=0, help="bounded client cache capacity (bytes)")
    p.add_argument("--host-cache-fill", choices=("copy", "dualreg"),
                   help="use the configured staged fill path on real CUDA DataSystem runs")
    p.add_argument("--measure-fill-cpu", action="store_true", help="enable per-phase replay and main-thread CPU clocks")
    p.add_argument("--reuse-window-bytes", type=int, default=0)
    p.add_argument("--fill-workers", type=int, default=1)
    p.add_argument("--fill-cq-mode", choices=("serial", "exclusive", "per_group"), default="serial")
    p.add_argument("--host-cache-admission-hits", type=int, default=2)
    p.add_argument("--host-cache-group-lookahead", action=argparse.BooleanOptionalAction, default=True)
    p.add_argument("--host-cache-hint", choices=("none", "next-layer"), default="none")
    p.add_argument("--cache-warmup-steps", type=int, default=0, help="report per-request initial and later decode phases")
    p.add_argument("--sample-worker-placement", action="store_true", help="diagnostic directory query before demand")
    p.add_argument("--owner-id")
    p.add_argument("--consumer-id")
    p.add_argument("--output", type=Path, help="write the same successful JSON as stdout")
    p.add_argument("--local-memory", choices=("auto", "pageable", "pinned"), default="auto",
                   help="auto uses pinned local history on CUDA and pageable on CPU")
    p.add_argument("--local-copy", choices=("packed", "spans", "vllm"),
                   help="pinned local transfer strategy (default: packed)")
    p.add_argument("--verify", action=argparse.BooleanOptionalAction, default=True,
                   help="validate selected data and attention against a reference")
    p.add_argument("--page-rows", type=int, default=16)
    p.add_argument("--heads", type=int, default=2)
    p.add_argument("--head-dim", type=int, default=8)
    p.add_argument("--dtype", choices=("float32", "float16", "bfloat16"), default="float32")
    p.add_argument("--layout", choices=("linear", "padded", "plane-major", "head-major", "split-kv"), default="linear")
    p.add_argument("--io-workers", type=int, default=1, help="parallel request gathers within a decode mini-batch")
    p.add_argument("--requests", type=int, default=4)
    p.add_argument("--steps", type=int, default=4)
    p.add_argument("--layers", type=int, default=2)
    p.add_argument("--context-rows", type=int, default=64)
    p.add_argument("--topk", type=int, default=4)
    p.add_argument("--hot-rows", type=int, default=8)
    p.add_argument("--pattern", choices=("uniform", "hotspot", "window", "controlled", "recorded"), default="uniform")
    p.add_argument("--miss-count", type=int, default=None, help="steady-state unique misses for controlled selection")
    p.add_argument("--repeats", type=int, default=0, help="repeated selections within one top-k")
    p.add_argument("--locality-rows", type=int, help="hot region or moving window width")
    p.add_argument("--hotspot-fraction", type=float, help="share of selections drawn from the hot region")
    p.add_argument("--row-trace", type=Path, help="recorded .npy integer [request, step, layer, topk] source rows")
    p.add_argument("--arrival-offsets", type=Path, help="JSON list of request arrival times in ms from run start")
    p.add_argument("--ttft-slo-ms", type=float)
    p.add_argument("--tpot-slo-ms", type=float)
    p.add_argument("--arrival-interval-ms", type=float, default=0)
    p.add_argument("--seed", type=int, default=2026)
    p.add_argument("--max-active", type=int, default=2, help="resident request admission limit")
    p.add_argument("--batch-size", type=int, default=2, help="maximum requests per decode tick")
    p.set_defaults(**CASES[case])
    return p


def execute(a):
    from .replay_kv import KVShape, ReplayKV

    shape = KVShape(a.page_rows, a.heads, a.head_dim, dtype=a.dtype, layout=a.layout)
    optional = {k: getattr(a, k) for k in ("miss_count", "locality_rows", "hotspot_fraction")
                if getattr(a, k) is not None}
    if a.arrival_offsets:
        optional["arrival_offsets_ms"] = tuple(json.loads(a.arrival_offsets.read_text()))
    if (a.pattern == "recorded") != (a.row_trace is not None):
        raise ValueError("--pattern recorded requires --row-trace and vice versa")
    if (a.ttft_slo_ms is None) != (a.tpot_slo_ms is None):
        raise ValueError("supply both synthetic SLO thresholds together")
    if a.ttft_slo_ms is not None:
        from math import isfinite
        if not all(isfinite(t) and t > 0 for t in (a.ttft_slo_ms, a.tpot_slo_ms)) or a.steps < 2:
            raise ValueError("SLO comparison needs finite positive thresholds and at least two steps")
    spec = ReplaySpec(requests=a.requests, steps=a.steps, layers=a.layers, context_rows=a.context_rows,
                      topk=a.topk, hot_rows=a.hot_rows, pattern=a.pattern, repeats=a.repeats,
                      arrival_interval_ms=a.arrival_interval_ms, seed=a.seed, **optional)
    if min(a.max_active, a.batch_size, a.io_workers) < 1:
        raise ValueError("max-active, batch-size and io-workers must be positive")
    initial_bytes = shape.request_bytes(a.context_rows, a.layers)
    result = dict(case=a.case, workload=asdict(spec), shape=asdict(shape), backend=a.backend, device=a.device,
                  source_layouts=shape.shard_layouts(),
                  max_active=a.max_active, batch_size=a.batch_size, io_workers=a.io_workers, verify=a.verify, request_kv_bytes=initial_bytes,
                  max_active_history_bytes=min(a.requests, a.max_active) * initial_bytes)
    arm = a.residency_arm
    pull = arm in read_replay.PULL
    pooled = pull or bool(a.gpu_target_factory) or os.getenv("HISPARSE_REPLAY_GPU_POOL") == "1"
    prepare_bar1 = a.prepare_bar1 or os.getenv("HISPARSE_PREPARE_BAR1") == "1"
    if (a.read_config is not None and not pull) or (prepare_bar1 and arm != "pull-gpu"):
        raise ValueError("select the matching READ arm")
    if pull and (not a.decode_writeback or a.host_cache_bytes or a.io_workers != 1 or not a.cache_warmup_steps):
        raise ValueError("READ needs a growing, uncached replay with one issuer and positive warmup")
    if pooled and (a.backend != "datasystem" or a.device != "cuda"):
        raise ValueError("target pooling requires CUDA DataSystem")
    if a.decode_writeback:
        final = shape.request_bytes(a.context_rows + a.steps, a.layers)
        result.update(decode_writeback=True, final_kv_bytes_per_request=final,
                      max_active_history_bytes=min(a.requests, a.max_active) * final,
                      decode_source_bytes=min(a.requests, a.max_active) * a.steps * a.layers * shape.row_bytes)
    if arm:
        result["residency_arm"] = arm
        expected = ("local", None) if arm in ("hbm", "pinned") else (
            "datasystem", "required" if arm in read_replay.DIRECT else "staged")
        if (a.backend, a.mode) != expected or a.device != "cuda":
            raise ValueError("residency comparison needs CUDA and matching backing and route")
        if arm == "hbm" and (a.local_memory != "auto" or a.local_copy):
            raise ValueError("HBM history has no host copy path")
        if arm == "pinned" and a.local_memory != "pinned":
            raise ValueError("explicitly require pinned memory")
        if arm == "ds-local" and a.host_cache_fill == "dualreg":
            raise ValueError("local owner must not route host fills through the remote transport")
    if a.local_copy == "vllm" and (arm != "pinned" or shape.layout != "linear" or shape.row_bytes % 16):
        raise ValueError("native vLLM needs a pinned comparison with aligned linear rows")
    if a.mode and a.backend != "datasystem":
        raise ValueError("--mode applies only to DataSystem")
    if (a.host_cache_bytes < 0 or a.host_cache_admission_hits < 1 or not 0 <= a.cache_warmup_steps < a.steps
            or (a.host_cache_bytes and a.backend == "local")
            or (a.host_cache_hint != "none" and (not a.host_cache_bytes or a.layers < 2))
            or (a.sample_worker_placement and a.backend != "datasystem")):
        raise ValueError("invalid host cache capacity, hint, phase boundary or placement observer")
    result["host_cache_policy"] = {"capacity_bytes": a.host_cache_bytes, "admission_hits": a.host_cache_admission_hits,
                                   "hint": a.host_cache_hint, "group_lookahead": bool(a.host_cache_bytes and a.host_cache_group_lookahead),
                                   "warmup_steps": a.cache_warmup_steps}
    if a.host_cache_fill and (not a.host_cache_bytes or a.backend != "datasystem" or a.device != "cuda" or a.mode != "staged"):
        raise ValueError("explicit host cache fill requires staged CUDA DataSystem and positive cache capacity")
    if a.reuse_window_bytes < 0 or (a.reuse_window_bytes and (a.host_cache_admission_hits < 2 or not a.host_cache_bytes)):
        raise ValueError("reuse window requires a bounded cache and at least two admission hits")
    if (a.fill_workers < 1 or (a.fill_workers > 1 and a.fill_cq_mode == "serial")
            or (a.host_cache_fill != "dualreg" and (a.fill_workers != 1 or a.fill_cq_mode != "serial"))):
        raise ValueError("parallel fill requires dualreg and a confirmed CQ ownership mode")
    if a.measure_fill_cpu and (not a.cache_warmup_steps or not a.host_cache_bytes):
        raise ValueError("CPU measurements require a cache and warmup phase")
    result["host_cache_fill"] = a.host_cache_fill
    if a.host_cache_fill:
        result["system_page_bytes"] = os.sysconf("SC_PAGESIZE")
    result["sample_worker_placement"] = a.sample_worker_placement
    if a.output and a.layer_trace and a.output.resolve() == a.layer_trace.resolve():
        raise ValueError("result JSON and layer trace require separate files")
    if a.describe:
        return {**result, "status": "PLAN"}
    import numpy as np
    import torch
    from hisparse_onload import open_store
    from .fixture import fixture_store
    from .replay_evidence import collect_evidence, resolve_client_options

    if a.device == "cuda" and not torch.cuda.is_available():
        raise ValueError("CUDA device unavailable")
    store = None
    config = None
    mode = a.backend
    if a.backend == "datasystem":
        if (not a.config or not a.owner_id or not a.consumer_id
                or (a.owner_id == a.consumer_id) != (arm == "ds-local")):
            raise ValueError("DataSystem replay requires a config and topology-matched owner/consumer IDs")
        config = resolve_client_options(json.loads(a.config.read_text()))
        if "worker_read" in config:
            raise ValueError("select Worker READ through the packed trial policy, not the shared config")
        if arm:
            from . import fusion_policy
            config = fusion_policy.configure(arm, shape, read_replay.configure(config, arm, a.read_config))
        if config.get("host_cache"):
            raise ValueError("configure the replay cache via --host-cache-bytes using the same base SDK config for all arms")
        if arm == "ds-local":
            config = {**config, "owner": dict(config["local"])}
        mode = a.mode or config.get("rh2d_mode", "staged")
        config = {**config, "profile": True, "rh2d_mode": mode}
        if mode not in ("staged", "required"):
            raise ValueError("use an explicit staged or required route for performance comparisons")
        if (mode == "required" and not pull and os.getenv("HISPARSE_READ_POLICY", "page") not in ("0", "page")
                and (config.get("rh2d_provider") != "multirail"
                     or not config.get("rh2d_multirail", {}).get("device_gather_limit"))):
            raise ValueError("sparse required trials need the owner device gather protocol")
        if a.layer_trace and mode == "required" and config.get("rh2d_provider") == "multirail":
            config["rh2d_multirail"] = {**config["rh2d_multirail"], "time_control_calls": True}
        effective = config
        if a.host_cache_fill:
            effective = {**config, "host_cache": dict(capacity_bytes=a.host_cache_bytes, fill_path=a.host_cache_fill,
                                                       admission_hits=a.host_cache_admission_hits,
                                                       group_lookahead=a.host_cache_group_lookahead,
                                                       fill_workers=a.fill_workers, fill_cq_mode=a.fill_cq_mode,
                                                       reuse_window_bytes=a.reuse_window_bytes)}
            result["owner_fill"] = bool(a.host_cache_fill == "dualreg" and
                                        config.get("rh2d_multirail", {}).get("owner_fill"))
        if os.getenv("HISPARSE_PRIVATE_DATA_RECEIPT") == "1" or "expected_owner_id" in effective:
            effective = dict(effective, expected_owner_id=a.owner_id)
        if os.getenv("HISPARSE_WORKER_READ", "0") != "0":
            if arm != "packed" or mode != "staged" or os.getenv("HISPARSE_WORKER_READ") != "1":
                raise ValueError("worker READ requires a packed staged trial")
            effective = dict(effective, worker_read={"preauthorize": os.getenv("HISPARSE_WORKER_PREPARE") == "1"})
        store = open_store(effective)
        if pull:
            channel = getattr(store, "_hisparse_pull", None)
            if (channel is None or not getattr(store, "_hisparse_pull_foreground", False)
                    or channel.demand_prepare or (channel.staging is None) != (arm == "pull-gpu")):
                if channel is not None:
                    channel.close()
                raise ValueError("READ arm requires pre-admission and a matching foreground transport")
            cap = read_replay.capacity(vars(a), shape.page_bytes, shape.row_bytes,
                                       int(os.getenv("HISPARSE_DELTA_LAYERS", "0")), append=bool(os.getenv("HISPARSE_APPEND_MODE")))
            try:
                channel.imports.check_capacity(cap["objects"], cap["payload_bytes"])
            except BaseException:
                channel.close()
                raise
            result["read_capacity"] = cap
        if getattr(store, "rh2d_mode", "staged") != mode:
            raise ValueError("installed SDK or bridge does not support the requested route")
    elif a.config or a.owner_id or a.consumer_id:
        raise ValueError("worker settings apply only to DataSystem runs")
    elif a.backend == "fixture":
        store = fixture_store(max(shape.page_bytes * 8, 1 << 16))
    if a.local_memory != "auto" and a.backend != "local":
        raise ValueError("--local-memory applies only to local history")
    pinned = arm != "hbm" and a.backend == "local" and (a.local_memory == "pinned" or
                                       (a.local_memory == "auto" and a.device == "cuda"))
    if a.local_copy is not None and not pinned:
        raise ValueError("--local-copy requires pinned local CUDA history")
    if pinned and a.device != "cuda":
        raise ValueError("pinned local history requires the CUDA run")
    if a.device == "cuda":
        torch.cuda.reset_peak_memory_stats()
    row_trace = np.load(a.row_trace, mmap_mode="r", allow_pickle=False) if a.row_trace else None
    run_id = uuid4().hex
    multirail = (config or {}).get("rh2d_provider") == "multirail"
    rail_snapshot = getattr(store, "device_read_stats", None) if mode == "required" else None
    before = rail_snapshot() if callable(rail_snapshot) else {}
    backend = ReplayKV
    if arm:
        from .resident_kv import DeviceHistory, LocalStoreHistory, NativePinnedHistory, TimedReplay
        backend = {"hbm": DeviceHistory, "ds-local": LocalStoreHistory}.get(arm, TimedReplay)
        if a.local_copy == "vllm":
            backend = NativePinnedHistory
    if a.decode_writeback:
        from .growing_replay import growing_backend
        backend = growing_backend(backend)
    data = backend(shape, context_rows=a.context_rows, layers=a.layers, hot_rows=a.hot_rows,
                    device=a.device, store=store, owner_id=a.owner_id, consumer_id=a.consumer_id,
                    verify=a.verify, local_pinned=pinned, local_copy=("spans" if a.local_copy == "vllm" else a.local_copy or "packed"), io_workers=a.io_workers,
                    cache_bytes=a.host_cache_bytes, admission_hits=a.host_cache_admission_hits, hint=a.host_cache_hint,
                    group_lookahead=a.host_cache_group_lookahead,
                    warmup_steps=a.cache_warmup_steps, sample_placement=a.sample_worker_placement,
                    configured_fill=a.host_cache_fill, measure_cpu=a.measure_fill_cpu or bool(arm) or a.decode_writeback,
                    reuse_window_bytes=a.reuse_window_bytes,
                    **(dict(gpu_target_slots=min(a.requests, a.max_active), gpu_target_factory=a.gpu_target_factory,
                            prepare_bar1=prepare_bar1) if pooled else {}),
                    **({"decode_steps": a.steps} if a.decode_writeback else {}),
                    **({"max_active": min(a.max_active, a.requests)} if a.local_copy == "vllm" else {}))
    from .r9_gc import replay_gc
    try:
        if pooled:
            result["holder_target"] = bool(a.gpu_target_factory)
        if arm in ("staged", "required", "packed", *read_replay.PULL):
            from hisparse_onload.session import negotiate
            client_read = pull and effective["read_transport"]["provider"] == "datasystem"
            result["read_capabilities"] = asdict(negotiate(data.transfer, a.device, require_client_read=client_read))
        from hisparse_onload import pinned_budget_stats
        initial_budget = pinned_budget_stats()
        provenance = collect_evidence(config={} if arm and store is None else config,
                                      manifest_path=a.deployment_manifest, key_file=a.evidence_key_file, store=store)
        if a.measure_fill_cpu or arm or a.decode_writeback:
            session_start = perf_counter_ns()
            cpu_start, main_start = process_time_ns(), thread_time_ns()
        with a.layer_trace.open("x", encoding="utf-8") if a.layer_trace else nullcontext() as trace:
            def write_layer(event):
                trace.write(json.dumps({"run_id": run_id, **event}, allow_nan=False) + "\n")
                trace.flush()

            with replay_gc(result):
                replay = run_replay(spec, data, max_active=a.max_active, batch_size=a.batch_size,
                                    row_trace=row_trace, layer_trace=write_layer if trace else None)
    finally:
        data.close()
    if a.measure_fill_cpu or arm or a.decode_writeback:
        result["session_wall_ns"] = perf_counter_ns() - session_start
        result["replay_cpu"] = dict(process_ns=process_time_ns() - cpu_start, main_thread_ns=thread_time_ns() - main_start)
    if a.ttft_slo_ms is not None:
        passed = sum(r["ttft_proxy_ms"] <= a.ttft_slo_ms and r["tpot_ms"] <= a.tpot_slo_ms
                     for r in replay["per_request"])
        replay["slo"] = {"ttft_proxy_limit_ms": a.ttft_slo_ms, "tpot_limit_ms": a.tpot_slo_ms,
                         "met_requests": passed, "total_requests": a.requests,
                         "good_requests_per_s": replay["requests_per_s"] * passed / a.requests}
    stats = data.stats()
    budget = pinned_budget_stats()
    for key in ("event_reuse_hits", "event_reuse_misses"):
        stats[key] = budget.get(key, 0) - initial_budget.get(key, 0)
    for key in ("idle_event_slots", "idle_pack_bytes"):
        stats[key] = budget.get(key, 0)
    after = rail_snapshot() if callable(rail_snapshot) else {}
    settings = (config or {}).get("rh2d_multirail")
    names = settings.get("rails", ()) if multirail and isinstance(settings, dict) else ()
    names = names if isinstance(names, list) and all(isinstance(n, str) for n in names) else ()
    stats["configured_rail_count"] = len(names)
    if mode == "required" and names:
        stats["device_gather_limit"] = settings.get("device_gather_limit", 0)
    if not multirail and not (isinstance(after, dict) and all(isinstance(v, dict) for v in after.values())):
        after = {}
    stats["rail_profile"] = {
        f"rail_{i}": {key: value - before.get(rail, {}).get(key, 0) for key, value in after[rail].items()}
        for i, rail in enumerate(dict.fromkeys([*names, *sorted(after)])) if rail in after
    }
    if pull:
        read_replay.pull_metrics(stats, arm, os.environ)
    capacity = {k: replay[k] for k in ("trace_id", "observed_peak_active", "completed_requests", "generated_tokens")}
    capacity.update({k: stats.get(k) for k in ("owner_checked_pages", "owner_only_pages_at_admission",
                                             "consumer_replica_pages_after_read", "post_read_checked_pages")})
    capacity["initial_kv_bytes_per_request"] = initial_bytes
    if store is not None and store.window_used:
        raise RuntimeError("read or write window still leased at run end")
    return {**result, "status": "OK", "run_id": run_id, "capture_id": os.getenv("HISPARSE_CAPTURE_ID"),
            "mode": mode, "layer_trace_enabled": bool(a.layer_trace),
            "provenance": provenance, "torch": str(torch.__version__),
            "local_memory": "hbm" if arm == "hbm" else ("pinned" if pinned else "pageable") if a.backend == "local" else None,
            "local_copy": (a.local_copy or "packed") if pinned else None,
            "capacity": capacity, "replay": replay, "data": stats,
            "window_bytes": store.window_bytes if store is not None else None,
            "peak_window_bytes": store.peak_window_bytes if store is not None else None,
            "sdk_profile": store.profile_snapshot() if store is not None else None,
            "process_maxrss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
            "gpu": torch.cuda.get_device_name() if a.device == "cuda" else None,
            "cuda_peak_allocated_bytes": torch.cuda.max_memory_allocated() if a.device == "cuda" else None}


def main(argv=None):
    p = parser(argv)
    args = p.parse_args(argv)
    try:
        result = execute(args)
    except (ValueError, OSError, RuntimeError) as exc:
        print(json.dumps({"status": "FAIL", "error": str(exc)}), file=sys.stderr)
        return 1
    message = json.dumps(result, allow_nan=False)
    if args.output:
        args.output.write_text(message + "\n")
    print(message)
    return 0


if __name__ == "__main__":
    sys.exit(main())
