"""Plan, run and audit interleaved residency trials on the private test hosts."""
import argparse
from dataclasses import asdict
import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import sys
from uuid import uuid4

from . import residency_counters as counters
from .field_budget import Budget, Deferred, budget_args
from . import fusion_policy, read_replay, step_policy
from .replay_workload import ReplaySpec, _quantiles, request_latency_samples

ARMS = ("hbm", "pinned", "ds-local", "staged", "required")
ALL_ARMS = (*ARMS, "packed", *read_replay.PULL)
DS_ARMS = ALL_ARMS[2:]
COMMON = dict(requests=32, steps=80, layers=4, context_rows=512, page_rows=16, heads=2, head_dim=32,
              topk=8, hot_rows=16, layout="linear", dtype="float16", pattern="hotspot", hotspot_fraction=0.9,
              cache_warmup_steps=8, seed=2026, max_active=4, batch_size=4)
CASES = dict(origin={}, split=dict(layout="split-kv"),
             screen=dict(requests=4, steps=20, cache_warmup_steps=4, decode_writeback=True),
             smoke=dict(requests=4, steps=6, layers=2, context_rows=64, batch_size=2, max_active=2,
                        cache_warmup_steps=1),
             capacity=dict(requests=8, steps=12, layers=40, context_rows=65536, page_rows=256, heads=8,
                           head_dim=128, hot_rows=64, topk=16, cache_warmup_steps=2))
TUNABLE = fusion_policy.OPTIONS + step_policy.OPTIONS + counters.TUNING + read_replay.OPTIONS + ("HISPARSE_PUBLISH_WORKERS", "HISPARSE_PUBLISH_LAYERS", "HISPARSE_CLOSE_BATCH_SIZE", "HISPARSE_ASYNC_CLOSE_DEPTH",
           "HISPARSE_SCOPED_READS", "HISPARSE_WRITE_PIPELINE", "HISPARSE_PRIVATE_TAIL_BYTES",
           "HISPARSE_ASYNC_WRITE_BYTES", "HISPARSE_CACHE_BATCH", "HISPARSE_BATCH_ACQUIRE",
           "HISPARSE_DIRECT_DEPTH", "HISPARSE_DIRECT_CONCURRENT",
           "HISPARSE_CACHE_OBSERVE", "HISPARSE_PACK_READS", "HISPARSE_SMALL_PLAN", "HISPARSE_MAP_HOST", "HISPARSE_BATCH_PLAN")
DEFAULTS = dict(io_workers=1, host_cache_bytes=0, host_cache_admission_hits=2, host_cache_hint="none",
                host_cache_group_lookahead=True, host_cache_fill=None, fill_workers=1,
                fill_cq_mode="serial", reuse_window_bytes=0, env={})
DIGEST = re.compile(r"[0-9a-f]{64}")


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def _hash(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def spec(args):
    return ReplaySpec(**{k: v for k, v in args.items() if k in ReplaySpec.__dataclass_fields__})


def plan(case="origin", arms=ARMS, workload=None, policies=None, pinned_copy="vllm", diagnostic=False,
         rounds=3, system_interval_ms=0):
    arms = list(arms)
    require(type(system_interval_ms) is int and
            (system_interval_ms == 0 or (diagnostic and 20 <= system_interval_ms <= 5000)),
            "system observation requires --diagnostic and 20..5000 ms")
    require(arms and len(arms) == len(set(arms)) and set(arms) <= set(ALL_ARMS), "invalid residency arms")
    require(rounds in (1, 3, 5) and pinned_copy in ("vllm", "packed", "spans"), "invalid protocol")
    policies, workload = policies or {}, workload or {}
    require(set(workload) <= set(COMMON) | {"miss_count", "locality_rows", "repeats", "decode_writeback"},
            "invalid workload fields")
    growing = workload.get("decode_writeback", CASES[case].get("decode_writeback", False))
    require(type(growing) is bool, "expected boolean decode_writeback")
    require(set(policies) <= set(DS_ARMS), "tune only DataSystem arms")
    args = {**COMMON, **CASES[case], **workload}
    work = spec(args)
    for field in ("heads", "head_dim", "page_rows", "batch_size", "max_active", "cache_warmup_steps"):
        require(type(args[field]) is int and args[field] > 0, "expected positive dimensions and warmup")
    require(args["cache_warmup_steps"] + 1 < work.steps, "need at least two steady tokens")
    require(args["layout"] in ("linear", "split-kv", "padded", "plane-major", "head-major")
            and args["dtype"] in ("float16", "bfloat16", "float32") and work.pattern != "recorded",
            "unsupported shape or selection")
    width = 2 * args["heads"] * args["head_dim"] * (4 if args["dtype"] == "float32" else 2)
    if "pinned" in arms and pinned_copy == "vllm":
        require(args["layout"] == "linear" and width % 16 == 0, "native pinned needs aligned linear KV")
    rows = args["page_rows"]
    page = (width + (64 if args["layout"] == "padded" else 0)) * rows
    size = ((work.context_rows + rows - 1) // rows) * page * work.layers
    maximum = ((work.context_rows + (work.steps if growing else 0) + rows - 1) // rows) * page * work.layers
    active = min(work.requests, args["max_active"])
    tuning = {}
    for arm in arms:
        if arm not in DS_ARMS:
            continue
        opts = {**DEFAULTS, **policies.get(arm, {})}
        require(opts.keys() == DEFAULTS.keys(), "unexpected policy field")
        env = opts["env"]
        require(isinstance(env, dict) and env.keys() <= set(TUNABLE) and
                all((v in ("private", "owner") if k == "HISPARSE_APPEND_MODE" else type(v) is int and v >= 0)
                    for k, v in env.items()), "invalid tuning environment")
        read_replay.validate_policy(arm, opts, growing)
        fusion_policy.validate(arm, opts, args)
        if case == "screen" and growing and rows > 1 and not env.get("HISPARSE_DELTA_LAYERS"):
            opts["env"] = env = {"HISPARSE_PRIVATE_TAIL_BYTES": active * work.layers * page, **env}
        step_policy.validate(opts, args, width)
        require(env.get("HISPARSE_DIRECT_DEPTH", 1) in (1, 2, 4, 8), "unsupported direct depth")
        require(env.get("HISPARSE_WRITE_PIPELINE", 0) in (0, 1, 2, 4), "unsupported write depth")
        publish_layers = env.get("HISPARSE_PUBLISH_LAYERS", 1)
        require(1 <= publish_layers <= 32 and (publish_layers == 1 or env.get("HISPARSE_PUBLISH_WORKERS", 1)),
                "invalid history publication group")
        chunk = env.get("HISPARSE_SPARSE_CHUNK_BYTES", 0)
        policy = env.get("HISPARSE_READ_POLICY", 0)
        require(chunk < (1 << 63) and env.get("HISPARSE_CHUNK_INDEX_MAX_BPS", 0) <= 10000, "invalid sparse chunk")
        integrity = env.get("HISPARSE_INTEGRITY_MODE", 0)
        require(integrity in (0, 1, 2) and (not integrity or not (chunk or env.get("HISPARSE_CHUNK_INDEX_MAX_BPS")))
                and 1 <= env.get("HISPARSE_INTEGRITY_SAMPLE_BPS", 100) <= 10000
                and (integrity == 2 or "HISPARSE_INTEGRITY_SAMPLE_BPS" not in env), "invalid integrity policy")
        require(policy in (0, 1, 2, 3) and 1 <= env.get("HISPARSE_READ_MAX_RANGES", 8) <= 4096
                and 1 <= env.get("HISPARSE_READ_MAX_PERCENT", 65) <= 100
                and max(env.get("HISPARSE_READ_RANGE_COST_BYTES", 0), env.get("HISPARSE_READ_SGE_COST_BYTES", 0), env.get("HISPARSE_READ_FIXED_COST_BYTES", 0),
                        env.get("HISPARSE_READ_MERGE_GAP_BYTES", 0)) <= (1 << 40), "invalid sparse policy")
        packed = env.get("HISPARSE_PACKED_INTERVALS", 0)
        if "HISPARSE_PACKED_REORDER" in env:
            require(packed and env["HISPARSE_PACKED_REORDER"] in (0, 1), "reordering requires packed reads")
        share = env.get("HISPARSE_SHARE_RANGES", 0)
        require(share in (0, 1) and (not share or packed), "sharing sparse ranges requires packed reads")
        require(packed in (0, 1) and (not packed or policy == 3 or
                ((policy or integrity) and env.get("HISPARSE_READ_MAX_RANGES", 8) <= 256)),
                "packed intervals require a sparse policy with at most 256 ranges")
        if policy:
            require((integrity or 0 < chunk < page // (2 if args["layout"] == "split-kv" else 1))
                    and (arm != "required" or env.get("HISPARSE_DIRECT_DEPTH", 1) == 1),
                    "sparse reads need indexed or data3 objects and direct depth one")
        if any(k in env for k in ("HISPARSE_READ_PROMOTE_RANGES", "HISPARSE_READ_PROMOTE_BUDGET_BYTES",
                                  "HISPARSE_READ_TRACK_PAGES")):
            require(arm == "staged" and policy == 2 and not opts["host_cache_bytes"]
                    and 1 <= env.get("HISPARSE_READ_PROMOTE_RANGES", 0) <= 1 << 30
                    and 0 < env.get("HISPARSE_READ_PROMOTE_BUDGET_BYTES", 0) < 1 << 63
                    and 1 <= env.get("HISPARSE_READ_TRACK_PAGES", 4096) <= 1 << 20,
                    "worker promotion requires bounded staged auto without an A cache")
        acquire = env.get("HISPARSE_STAGED_ACQUIRE_PAGES", 0)
        submit = env.get("HISPARSE_STAGED_SUBMIT_PAGES", 0)
        budget = env.get("HISPARSE_STAGED_CACHE_BYTES", 0)
        entries = env.get("HISPARSE_STAGED_CACHE_ENTRIES", 512)
        threshold = env.get("HISPARSE_STAGED_CACHE_ADMISSION_HITS", 1)
        retained = env.get("HISPARSE_STAGED_LEASE_BYTES", 0)
        reserve = env.get("HISPARSE_STAGED_LEASE_RESERVE_BYTES", 0)
        require(not reserve or retained, "a working reserve requires retained pages")
        require(threshold in (1, 2) and (threshold == 1 or budget or retained), "invalid staged admission threshold")
        require(acquire <= 10000 and submit <= (acquire or 10000)
                and budget < 1 << 63 and 1 <= entries <= 1 << 20, "invalid staged batch or cache limit")
        ranges = env.get("HISPARSE_STAGED_RANGE_CACHE_BYTES", 0)
        if env.get("HISPARSE_PACKED_SINGLETONS"):
            require(policy and env.get("HISPARSE_PACKED_INTERVALS") == 1, "singleton mode requires packed intervals")
        if env.get("HISPARSE_STAGED_PIPELINE"):
            require(acquire and policy == 3 and env.get("HISPARSE_PACKED_INTERVALS") == 1
                    and not (budget or retained or ranges), "staged pipeline requires uncached exact packed batches")
        require(env.get("HISPARSE_UVA_MIN_SPANS", 0) <= 128, "invalid UVA minimum")
        if retained:
            require(max(retained, reserve) < 1 << 63 and not (policy or budget or ranges)
                    and env.get("HISPARSE_BATCH_ACQUIRE", 1), "retained leases require whole-page staged reads")
        if ranges:
            require(ranges < 1 << 63 and policy == 3 and integrity == 1 and env.get("HISPARSE_PACKED_INTERVALS")
                    and not budget and threshold == 1 and env.get("HISPARSE_BATCH_ACQUIRE", 1),
                    "range reuse requires exact standard packed staged reads")
        if env.get("HISPARSE_REQUIRE_OWNER_LEASES"):
            require(arm == "required" and env.get("HISPARSE_DIRECT_DEPTH", 1) == 1,
                    "owner leases require required mode and batch device gather")
        if env.get("HISPARSE_REQUIRE_OWNER_HANDLES"):
            require(arm == "required" and env.get("HISPARSE_DIRECT_DEPTH", 1) == 1,
                    "owner handles require required mode and batch device gather")
        if acquire or submit or budget or ranges or retained or entries != 512:
            require(arm in ("ds-local", "staged", "packed") and not opts["host_cache_bytes"] and not env.get("HISPARSE_READ_PROMOTE_RANGES")
                    and (not (acquire or submit) or env.get("HISPARSE_BATCH_ACQUIRE", 1)),
                    "staged tuning requires a separate strategy without host cache or worker promotion")
        overlap = env.get("HISPARSE_CACHE_OVERLAP")
        if env.get("HISPARSE_REPLAY_COMPLETED_READS"):
            require(arm != "required" and opts["io_workers"] > 1, "worker drain elision requires parallel staged reads")
        if overlap:
            require(opts["host_cache_bytes"] and not opts["host_cache_group_lookahead"],
                    "overlap requires cache capacity and disabled group lookahead")
        if env.get("HISPARSE_SCOPED_READS"):
            require(arm != "required" and env.get("HISPARSE_BATCH_ACQUIRE", 1)
                    and (not policy or (arm in ("ds-local", "staged", "packed") and not opts["host_cache_bytes"]
                                        and not env.get("HISPARSE_READ_PROMOTE_RANGES")))
                    and (not opts["host_cache_bytes"] or (overlap and opts["host_cache_fill"] != "dualreg")),
                    "scoped reads need staged batch acquire and compatible cache")
        require(env.get("HISPARSE_PACK_MAX_COPIES", 0) <= 64, "too many packed copy segments")
        if env.get("HISPARSE_PACK_MAX_COPIES") or env.get("HISPARSE_PACK_REUSE_BYTES"):
            require(arm != "required" and env.get("HISPARSE_PACK_READS") and not env.get("HISPARSE_MAP_HOST")
                    and env.get("HISPARSE_BATCH_ACQUIRE", 1), "packed staging is disabled")
        tail = env.get("HISPARSE_PRIVATE_TAIL_BYTES", 0)
        depth = env.get("HISPARSE_ASYNC_SEAL_DEPTH", 0)
        direct_seal = env.get("HISPARSE_DIRECT_ASYNC_SEAL", 0)
        require(not direct_seal or (depth and arm in read_replay.DIRECT), "direct seal requires required and async depth")
        require(depth in (0, 1, 2, 4, 8, 16, 32, 64) and env.get("HISPARSE_ASYNC_SEAL_WORKERS", 1) in (1, 2, 4)
                and (not depth or ((arm not in read_replay.DIRECT or direct_seal) and rows > 1 and tail))
                and (depth or ("HISPARSE_ASYNC_SEAL_WORKERS" not in env and not env.get("HISPARSE_SEAL_BORROW"))), "async seal requires eligible private tails")
        group = env.get("HISPARSE_SEAL_BATCH_PAGES", 1)
        trace_limit = env.get("HISPARSE_SEAL_TRACE_LIMIT", 0)
        require(not trace_limit or (group > 1 and diagnostic and trace_limit <= 4096),
                "seal groups can be traced only during diagnostic runs")
        polls = env.get("HISPARSE_SEAL_BATCH_POLLS", 1)
        nx = env.get("HISPARSE_SEAL_NX_WORKERS", 1)
        multi = env.get("HISPARSE_SEAL_MULTI_PUBLISH", 0)
        arena = env.get("HISPARSE_TAIL_ARENA", 0)
        require(arena in (0, 1, 2) and (not arena or tail), "tail arena requires a budget")
        delta_multi = bool(env.get("HISPARSE_DELTA_LAYERS") and multi)
        if delta_multi:
            require(env.get("HISPARSE_DELTA_NX_WORKERS", 1) == 1 and not env.get("HISPARSE_NATIVE_NX_BATCH")
                    and (args["layout"] == "split-kv" or min(active, args["batch_size"]) > 1),
                    "step multi-publish needs distinct keys and no competing NX path")
        require(1 <= group <= max(depth, 1) and 1 <= polls <= 64 and nx in (1, 2, 4, 8)
                and (group > 1 or (polls == nx == 1 and (not multi or delta_multi)))
                and (not multi or nx == 1) and (not env.get("HISPARSE_REPLAY_SEAL_FENCE") or depth),
                "invalid grouped seal policy")
        if direct_seal:
            require(tail >= page * (work.layers * active + depth), "reserve room for pending direct seals")
        require(growing or not (tail or env.get("HISPARSE_WRITE_PIPELINE")), "write optimizations need decode_writeback")
        if growing and arm in read_replay.DIRECT:
            require(work.context_rows % rows == 0 and (env.get("HISPARSE_DELTA_LAYERS") or rows == 1 or tail >= page * work.layers * active),
                    "direct replay needs page-aligned history and room for all private tails")
        if env.get("HISPARSE_DIRECT_DEPTH", 1) > 1:
            require(arm == "required" and not opts["host_cache_bytes"] and env.get("HISPARSE_DIRECT_CONCURRENT") == 1,
                    "concurrent RH2D requires confirmed CQ isolation and no host cache")
        require(all(env.get(k, 0) in (0, 1) for k in TUNABLE if k not in (
            "HISPARSE_PULL_JOIN_REQUESTS", *fusion_policy.OPTIONS, *step_policy.OPTIONS, *counters.SPARSE_TUNING, *counters.STAGED_TUNING,
            "HISPARSE_PUBLISH_WORKERS", "HISPARSE_PUBLISH_LAYERS", "HISPARSE_CLOSE_BATCH_SIZE", "HISPARSE_DIRECT_DEPTH",
            "HISPARSE_SEAL_TRACE_LIMIT", "HISPARSE_SEAL_BATCH_PAGES", "HISPARSE_SEAL_BATCH_POLLS", "HISPARSE_SEAL_NX_WORKERS", "HISPARSE_TAIL_ARENA",
            "HISPARSE_ASYNC_SEAL_WORKERS", "HISPARSE_ASYNC_SEAL_DEPTH", "HISPARSE_PACK_MAX_COPIES", "HISPARSE_PACK_REUSE_BYTES",
            "HISPARSE_UVA_MIN_SPANS", "HISPARSE_WRITE_PIPELINE", "HISPARSE_PRIVATE_TAIL_BYTES",
            "HISPARSE_ASYNC_CLOSE_DEPTH", "HISPARSE_ASYNC_WRITE_BYTES")), "expected boolean switches")
        for k, v in DEFAULTS.items():
            if type(v) is int:
                require(type(opts[k]) is int and opts[k] >= min(1, v), "invalid numeric policy")
        cap, fill, workers = opts["host_cache_bytes"], opts["host_cache_fill"], opts["fill_workers"]
        require(type(opts["host_cache_group_lookahead"]) is bool and opts["host_cache_hint"] in ("none", "next-layer")
                and (opts["host_cache_hint"] == "none" or (work.layers > 1 and cap)), "invalid cache hints")
        require(not cap or cap >= page // (2 if args["layout"] == "split-kv" else 1), "cache below object size")
        require(not opts["reuse_window_bytes"] or (cap and opts["host_cache_admission_hits"] >= 2),
                "reuse window requires a cache and admission threshold >= 2")
        require(fill is None or (cap and arm != "required" and
                                (fill == "copy" or (fill == "dualreg" and arm == "staged"))), "invalid cache fill")
        cq = opts["fill_cq_mode"]
        require((workers == 1 and cq == "serial") or (fill == "dualreg" and cq in ("exclusive", "per_group")),
                "parallel fill needs explicit CQ ownership")
        tuning[arm] = opts
    append = any(opts["env"].get("HISPARSE_APPEND_MODE") for opts in tuning.values())
    if append:
        require(tuple(arms) == read_replay.PULL and len({
            tuple(opts["env"].get(k) for k in step_policy.APPEND + step_policy.APPEND_TUNING) for opts in tuning.values()}) == 1,
            "append requires the same write policy on both READ arms")
    pull_widths = {tuning[arm]["env"].get("HISPARSE_DELTA_LAYERS", 0) for arm in arms if arm in read_replay.PULL}
    require(len(pull_widths) <= 1, "READ arms need the same write grouping")
    jobs = [["check", a] for a in arms]
    for i in range(rounds):
        order = arms if i == 0 else arms[::-1] if i == 1 else arms[i-1:] + arms[:i-1]
        jobs.extend([[f"r{i+1}", a] for a in order])
    return dict(schema=1, case=case, arms=arms, workload=args, policies=tuning, pinned_copy=pinned_copy,
                diagnostic=diagnostic, rounds=rounds, jobs=jobs, row_bytes=width, request_kv_bytes=size,
                **({"read_capacity": read_replay.capacity(args, page, width, next(iter(pull_widths)), append=append)} if set(arms).intersection(read_replay.PULL) else {}),
                **({"append_capacity": step_policy.append_capacity(args, width)} if append else {}),
                history_bytes=active * maximum, hot_bytes=active * work.layers * work.hot_rows * width,
                **(dict(system_interval_ms=system_interval_ms) if system_interval_ms else {}),
                **(dict(final_kv_bytes_per_request=maximum,
                        decode_source_bytes=active * work.steps * work.layers * width) if growing else {}))


def flags(p, phase, arm):
    values = dict(p["workload"], residency_arm=arm, device="cuda", verify=phase == "check")
    if arm == "pinned":
        values.update(local_memory="pinned", local_copy=p["pinned_copy"])
    if arm in p["policies"]:
        values.update(backend="datasystem", mode="required" if arm in read_replay.DIRECT else "staged")
        values.update({k: v for k, v in p["policies"][arm].items() if k != "env"})
        if p["diagnostic"] and "pull-gpu" not in p["arms"]:
            values["sample_worker_placement"] = True
    args = []
    for k, v in values.items():
        if v is None:
            continue
        name = k.replace("_", "-")
        if isinstance(v, bool):
            args.append(("--" if v else "--no-") + name)
        else:
            args += ["--" + name, str(v)]
    return args


def _decode_metrics(replay, warm, layers, layer_samples):
    result = {}
    generated = replay["generated_tokens"]
    active = replay.get("decode_active_s")
    if active is not None:
        require(0 < active <= replay["wall_s"] and
                math.isclose(replay["decode_active_tokens_per_s"], generated / active),
                "active decode denominator mismatch")
        result.update(decode_active_s=active, decode_active_tokens_per_s=generated / active)
    window = replay.get("steady_decode")
    if window is None:
        return result
    n, tokens, ns = window["batches"], window["tokens"], window["active_ns"]
    require(window["schema"] == 1 and window["warmup_steps"] == warm and active is not None
            and n * layers == layer_samples == window["batch_layers"] and 0 < n <= tokens <= generated
            and 0 < ns <= round(active * 1e9)
            and math.isclose(window["active_tokens_per_s"], tokens * 1e9 / ns),
            "steady decode denominator mismatch")
    result.update(steady_active_batches=n, steady_active_tokens=tokens, steady_active_s=ns / 1e9,
                  steady_active_tokens_per_s=tokens * 1e9 / ns)
    for label in ("p50", "p95", "p99"):
        if label != "p99" or n >= 256:
            result[f"steady_active_batch_{label}_ms"] = window["active_batch_ms"][label]
    if "process_cpu_ns" in window:
        total_cpu = replay["decode_active_process_cpu_ns"]
        require(0 <= window["process_cpu_ns"] <= total_cpu, "steady CPU exceeds active CPU")
        result.update(decode_active_cpu_ms_per_token=total_cpu / generated / 1e6,
                      steady_active_cpu_ms_per_token=window["process_cpu_ns"] / tokens / 1e6)
    groups = window["intervals"]
    for key in ("samples", "tokens", "elapsed_ns"):
        require(groups["stable"][key] == groups["same_batch"][key] + groups["rotated"][key],
                "incorrect steady interval grouping")
    require(groups["stable"]["samples"] + groups["admit_or_release"]["samples"] < n
            and groups["stable"]["tokens"] + groups["admit_or_release"]["tokens"] < tokens,
            "too many adjacent steady intervals")
    for group in ("stable", "same_batch", "rotated", "admit_or_release"):
        span = groups[group]
        prefix = "steady_batch" if group == "stable" else "steady_" + group
        result[prefix + "_samples"] = span["samples"]
        result[prefix + "_tokens"] = span["tokens"]
        result[prefix + "_s"] = span["elapsed_ns"] / 1e9
        require(0 <= span["samples"] <= span["tokens"], "invalid interval count")
        if not span["samples"]:
            require(not span["tokens"] and not span["elapsed_ns"], "nonempty interval cost")
            continue
        require(0 < span["elapsed_ns"] <= round(replay["wall_s"] * 1e9)
                and math.isclose(span["tokens_per_s"], span["tokens"] * 1e9 / span["elapsed_ns"]),
                "interval denominator mismatch")
        result[prefix + "_tokens_per_s"] = span["tokens_per_s"]
        for q in ("p50_ms", "p95_ms", "p99_ms"):
            if q != "p99_ms" or span["samples"] >= 256:
                result[prefix + "_" + q] = span[q]
    return result


def validate(run, p, phase, arm):
    check = phase == "check"
    args = p["workload"]
    work, replay, data = run["workload"], run["replay"], run["data"]
    require(run["status"] == "OK" and run["residency_arm"] == arm and run["device"] == "cuda"
            and run["verify"] is check and run["layer_trace_enabled"] is p["diagnostic"],
            "incomplete run, wrong arm or instrumentation")
    require(work == asdict(spec(args)) and run["shape"] == {k: args[k] for k in ("heads", "head_dim", "dtype", "layout", "page_rows")}
            and run["request_kv_bytes"] == p["request_kv_bytes"]
            and all(run[k] == args[k] for k in ("max_active", "batch_size")), "workload drift")
    warm = args["cache_warmup_steps"]
    require(run["host_cache_policy"]["warmup_steps"] == warm, "warmup drift")
    ids = run["provenance"]
    require(not ids["evidence_gaps"] and all(DIGEST.fullmatch(ids[k]) for k in
            ("residency_environment_id", "software_id", "common_config_id", "route_config_id", "placement_id")),
            "missing runtime evidence")
    count = work["requests"] * work["steps"]
    growing = args.get("decode_writeback", False)
    require(run.get("decode_writeback", False) is growing, "writeback mode differs from plan")
    if growing:
        written = count * work["layers"]
        require(data.get("verified_decode_rows", 0) == (written if check else 0), "incomplete append verification")
        require(data["decode_written_rows"] == written and data["decode_written_bytes"] == written * p["row_bytes"]
                and data["final_kv_bytes_per_request"] == p["final_kv_bytes_per_request"]
                and data["decode_source_peak_bytes"] == p["decode_source_bytes"], "missing incremental writeback")
        if arm in DS_ARMS and not p["policies"][arm]["env"].get("HISPARSE_DELTA_LAYERS"):
            require(data.get("decode_commits", 0) + data.get("decode_tail_updates", 0)
                    == written * (2 if args["layout"] == "split-kv" else 1)
                    and data["transfer"]["write_selected_bytes"] == data["decode_written_bytes"]
                    and not data["transfer"].get("tail_used_bytes"), "decode receipt or tail accounting mismatch")
    require(replay["completed_requests"] == work["requests"] and replay["generated_tokens"] == count
            and data.get("verified_attention_outputs", 0) == (count * work["layers"] if check else 0),
            "mismatched completions or output verification")
    require(all(DIGEST.fullmatch(replay[k]) for k in ("trace_id", "batch_schedule_id")), "invalid trace identity")
    timings = data["residency_timings"]
    require(timings["samples"] > 0 and timings["samples"] == data["cache_phases"]["later"]["batch_layers"],
            "missing steady layer observations")
    if arm in ARMS[:2]:
        require(run["backend"] == run["mode"] == "local" and run["local_memory"] == arm, "wrong local backing")
        if arm == "hbm":
            require(data["selected_onload_bytes"] == data["issued_shards"] == data["miss_rows"] == 0
                    and timings["onload_ns"]["p99"] == 0 and data["peak_device_history_bytes"] == p["history_bytes"]
                    and not data["peak_hot_slot_bytes"], "full HBM performed onload or did not fit")
        else:
            if p["pinned_copy"] == "vllm":
                require(data["native_pinned_allocator"] == "allocate_pinned_host_pool"
                        and data["native_pinned_pool_bytes"] == p["history_bytes"]
                        and data["native_pinned_kernel_calls"] > 0 and data["native_pinned_unregisters"] == 1,
                        "framework pinned allocator or kernel missing")
            require(run["local_copy"] == p["pinned_copy"] and data["peak_local_source_bytes"] == p["history_bytes"]
                    and (p["pinned_copy"] != "vllm" or data["native_pinned_kernel"] == "hisparse_gather_compact"),
                    "pinned path mismatch")
    else:
        opts = p["policies"][arm]
        policy = run["host_cache_policy"]
        require(run["backend"] == "datasystem" and run["mode"] == ("required" if arm in read_replay.DIRECT else "staged")
                and run["io_workers"] == opts["io_workers"] and run["host_cache_fill"] == opts["host_cache_fill"]
                and policy["capacity_bytes"] == opts["host_cache_bytes"]
                and policy["admission_hits"] == opts["host_cache_admission_hits"] and policy["hint"] == opts["host_cache_hint"]
                and policy["group_lookahead"] == bool(opts["host_cache_bytes"] and opts["host_cache_group_lookahead"]),
                "DataSystem route or policy drift")
        require(data["owner_checked_pages"] == data["owner_only_pages_at_admission"] == data["created_objects"] > 0
                and data["post_read_checked_pages"] > 0 and data["sdk_current_window_bytes"] == 0,
                "missing owner evidence or outstanding lease")
        cache = data.get("host_cache")
        require(bool(cache) == bool(opts["host_cache_bytes"]), "cache activation differs from plan")
        if cache:
            require(cache["capacity_bytes"] == opts["host_cache_bytes"]
                    and cache["fill_path"] == (opts["host_cache_fill"] or "copy")
                    and cache["reuse_window_bytes"] == opts["reuse_window_bytes"]
                    and cache["fill_workers"] == opts["fill_workers"] and cache["fill_cq_mode"] == opts["fill_cq_mode"]
                    and not any(cache[k] for k in ("active_leases", "pipeline_pending", "pipeline_failures",
                                                  "pending_prefetch", "prefetch_failures", "quarantined_bytes")),
                    "cache mismatch or unsuccessful drain")
            if opts["host_cache_fill"] == "dualreg":
                from .staged_fill_probe import validate_counters
                validate_counters(cache, data["sdk"], run["system_page_bytes"], owner_fill=run["owner_fill"])
        require(data.get("publish_layers", 1) == opts["env"].get("HISPARSE_PUBLISH_LAYERS", 1),
                "history publication group differs from plan")
        transfer = data["transfer"]
        read_replay.validate_worker_stats(data["sdk"], opts["env"], data["issued_shards"])
        authority = run.get("read_capabilities", {}).get("read_authority")
        read_replay.validate_client_stats(transfer, authority == "datasystem-client")
        if arm in read_replay.PULL and tuple(p["arms"][-3:]) == read_replay.MATRICES["client"]:
            require(authority == "datasystem-client", "missing DS client READ authority")
        if authority == "datasystem-client":
            require(arm in read_replay.PULL and run["read_capabilities"].get("preauthorize") is True,
                    "client READ requires admission and a dedicated READ arm")
        if opts["env"].get("HISPARSE_WORKER_READ"):
            capability = run.get("read_capabilities", {})
            require(capability.get("read_authority") == "datasystem-worker"
                    and capability.get("preauthorize") is bool(opts["env"].get("HISPARSE_WORKER_PREPARE"))
                    and capability.get("intervals") == "packed" and not data["consumer_replica_pages_after_read"],
                    "worker READ not negotiated or materialized a complete replica")
        require(transfer.get("read_selected_bytes", 0) == data["selected_onload_bytes"]
                and transfer.get("read_pages", 0) == data["issued_shards"] and not transfer.get("read_rh2d_fallback_pages"),
                "unaccounted payload or fallback")
        require(not any(transfer.get("read_staged_cache_" + k) for k in ("used_bytes", "entries", "retired_entries", "releasing_bytes", "quarantined_bytes")),
                "staged cache not drained after release")
        life = data.get("lifecycle", {})
        require(not life.get("pending_histories") and not life.get("pending_retirements"), "unretired scope")
        if arm == "ds-local":
            require(data["post_read_checked_pages"] == data["consumer_replica_pages_after_read"],
                    "missing sampled local placement")
        if "pull-gpu" in p["arms"] and arm != "ds-local":
            cap = run.get("read_capabilities", {})
            expected = {"staged": "rounds", "required": "owner", "packed": "packed"}.get(arm, "pull")
            require(cap.get("route") == run["mode"] and cap.get("intervals") == expected
                    and cap.get("device") == "cuda" and cap.get("backend") == "datasystem"
                    and cap.get("host_fill") == ("rows" if opts["env"].get("HISPARSE_JOIN_ROW_BYTES") else "none")
                    and not cap.get("durable"), "unexpected decode read protocol")
            if arm not in read_replay.PULL:
                require(not any(k.startswith("pull_") and v for k, v in transfer.items()), "unexpected READ control activity")
        if arm in read_replay.DIRECT:
            direct = transfer.get("read_rh2d_pages", 0)
            require(direct > 0 and direct + transfer.get("read_host_cache_pages", 0)
                    + (transfer.get("read_tail_pages", 0) if growing else 0) == data["issued_shards"],
                    "no confirmed direct read")
            rails = data.get("rail_profile", {})
            if data.get("configured_rail_count"):
                require(len(rails) == data["configured_rail_count"] and all(
                        not rail.get("cq_errors") and rail.get("posted_bytes", 0) == rail.get("completed_bytes", 0)
                        and rail.get("posted_wrs", 0) == rail.get("completed_wrs", 0) for rail in rails.values())
                        and sum(rail.get("completed_bytes", 0) for rail in rails.values())
                        == transfer["read_rh2d_selected_bytes"], "inconsistent WR, CQ or rail bytes")
            if not opts["host_cache_bytes"]:
                require(not data["consumer_replica_pages_after_read"] and not data["sdk"].get("materializations"),
                        "required created an A replica")
        else:
            require(not transfer.get("read_rh2d_pages"), "unexpected RH2D")
    if arm != "hbm":
        require(data["selected_onload_bytes"] == data["miss_rows"] * p["row_bytes"]
                and timings["shadow_miss_rows"] == data["cache_phases"]["later"]["hbm_miss_rows"],
                "miss payload accounting mismatch")
    samples = request_latency_samples(replay["per_request"], work)
    gaps = [b-a for r in replay["per_request"] for a, b in zip(r["token_ms"][warm:], r["token_ms"][warm+1:])]
    result = dict(samples=timings["samples"], steady_itl_samples=len(gaps), tokens_per_s=count / replay["wall_s"],
                  cpu_ms_per_token=run["replay_cpu"]["process_ns"] / count / 1e6,
                  peak_device_bytes=run["cuda_peak_allocated_bytes"], peak_rss_bytes=run["process_maxrss_bytes"],
                  selected_bytes=data["selected_onload_bytes"])
    result.update(_decode_metrics(replay, warm, work["layers"], timings["samples"]))
    result.update({k: data.get(k, 0) for k in counters.RUN})
    if "pull-gpu" in p["arms"]:
        for name in ("batches", "gather_calls", "h2d_calls", "h2d_bytes", "pack_ns", "submit_ns",
                     "scratch_bytes", "device_scratch_bytes"):
            result["batch_index_" + name] = data.get("batch_index_" + name, 0)
    if arm in DS_ARMS:
        result.update(counters.metrics(data, opts["env"]))
        if opts["env"].get("HISPARSE_WORKER_READ"):
            result.update({k: data["sdk"].get(k, 0) for k in (
                "worker_read_confirmed", "worker_read_prepared_keys", "worker_read_prepare_ns",
                "worker_read_data_bytes", "worker_read_ranges", "worker_read_released_keys",
                "worker_read_releases", "worker_read_peak_bytes", "worker_read_evictions")})
        result.update(read_replay.target_evidence(run, arm, opts["env"]))
        result.update(fusion_policy.audit(data, opts["env"]))
        if arm in read_replay.PULL:
            require(run.get("read_capacity") == p["read_capacity"], "READ capacity plan drift")
            result.update(read_replay.pull_metrics(data, arm, opts["env"]))
        key = "owner_sparse_pages" if arm == "required" else "read_sparse_pages"
        later = data["cache_phases"]["later"]
        result["sparse_steady_pages"] = later.get(key, 0)
        phase_keys = counters.OWNER_PHASE if arm == "required" else counters.STAGED_PHASE
        for field in phase_keys:
            value = later.get(field, 0)
            require(0 <= value <= result.get(field, 0), "invalid steady cache counters")
            result["steady_" + field] = value
        prefix = "owner_lease_" if arm == "required" else "read_staged_cache_"
        batches, full = later.get(prefix + "batches", 0), later.get(prefix + "full_hit_batches", 0)
        require(full <= min(batches, later.get(prefix + "hits", 0)), "invalid steady fully cached batch count")
        if arm == "required" and result.get("owner_lease_batches"):
            require(batches == later.get("device_gather_calls", 0)
                    and later.get("device_gather_objects", 0) == later.get("read_rh2d_pages", 0),
                    "incomplete steady owner lease coverage")
        if arm == "required":
            require_handles = opts["env"].get("HISPARSE_REQUIRE_OWNER_HANDLES")
            if require_handles:
                require(later.get("device_gather_objects", 0) == later.get("read_rh2d_pages", 0),
                        "incomplete steady owner handle coverage")
            counters.check_owner_handles(later, require_handles and later.get("read_rh2d_pages", 0) > 0)
        if batches:
            cold = ("owner_read_groups", "owner_native_calls", "owner_native_keys", "owner_materialized_bytes") \
                if arm == "required" else ("read_staged_cache_misses",)
            require((full == batches) == (not any(later.get(k) for k in cold)), "invalid steady cold reads")
        result["steady_all_hot"] = int(0 < batches == full)
        require(0 <= result["sparse_steady_pages"] <= result.get(key, 0), "invalid steady sparse count")
    if growing:
        result["decode_writeback_ms_per_token"] = data["decode_writeback_ns"] / count / 1e6
        require(timings["writeback_boundary_samples"] + timings["writeback_partial_samples"] == timings["samples"],
                "missing writeback phase observations")
        for group in ("writeback_partial", "writeback_boundary"):
            n = result[group + "_samples"] = timings[group + "_samples"]
            if n:
                q = timings[group + "_ns"]
                require(0 <= q["p50"] <= q["p95"] <= q["p99"], "invalid writeback distribution")
                for name in ("p50", "p95", "p99"):
                    if name != "p99" or n >= 256:
                        result[f"{group}_{name}_ms"] = q[name] / 1e6
        if arm in DS_ARMS:
            for key in ("decode_commits", "decode_tail_updates", "decode_committed_bytes",
                        "decode_unsealed_bytes", "decode_unsealed_shards"):
                result[key] = data.get(key, 0)
            result["decode_object_bytes_per_input_byte"] = result["decode_committed_bytes"] / data["decode_written_bytes"]
            result["decode_base_read_bytes"] = data["transfer"].get("write_base_read_bytes", 0)
            for key in ("write_metadata_ns", "write_owner_ns", "write_checksum_ns"):
                if "decode_" + key in data:
                    result["decode_" + key[:-2] + "ms"] = data["decode_" + key] / 1e6
                    result["history_" + key[:-2] + "ms"] = (data["sdk"][key] - data["decode_" + key]) / 1e6
    if arm in DS_ARMS:
        result.update(step_policy.audit(data, p["policies"][arm]["env"], args, replay, verify=check))
    if run.get("session_wall_ns"):
        result["tokens_per_s_with_teardown"] = count * 1e9 / run["session_wall_ns"]
    for key in (("onload", "attention", "layer", "writeback") if growing else ("onload", "attention", "layer")):
        q = timings[key + "_ns"]
        require(0 <= q["p50"] <= q["p95"] <= q["p99"], "invalid stage distribution")
        for name in ("p50", "p95", "p99"):
            result[f"{key}_{name}_ms"] = q[name] / 1e6
    for metric, values in (("steady_itl", gaps), ("ttft_proxy", samples["ttft_proxy_ms"]), ("tpot", samples["tpot_ms"])):
        q = _quantiles(values)
        for name in ("p50", "p95", "p99"):
            if name != "p99" or len(values) >= 256:
                result[f"{metric}_{name}_ms"] = q[name]
    if run.get("replay_gc"):
        gc = run["replay_gc"]
        require(not gc["trace"] or p["diagnostic"], "GC tracing requires a diagnostic replay")
        result.update(gc_setup_ns=gc["setup_ns"], gc_restore_ns=gc["restore_ns"], gc_policy=gc["policy"])
    require(all(math.isfinite(x) and x >= 0 for x in result.values()), "invalid timing")
    return result


def compare(directory):
    p = json.loads((directory / "plan.json").read_bytes())
    expected = plan(system_interval_ms=p.get("system_interval_ms", 0),
                    **{k: p[k] for k in ("case", "arms", "workload", "policies", "pinned_copy", "diagnostic", "rounds")})
    expected["trial_id"] = p["trial_id"]
    require(re.fullmatch("[0-9a-f]{32}", p["trial_id"]), "invalid trial id")
    require(p == expected, "unexpected plan or job order")
    rows = {a: [] for a in p["arms"]}
    shared, payload, sdk, seen, identities = set(), set(), set(), set(), {}
    for phase, arm in p["jobs"]:
        name = f"{phase}-{arm}"
        run = json.loads((directory / (name + ".json")).read_bytes())
        require(run["capture_id"] == _hash([p, name]) and run["run_id"] not in seen, "reused or foreign capture")
        seen.add(run["run_id"])
        metrics = validate(run, p, phase, arm)
        proof, r, d = run["provenance"], run["replay"], run["data"]
        shared.add((r["trace_id"], r["batch_schedule_id"], proof["residency_environment_id"],
                    tuple(sorted(k for k in metrics if k.startswith(("steady_", "decode_active_"))
                                 and k not in counters.STEADY_CACHE)),
                    metrics.get("steady_active_tokens"), metrics.get("steady_batch_samples"), metrics.get("steady_batch_tokens"),
                    run["gpu"], run["torch"], _hash(run["source_layouts"]), metrics["samples"], d["residency_timings"]["shadow_miss_rows"]))
        if arm != "hbm":
            payload.add((d["miss_rows"], d["selected_onload_bytes"]))
        if arm in DS_ARMS:
            sdk.add((proof["software_id"], run["window_bytes"]))
        require(identities.setdefault(arm, proof) == proof and len(shared) == 1 and len(payload) <= 1
                and len(sdk) <= 1, "trace, schedule, payload, software, deployment or policy drift")
        if p["diagnostic"]:
            from .replay_diagnose import diagnose
            with (directory / (name + ".jsonl")).open() as trace:
                diagnose(run, map(json.loads, trace))
            if p.get("system_interval_ms"):
                from .field_archive import system_rows
                job = dict(layers=sum(r["batches_by_size"].values()) * run["workload"]["layers"],
                           expected_interval_ms=p["system_interval_ms"])
                system_rows(directory / (name + ".system.jsonl"), job, run, lambda *_: None)
        if phase != "check":
            rows[arm].append(metrics)
    medians = {}
    for arm, trials in rows.items():
        optional = {k for r in trials for k in r if k.startswith(("row_", "pull_fill_", "pull_joined_", "append_"))}
        for r in trials:
            for k in optional:
                r.setdefault(k, 0)
        medians[arm] = {k: median(r[k] for r in trials) for k in trials[0]}
    deltas = {}
    for i, a in enumerate(ALL_ARMS):
        for b in ALL_ARMS[i+1:]:
            if a not in rows or b not in rows:
                continue
            pair = {}
            for metric in ("onload_p99_ms", "layer_p99_ms", "writeback_p99_ms", "steady_itl_p99_ms", "cpu_ms_per_token", "tokens_per_s",
                           "decode_active_tokens_per_s", "decode_active_cpu_ms_per_token", "steady_active_tokens_per_s",
                           "steady_active_cpu_ms_per_token", "steady_batch_tokens_per_s", "steady_batch_p99_ms"):
                if p["case"] == "screen":
                    metric = metric.replace("p99", "p50")
                if metric not in medians[a]:
                    continue
                changes = [y[metric] - x[metric] for x, y in zip(rows[a], rows[b])]
                base = medians[a][metric]
                pair[metric] = dict(deltas=changes, median=median(changes),
                                    relative_pct=100 * median(changes) / base if base else None)
            deltas[f"{a}->{b}"] = pair
    notes = ["Physical transport and per-port attribution require independent site counters."]
    if any(row.get("steady_all_hot") for group in rows.values() for row in group):
        notes.append("All steady lookup batches were cache hits in at least one trial. Verify cold reads separately.")
    if p["workload"].get("decode_writeback"):
        if any(opts["env"].get("HISPARSE_APPEND_MODE") for opts in p["policies"].values()):
            notes.append("Request-private READ/WRITE reservations. Owner seals and DataSystem commits are distinct.")
        elif any(opts["env"].get("HISPARSE_DELTA_LAYERS") for opts in p["policies"].values()):
            notes.append("Growing synthetic KV. Step writes wait for all group receipts and READ grants.")
        else:
            notes.append("Growing history with synthetic new KV. Direct mode reads unpublished private tails locally.")
    if "required" in p["arms"] and not next(iter(shared))[-1]:
        notes.append("No steady misses. Only the warmup can demonstrate the direct path.")
    if any(r.get("attention_deferred_layers") for group in rows.values() for r in group):
        notes.append("Deferred attention completion. Compare complete batches and ITLs only. Layer samples include enqueue and shared drains.")
    if p["diagnostic"]:
        notes.append("Diagnostic capture only. Exclude from performance ranking.")
    if p["rounds"] < 3 or min(m["samples"] for m in medians.values()) < 1000:
        notes.append("Exploratory only. Insufficient steady samples or repeats for a p99 decision.")
    if "pinned" in rows and p["pinned_copy"] != "vllm":
        notes.append("Pinned proxy only. No framework kernel.")
    if p["policies"].get("required", {}).get("host_cache_bytes"):
        notes.append("Hybrid direct miss path. Report separately from pure required.")
    if p["case"] == "screen":
        notes.append("Screening only. Tail percentiles are excluded from the comparison.")
        for row in [*medians.values(), *deltas.values(), *(r for group in rows.values() for r in group)]:
            for key in tuple(row):
                if "p99" in key:
                    del row[key]
    return dict(status="LOGICAL_CHECKS_PASSED", plan_id=_hash(p), notes=notes, medians=medians,
                paired_changes=deltas, trials=rows)


def _resume_inputs(a, p):
    from .replay_evidence import _file_sha, _sealed, _TUNING_VARIABLES, resolve_client_options

    key = a.evidence_key_file.read_bytes()
    require(len(key) >= 32, "invalid site comparison key")
    config = resolve_client_options(json.loads(a.config.read_bytes())) if p["policies"] else None
    root = Path(__file__).resolve().parent
    sources = {str(f): _file_sha(f) for base in (root, root.parent / "hisparse_onload")
               for f in base.glob("*.py") if not f.name.startswith("test_")}
    env = {k: v for k, v in os.environ.items() if k not in TUNABLE and
           (k in _TUNING_VARIABLES or k.startswith(("HISPARSE_", "DS_UB_", "URMA_", "CUDA_", "R9_URMA_"))
            or k in ("PYTHONPATH", "LD_LIBRARY_PATH", "LD_PRELOAD"))}
    libraries = {k: _file_sha(env[k]) for k in ("HISPARSE_OPS_LIBRARY", "R9_URMA_LIB") if env.get(k)}
    affinity = sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None
    return _sealed(key, "resume-inputs-v1", [p, getattr(a, "group", None), a.consumer_id, a.owner_id,
                   str(a.out.resolve()), _file_sha(a.deployment_manifest), config, env, affinity, libraries,
                   sys.executable, sys.version, sources, read_replay.transport_inputs(a, p)])


def _prefix_tag(a, p, inputs, count, peak):
    from .replay_evidence import _file_sha, _sealed

    require(type(count) is int and 0 < count <= len(p["arms"]), "only verification jobs can be resumed")
    require(isinstance(peak, dict) and set(peak) <= set(p["arms"]) and
            all(type(t) in (int, float) and math.isfinite(t) and t >= 0 for t in peak.values()), "invalid cost data")
    files = []
    for i, (phase, arm) in enumerate(p["jobs"]):
        stem = f"{phase}-{arm}"
        suffixes = [".json"]
        if p["diagnostic"]:
            suffixes.append(".jsonl")
        if p.get("system_interval_ms"):
            suffixes.append(".system.jsonl")
        for suffix in suffixes:
            path = a.out / (stem + suffix)
            require(not path.is_symlink() and (path.is_file() if i < count else not path.exists()),
                    "incomplete prefix or unexpected later capture")
            if i < count:
                files.append(_file_sha(path))
    return _sealed(a.evidence_key_file.read_bytes(), "resume-prefix-v1", [inputs, count, peak, files])


def _jobs(a, p, budget):
    from .field_archive import strict_json

    marker = a.out / ".resume.json"
    plan_file = a.out / "plan.json"
    done, inputs = 0, None
    if getattr(a, "resume", False):
        saved = strict_json(plan_file.read_bytes())
        p["trial_id"] = saved["trial_id"]
        require(_hash(saved) == _hash(p), "resumed plan differs from the original trial")
        require(marker.is_file() and not marker.is_symlink() and marker.stat().st_size < 4096,
                "missing or invalid verification checkpoint")
        state = strict_json(marker.read_bytes())
        done = state["completed"]
        inputs = _resume_inputs(a, p)
        expected = _prefix_tag(a, p, inputs, done, state["peak"])
        require(hmac.compare_digest(expected, state["tag"]), "resume inputs or captures changed")
        for phase, arm in p["jobs"][:done]:
            stem = f"{phase}-{arm}"
            run = strict_json((a.out / (stem + ".json")).read_bytes())
            require(run["capture_id"] == _hash([p, stem]), "foreign capture")
            validate(run, p, phase, arm)
        budget.peak.update(state["peak"])
        marker.unlink()
        print(f"Revalidated {done} completed jobs, resuming the same trial", file=sys.stderr, flush=True)
    else:
        a.out.mkdir(mode=0o700, parents=True, exist_ok=False)
        plan_file.write_text(json.dumps(p, allow_nan=False) + "\n")
    for i, (phase, arm) in enumerate(p["jobs"][done:], done):
        try:
            with budget.job(arm):
                if inputs is None and budget.limit is not None:
                    inputs = _resume_inputs(a, p)
                yield phase, arm
        except Deferred as exc:
            if 0 < i <= len(p["arms"]):
                require(inputs == _resume_inputs(a, p), "site inputs changed during capture")
                state = dict(completed=i, peak=budget.peak, tag=_prefix_tag(a, p, inputs, i, budget.peak))
                with marker.open("x") as stream:
                    json.dump(state, stream, allow_nan=False)
                exc.args[0].update(resumable=True, completed_total=i)
            raise


def run(a, p):
    read_replay.transport_inputs(a, p)
    require(p["diagnostic"] or not any(os.getenv(key) == "1" for key in
            ("HISPARSE_REPLAY_GC_TRACE", "HISPARSE_READ_TIMING")), "GC and READ timing need --diagnostic")
    if p["policies"]:
        require(a.config and a.consumer_id and a.owner_id and a.consumer_id != a.owner_id,
                "provide the private config and distinct A/B worker IDs")
    require(a.deployment_manifest and a.evidence_key_file, "provide site evidence")
    budget = Budget(getattr(a, "budget_seconds", None), getattr(a, "deadline_unix", None))
    for phase, arm in _jobs(a, p, budget):
        name = f"{phase}-{arm}"
        output = a.out / (name + ".json")
        cmd = [sys.executable, "-m", "onload_tests.replay", *flags(p, phase, arm), "--output", output,
               "--deployment-manifest", a.deployment_manifest, "--evidence-key-file", a.evidence_key_file]
        if arm in p["policies"]:
            owner = a.consumer_id if arm == "ds-local" else a.owner_id
            cmd += ["--config", a.config, "--consumer-id", a.consumer_id, "--owner-id", owner]
            if arm in read_replay.PULL:
                cmd += ["--read-config", getattr(a, arm.replace("-", "_") + "_config")]
            if getattr(a, "gpu_target_factory", None) and p["policies"][arm]["env"].get("HISPARSE_REPLAY_GPU_POOL"):
                cmd += ["--gpu-target-factory", a.gpu_target_factory]
        if p["diagnostic"]:
            cmd += ["--layer-trace", a.out / (name + ".jsonl")]
        env = {k: v for k, v in os.environ.items() if k not in TUNABLE}
        env.update({k: str(v) for k, v in p["policies"].get(arm, {}).get("env", {}).items()})
        env["HISPARSE_CAPTURE_ID"] = _hash([p, name])
        print("Executing", name, file=sys.stderr, flush=True)
        if p.get("system_interval_ms"):
            from .system_observe import run_with_observer
            status = run_with_observer(cmd, env, a.out / (name + ".jsonl"), a.out / (name + ".system.jsonl"),
                                       p["system_interval_ms"])
        else:
            status = subprocess.run(cmd, env=env, stdout=subprocess.DEVNULL).returncode
        require(status == 0, f"{name} failed on site, excluded from comparison")
        validate(json.loads(output.read_bytes()), p, phase, arm)
    return compare(a.out)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan", "run", "compare"))
    budget_args(parser)
    parser.add_argument("--resume", action="store_true", help="reuse signed verification jobs after exit 75, before any timing jobs")
    parser.add_argument("--arms", default=",".join(ARMS))
    parser.add_argument("--case", choices=CASES, default="origin")
    parser.add_argument("--pinned-copy", choices=("vllm", "spans", "packed"), default="vllm")
    parser.add_argument("--rounds", type=int, choices=(1, 3, 5), default=3)
    parser.add_argument("--diagnostic", action="store_true")
    for k in ("config", "workload", "policies", "deployment-manifest", "evidence-key-file", "out"):
        parser.add_argument("--" + k, type=Path)
    parser.add_argument("--consumer-id")
    read_replay.run_args(parser)
    parser.add_argument("--owner-id")
    parser.add_argument("--system-interval-ms", type=int, default=0)
    a = parser.parse_args(argv)
    try:
        require(not a.resume or a.command == "run", "--resume is for run only")
        require(a.command != "compare" or not a.system_interval_ms, "compare uses the recorded sampling interval")
        require(a.command == "plan" or a.out, "specify --out")
        if a.command == "compare":
            result = compare(a.out)
        else:
            p = plan(a.case, a.arms.split(","), json.loads(a.workload.read_bytes()) if a.workload else {},
                     json.loads(a.policies.read_bytes()) if a.policies else {}, a.pinned_copy, a.diagnostic, a.rounds,
                     a.system_interval_ms)
            if a.command == "run":
                p["trial_id"] = uuid4().hex
                result = run(a, p)
            else:
                result = p
        print(json.dumps(result, ensure_ascii=False, allow_nan=False))
    except Deferred as exc:
        return exc.report()
    except (OSError, ValueError, KeyError, TypeError, ZeroDivisionError) as exc:
        print(f"Comparison rejected ({type(exc).__name__}): {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
