"""Plan, run and audit interleaved residency trials on the private test hosts."""
import argparse
from dataclasses import asdict
import hashlib
import json
import math
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import sys
from uuid import uuid4

from .replay_workload import ReplaySpec, _quantiles, request_latency_samples

ARMS = ("hbm", "pinned", "ds-local", "staged", "required")
COMMON = dict(requests=32, steps=80, layers=4, context_rows=512, page_rows=16, heads=2, head_dim=32,
              topk=8, hot_rows=16, layout="linear", dtype="float16", pattern="hotspot", hotspot_fraction=0.9,
              cache_warmup_steps=8, seed=2026, max_active=4, batch_size=4)
CASES = dict(origin={}, split=dict(layout="split-kv"),
             smoke=dict(requests=4, steps=6, layers=2, context_rows=64, batch_size=2, max_active=2,
                        cache_warmup_steps=1),
             capacity=dict(requests=8, steps=12, layers=40, context_rows=65536, page_rows=256, heads=8,
                           head_dim=128, hot_rows=64, topk=16, cache_warmup_steps=2))
TUNABLE = ("HISPARSE_PUBLISH_WORKERS", "HISPARSE_CLOSE_BATCH_SIZE", "HISPARSE_ASYNC_CLOSE_DEPTH",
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


def plan(case="origin", arms=ARMS, workload=None, policies=None, pinned_copy="vllm", diagnostic=False, rounds=3):
    arms = list(arms)
    require(arms and len(arms) == len(set(arms)) and set(arms) <= set(ARMS), "invalid residency arms")
    require(rounds in (1, 3, 5) and pinned_copy in ("vllm", "packed", "spans"), "invalid protocol")
    policies, workload = policies or {}, workload or {}
    require(set(workload) <= set(COMMON) | {"miss_count", "locality_rows", "repeats"}, "invalid workload fields")
    require(set(policies) <= set(ARMS[2:]), "tune only DataSystem arms")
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
    active = min(work.requests, args["max_active"])
    tuning = {}
    for arm in arms:
        if arm not in ARMS[2:]:
            continue
        opts = {**DEFAULTS, **policies.get(arm, {})}
        require(opts.keys() == DEFAULTS.keys(), "unexpected policy field")
        env = opts["env"]
        require(isinstance(env, dict) and env.keys() <= set(TUNABLE) and
                all(type(v) is int and v >= 0 for v in env.values()), "invalid tuning environment")
        require(env.get("HISPARSE_DIRECT_DEPTH", 1) in (1, 2, 4, 8), "unsupported direct depth")
        if env.get("HISPARSE_DIRECT_DEPTH", 1) > 1:
            require(arm == "required" and not opts["host_cache_bytes"] and env.get("HISPARSE_DIRECT_CONCURRENT") == 1,
                    "concurrent RH2D requires confirmed CQ isolation and no host cache")
        require(all(env.get(k, 0) in (0, 1) for k in TUNABLE if k not in (
            "HISPARSE_PUBLISH_WORKERS", "HISPARSE_CLOSE_BATCH_SIZE", "HISPARSE_DIRECT_DEPTH",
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
    jobs = [["check", a] for a in arms]
    for i in range(rounds):
        order = arms if i == 0 else arms[::-1] if i == 1 else arms[i-1:] + arms[:i-1]
        jobs.extend([[f"r{i+1}", a] for a in order])
    return dict(schema=1, case=case, arms=arms, workload=args, policies=tuning, pinned_copy=pinned_copy,
                diagnostic=diagnostic, rounds=rounds, jobs=jobs, row_bytes=width, request_kv_bytes=size,
                history_bytes=active * size, hot_bytes=active * work.layers * work.hot_rows * width)


def flags(p, phase, arm):
    values = dict(p["workload"], residency_arm=arm, device="cuda", verify=phase == "check")
    if arm == "pinned":
        values.update(local_memory="pinned", local_copy=p["pinned_copy"])
    if arm in p["policies"]:
        values.update(backend="datasystem", mode="required" if arm == "required" else "staged")
        values.update({k: v for k, v in p["policies"][arm].items() if k != "env"})
        if p["diagnostic"]:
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
        require(run["backend"] == "datasystem" and run["mode"] == ("required" if arm == "required" else "staged")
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
        transfer = data["transfer"]
        require(transfer.get("read_selected_bytes", 0) == data["selected_onload_bytes"]
                and transfer.get("read_pages", 0) == data["issued_shards"] and not transfer.get("read_rh2d_fallback_pages"),
                "unaccounted payload or fallback")
        life = data.get("lifecycle", {})
        require(not life.get("pending_histories") and not life.get("pending_retirements"), "unretired scope")
        if arm == "ds-local":
            require(data["post_read_checked_pages"] == data["consumer_replica_pages_after_read"],
                    "missing sampled local placement")
        if arm == "required":
            direct = transfer.get("read_rh2d_pages", 0)
            require(direct > 0 and direct + transfer.get("read_host_cache_pages", 0) == data["issued_shards"],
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
    if run.get("session_wall_ns"):
        result["tokens_per_s_with_teardown"] = count * 1e9 / run["session_wall_ns"]
    for key in ("onload", "attention", "layer"):
        q = timings[key + "_ns"]
        require(0 <= q["p50"] <= q["p95"] <= q["p99"], "invalid stage distribution")
        for name in ("p50", "p95", "p99"):
            result[f"{key}_{name}_ms"] = q[name] / 1e6
    for metric, values in (("steady_itl", gaps), ("ttft_proxy", samples["ttft_proxy_ms"]), ("tpot", samples["tpot_ms"])):
        q = _quantiles(values)
        for name in ("p50", "p95", "p99"):
            if name != "p99" or len(values) >= 256:
                result[f"{metric}_{name}_ms"] = q[name]
    require(all(math.isfinite(x) and x >= 0 for x in result.values()), "invalid timing")
    return result


def compare(directory):
    p = json.loads((directory / "plan.json").read_bytes())
    expected = plan(**{k: p[k] for k in ("case", "arms", "workload", "policies", "pinned_copy", "diagnostic", "rounds")})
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
                    run["gpu"], run["torch"], _hash(run["source_layouts"]), metrics["samples"], d["residency_timings"]["shadow_miss_rows"]))
        if arm != "hbm":
            payload.add((d["miss_rows"], d["selected_onload_bytes"]))
        if arm in ARMS[2:]:
            sdk.add((proof["software_id"], run["window_bytes"]))
        require(identities.setdefault(arm, proof) == proof and len(shared) == 1 and len(payload) <= 1
                and len(sdk) <= 1, "trace, schedule, payload, software, deployment or policy drift")
        if p["diagnostic"]:
            from .replay_diagnose import diagnose
            with (directory / (name + ".jsonl")).open() as trace:
                diagnose(run, map(json.loads, trace))
        if phase != "check":
            rows[arm].append(metrics)
    medians = {arm: {k: median(r[k] for r in trials) for k in trials[0]} for arm, trials in rows.items()}
    deltas = {}
    for i, a in enumerate(ARMS):
        for b in ARMS[i+1:]:
            if a not in rows or b not in rows:
                continue
            pair = {}
            for metric in ("onload_p99_ms", "layer_p99_ms", "steady_itl_p99_ms", "cpu_ms_per_token", "tokens_per_s"):
                if metric not in medians[a]:
                    continue
                changes = [y[metric] - x[metric] for x, y in zip(rows[a], rows[b])]
                base = medians[a][metric]
                pair[metric] = dict(deltas=changes, median=median(changes),
                                    relative_pct=100 * median(changes) / base if base else None)
            deltas[f"{a}->{b}"] = pair
    notes = ["Physical transport and per-port attribution require independent site counters."]
    if "required" in p["arms"] and not next(iter(shared))[-1]:
        notes.append("No steady misses. Only the warmup can demonstrate the direct path.")
    if p["diagnostic"]:
        notes.append("Diagnostic capture only. Exclude from performance ranking.")
    if p["rounds"] < 3 or min(m["samples"] for m in medians.values()) < 1000:
        notes.append("Exploratory only. Insufficient steady samples or repeats for a p99 decision.")
    if "pinned" in rows and p["pinned_copy"] != "vllm":
        notes.append("Pinned proxy only. No framework kernel.")
    if p["policies"].get("required", {}).get("host_cache_bytes"):
        notes.append("Hybrid direct miss path. Report separately from pure required.")
    return dict(status="LOGICAL_CHECKS_PASSED", plan_id=_hash(p), notes=notes, medians=medians,
                paired_changes=deltas, trials=rows)


def run(a, p):
    if p["policies"]:
        require(a.config and a.consumer_id and a.owner_id and a.consumer_id != a.owner_id,
                "provide the private config and distinct A/B worker IDs")
    require(a.deployment_manifest and a.evidence_key_file, "provide site evidence")
    a.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    (a.out / "plan.json").write_text(json.dumps(p, allow_nan=False) + "\n")
    for phase, arm in p["jobs"]:
        name = f"{phase}-{arm}"
        output = a.out / (name + ".json")
        cmd = [sys.executable, "-m", "onload_tests.replay", *flags(p, phase, arm), "--output", output,
               "--deployment-manifest", a.deployment_manifest, "--evidence-key-file", a.evidence_key_file]
        if arm in p["policies"]:
            owner = a.consumer_id if arm == "ds-local" else a.owner_id
            cmd += ["--config", a.config, "--consumer-id", a.consumer_id, "--owner-id", owner]
        if p["diagnostic"]:
            cmd += ["--layer-trace", a.out / (name + ".jsonl")]
        env = {k: v for k, v in os.environ.items() if k not in TUNABLE}
        env.update({k: str(v) for k, v in p["policies"].get(arm, {}).get("env", {}).items()})
        env["HISPARSE_CAPTURE_ID"] = _hash([p, name])
        print("Executing", name, file=sys.stderr, flush=True)
        status = subprocess.run(cmd, env=env, stdout=subprocess.DEVNULL).returncode
        require(status == 0, f"{name} failed on site, excluded from comparison")
        validate(json.loads(output.read_bytes()), p, phase, arm)
    return compare(a.out)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan", "run", "compare"))
    parser.add_argument("--arms", default=",".join(ARMS))
    parser.add_argument("--case", choices=CASES, default="origin")
    parser.add_argument("--pinned-copy", choices=("vllm", "spans", "packed"), default="vllm")
    parser.add_argument("--rounds", type=int, choices=(1, 3, 5), default=3)
    parser.add_argument("--diagnostic", action="store_true")
    for k in ("config", "workload", "policies", "deployment-manifest", "evidence-key-file", "out"):
        parser.add_argument("--" + k, type=Path)
    parser.add_argument("--consumer-id")
    parser.add_argument("--owner-id")
    a = parser.parse_args(argv)
    try:
        require(a.command == "plan" or a.out, "specify --out")
        if a.command == "compare":
            result = compare(a.out)
        else:
            p = plan(a.case, a.arms.split(","), json.loads(a.workload.read_bytes()) if a.workload else {},
                     json.loads(a.policies.read_bytes()) if a.policies else {}, a.pinned_copy, a.diagnostic, a.rounds)
            if a.command == "run":
                p["trial_id"] = uuid4().hex
                result = run(a, p)
            else:
                result = p
        print(json.dumps(result, ensure_ascii=False, allow_nan=False))
    except (OSError, ValueError, KeyError, TypeError, ZeroDivisionError) as exc:
        print(f"Comparison rejected ({type(exc).__name__}): {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
