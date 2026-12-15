"""Measure conditional host KV hits and their latency benefit on the same decode trace."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
from statistics import median
import sys

from . import capacity_campaign, field_campaign, fill_cpu, replay_pressure, route_compare, staged_fill_probe, worker_cache_rates
from .replay_workload import ReplaySpec, miss_batch_layer_latency, request_latency_samples, _quantiles


PHASES = ("check", "r1", "r2", "r3")
POLICIES = ("off", "demand", "group", "next-layer")


def digest(path):
    with path.open("rb") as stream:
        h = hashlib.sha256()
        while data := stream.read(1024 * 1024):
            h.update(data)
    return h.hexdigest()


def plan(a):
    if (min(a.cache_bytes, a.admission_hits, a.io_workers, a.batch_size, a.max_active, a.heads, a.head_dim, a.page_rows) < 1
            or not 0 < a.warmup_steps < a.steps or a.layers < 2 or (a.pattern == "recorded") != bool(a.row_trace)):
        raise ValueError("expected positive sizes, >=2 layers, an interior warmup boundary and a trace only for recorded")
    workload = {k: getattr(a, k) for k in ("requests", "steps", "layers", "context_rows", "topk", "hot_rows",
                "pattern", "locality_rows", "hotspot_fraction", "miss_count", "repeats", "arrival_interval_ms", "seed")}
    ReplaySpec(**workload)
    replay = {**workload, **{k: getattr(a, k) for k in ("batch_size", "io_workers", "max_active", "page_rows", "heads",
                       "head_dim", "dtype", "layout")}, "cache_warmup_steps": a.warmup_steps}
    row_bytes = 2 * a.heads * a.head_dim * (4 if a.dtype == "float32" else 2)
    object_bytes = a.page_rows * (row_bytes + 64 * (a.layout == "padded")) // (2 if a.layout == "split-kv" else 1)
    if a.cache_bytes < object_bytes:
        raise ValueError("cache cannot hold one source shard")
    if a.reuse_window_bytes < 0 or (a.reuse_window_bytes and a.admission_hits < 2):
        raise ValueError("reuse window requires at least two admission hits")
    if (a.fill_workers < 1 or (a.fill_workers > 1 and a.fill_cq_mode == "serial")
            or (not a.compare_fill and (a.fill_workers != 1 or a.fill_cq_mode != "serial"))):
        raise ValueError("set --compare-fill and confirm CQ ownership for parallel dualreg")
    routes = ["staged", "required"] if a.routes == "both" else ["staged"]
    variants = [r + "." + p for p in POLICIES for r in routes]
    if a.compare_fill:
        if a.routes != "staged":
            raise ValueError("--compare-fill requires --routes staged")
        variants = ["staged." + a.compare_fill, "dualreg." + a.compare_fill]
    jobs = [(phase, arm) for phase in (*PHASES, *(("placement",) if a.placement_diagnostic else ()))
            for arm in (list(reversed(variants)) if phase == "r2" else variants)]
    pages = (a.context_rows + a.page_rows - 1) // a.page_rows
    request_bytes = pages * a.layers * object_bytes * (2 if a.layout == "split-kv" else 1)
    active = min(a.max_active, a.requests)
    return dict(status="PLAN", schema=1, compare_fill=a.compare_fill, replay=replay, cache_bytes=a.cache_bytes,
                reuse_window_bytes=a.reuse_window_bytes, fill_workers=a.fill_workers, fill_cq_mode=a.fill_cq_mode, admission_hits=a.admission_hits,
                request_kv_bytes=request_bytes, max_live_history_bytes=request_bytes * active,
                hot_slot_bytes=active * a.layers * a.hot_rows * row_bytes, total_scopes=len(jobs),
                shard_bytes=object_bytes, row_trace_sha256=digest(a.row_trace) if a.row_trace else None,
                variants=variants, jobs=jobs)


def replay_flags(spec, variant, phase):
    route, policy = variant.split(".")
    params = {**spec["replay"], "mode": "staged" if route == "dualreg" else route, "host_cache_bytes": 0 if policy == "off" else spec["cache_bytes"],
              "host_cache_hint": "next-layer" if policy == "next-layer" else "none",
              "host_cache_admission_hits": spec["admission_hits"]}
    if policy != "off" and spec.get("reuse_window_bytes"):
        params["reuse_window_bytes"] = spec["reuse_window_bytes"]
    fill_flags = []
    if spec.get("compare_fill"):
        fill_flags = ["--host-cache-fill", "dualreg" if route == "dualreg" else "copy", "--measure-fill-cpu"]
        if route == "dualreg" and spec.get("fill_cq_mode", "serial") != "serial":
            fill_flags.extend(["--fill-workers", str(spec["fill_workers"]), "--fill-cq-mode", spec["fill_cq_mode"]])
    return fill_flags + [flag for k, value in params.items() if value is not None
            for flag in ("--" + k.replace("_", "-"), str(value))] + [
                "--verify" if phase == "check" else "--no-verify",
                "--host-cache-group-lookahead" if policy in ("group", "next-layer") else "--no-host-cache-group-lookahead"] + (["--sample-worker-placement"] if phase == "placement" else [])


def capture(a):
    spec = json.loads((a.out / "plan.json").read_bytes())
    if [a.phase, a.variant] not in spec["jobs"] or spec["row_trace_sha256"] != (digest(a.row_trace) if a.row_trace else None):
        raise ValueError("unexpected job or row trace for this plan")
    cmd = [sys.executable, "-m", "onload_tests.replay", "--backend", "datasystem", "--device", "cuda",
           "--owner-id", a.owner_id, "--consumer-id", a.consumer_id, "--config", str(a.config),
           "--evidence-key-file", str(a.evidence_key_file), "--deployment-manifest", str(a.deployment_manifest),
           *replay_flags(spec, a.variant, a.phase)]
    if a.row_trace:
        cmd.extend(["--row-trace", str(a.row_trace)])
    dest = a.out / f"{a.phase}-{a.variant}.json"

    def collect():
        if spec.get("compare_fill"):
            if a.site_counters:
                site_before = fill_cpu.site_snapshot(a.site_counters)
            before = fill_cpu.snapshot(a.cgroup, a.a_worker_pid)
        rc = replay_pressure.main(["capture", "--output", str(dest), "--arm", "pool-low", "--environment-id",
                                     a.environment_id, "--cgroup", str(a.cgroup),
                                     *[v for pid in a.a_worker_pid for v in ("--a-worker-pid", str(pid))], "--", *cmd])
        if spec.get("compare_fill") and rc == 0:
            after = fill_cpu.snapshot(a.cgroup, a.a_worker_pid)
            fill_cpu.delta(before, after)
            observation = dict(capture_sha256=digest(dest), before=before, after=after)
            if a.site_counters:
                site_after = fill_cpu.site_snapshot(a.site_counters)
                fill_cpu.site_delta(site_before, site_after)
                observation.update(site_counter_sha256=digest(a.site_counters), site_before=site_before, site_after=site_after)
            dest.with_suffix(".cpu.json").write_text(json.dumps(observation) + "\n")
        return rc

    log = os.environ.get("HS_A_KV_RESOURCE_LOG")
    if a.phase != "placement" or not log:
        return collect()
    timeout = float(os.environ.get("HS_OC_SAMPLE_TIMEOUT_S", "90"))
    rc, report = worker_cache_rates.observe(Path(log), a.a_worker_pid, timeout, collect)
    if rc == 0:
        dest.with_suffix(".worker.json").write_text(json.dumps(
            dict(capture_sha256=digest(dest), **report), indent=2) + "\n")
    return rc


def ratio(a, b):
    return a / b if b else None


def metrics(run):
    data, replay = run["data"], run["replay"]
    transfer, cache, sdk = data["transfer"], data["host_cache"] or {}, data["sdk"]
    shards, useful = data["issued_shards"], data["selected_onload_bytes"]
    hits, hit_bytes = transfer.get("host_cache_hit_pages", 0), transfer.get("host_cache_hit_selected_bytes", 0)
    local_pages, local_bytes = transfer.get("read_host_cache_pages", 0), transfer.get("read_host_cache_selected_bytes", 0)
    direct_pages = transfer.get("read_rh2d_pages", 0)
    direct_bytes = transfer.get("read_rh2d_selected_bytes", 0)
    if run["mode"] == "required" and direct_bytes + local_bytes != useful:
        raise ValueError("visible direct bytes and cached delivery do not account for sparse demand")
    if not (0 <= hits <= local_pages <= shards and 0 <= hit_bytes <= local_bytes <= useful):
        raise ValueError("host hit and delivery totals do not match sparse demands")
    if transfer.get("read_rh2d_fallback_pages", 0) or (run["mode"] == "required" and local_pages + direct_pages != shards):
        raise ValueError("unexpected route fallback or unaccounted direct delivery")
    if (transfer.get("read_pages", 0) != shards or transfer.get("read_selected_bytes", 0) != useful
            or data["sdk_current_window_bytes"] or sdk.get("commits") != data["created_objects"]):
        raise ValueError("incomplete release, source commits, demand objects or selected bytes")
    if run["mode"] == "staged":
        staged = sum(transfer.get("read_" + route + "_pages", 0) for route in ("mapped", "staging", "mixed"))
        if direct_pages or staged + local_pages != shards:
            raise ValueError("staged and host-cache delivery do not account for all CUDA demands")
    if run["mode"] == "required" and sdk.get("materialized_bytes", 0) != cache.get("prefetch_fill_bytes", 0):
        raise ValueError("reader materialization on the direct-cold path is not explained by L2 fills")
    if run["host_cache_policy"]["capacity_bytes"]:
        if (hits + transfer.get("host_cache_miss_pages", 0) != shards
                or hit_bytes + transfer.get("host_cache_miss_selected_bytes", 0) != useful
                or cache["capacity_bytes"] != run["host_cache_policy"]["capacity_bytes"]
                or not 0 <= cache["peak_used_bytes"] <= cache["capacity_bytes"]
                or any(cache[k] for k in ("pending_prefetch", "active_leases", "used_bytes"))):
            raise ValueError("inconsistent bounded host cache accounting")
    elif local_pages or cache or (direct_pages and sdk.get("materialized_bytes", 0)):
        raise ValueError("uncached arm contains cached delivery or materialized direct cold pages")
    phases = data["cache_phases"]
    if (not {"initial", "later"} <= phases.keys()
            or sum(p["shard_demands"] for p in phases.values()) != shards
            or sum(p["selected_bytes"] for p in phases.values()) != useful
            or sum(p.get("read_host_cache_pages", 0) for p in phases.values()) != local_pages):
        raise ValueError("per-phase observations do not account for demand")
    phase_report = {}
    for name, p in phases.items():
        n, q = p["miss_batch_samples"], p["miss_batch_onload_ns"]
        phase_report[name] = dict(batch_layers=p["batch_layers"], miss_batches=n, hbm_miss_rows=p["hbm_miss_rows"],
                                  shard_demands=p["shard_demands"], selected_bytes=p["selected_bytes"],
                                  ready_hits=p.get("host_cache_hit_pages", 0), local_served=p.get("read_host_cache_pages", 0),
                                  ready_hit_rate=ratio(p.get("host_cache_hit_pages", 0), p["shard_demands"]),
                                  ready_byte_hit_rate=ratio(p.get("host_cache_hit_selected_bytes", 0), p["selected_bytes"]),
                                  miss_batch_p50_ms=q["p50"] / 1e6 if n else None,
                                  miss_batch_p99_ms=q["p99"] / 1e6 if n >= 256 else None,
                                  sampled_A_replica_fraction=ratio(p.get("already_on_a_objects", 0), p.get("sampled_demand_objects", 0)))
    miss = miss_batch_layer_latency(data)
    requests = request_latency_samples(replay["per_request"], run["workload"])
    request_times = {}
    for key, samples in requests.items():
        quantiles = _quantiles(samples)
        label = key.removesuffix("_ms")
        request_times[label + "_p50_ms"] = quantiles["p50"]
        request_times[label + "_p99_ms"] = quantiles["p99"] if len(samples) >= 256 else None
    return dict(hbm_hits=data["hot_hit_unique_rows"], hbm_misses=data["miss_rows"], hbm_miss_shards=shards,
                hbm_hit_rate=ratio(data["hot_hit_unique_rows"], data["unique_selected_rows"]),
                peak_gpu_hbm_slot_bytes=data["peak_hot_slot_bytes"],
                host_ready_hits=hits, host_hit_rate=ratio(hits, shards), host_byte_hit_rate=ratio(hit_bytes, useful),
                cache_served_selected_bytes=local_bytes, direct_cold_selected_bytes=direct_bytes,
                host_joined_or_admitted_pages=local_pages - hits, sdk_materialized_bytes=sdk.get("materialized_bytes", 0),
                sdk_host_bytes_per_demand_byte=ratio(sdk.get("materialized_bytes", 0), useful),
                admissions=cache.get("admissions", 0), evictions=cache.get("evictions", 0),
                stale_observations=cache.get("stale_observations", 0), cold_hint_bypasses=cache.get("cold_hint_bypasses", 0),
                admitted_bytes_per_cold_byte=ratio(cache.get("admission_bytes", 0), useful - hit_bytes),
                prefetch_fills=cache.get("prefetch_completed", 0), prefetch_bytes=cache.get("prefetch_fill_bytes", 0),
                useful_prefetch_pages=cache.get("prefetch_useful_hits", 0), useful_prefetch_bytes=cache.get("prefetch_useful_bytes", 0),
                wasted_prefetch_pages=cache.get("prefetch_wasted_pages", 0),
                prefetch_failures=cache.get("prefetch_failures", 0), peak_cached_bytes=cache.get("peak_used_bytes", 0),
                wasted_prefetch_bytes=cache.get("prefetch_wasted_bytes", 0),
                thread_elapsed_ns={k: transfer.get(k, 0) for k in ("host_cache_lookup_ns", "host_cache_pending_lookup_ns", "host_cache_admission_ns",
                                   "host_cache_submit_ns", "host_cache_drain_release_ns", "host_cache_pipeline_wait_ns", "acquire_ns",
                                   "gather_submit_ns", "gather_drain_release_ns")},
                miss_batch_samples=miss["samples"] if miss else 0, miss_batch_p99_ms=miss["p99_ms"] if miss and miss["samples"] >= 256 else None,
                requests=len(requests["tpot_ms"]), inter_token_samples=len(requests["itl_ms"]), **request_times,
                tokens_per_s=replay["tokens_per_s"], phases=phase_report)


def paired_changes(rows, variants):
    rounds = {(r["variant"], r["phase"]): r for r in rows}
    is_fill = any(v.startswith("dualreg.") for v in variants)
    pairs = []
    if is_fill:
        pairs.append(tuple(variants))
    else:
        for v in variants:
            route, policy = v.split(".")
            if policy != "off":
                pairs.append((route + ".off", v))
            if policy == "group":
                pairs.append((route + ".demand", v))
            elif policy == "next-layer":
                pairs.append((route + ".group", v))
            if route == "required":
                pairs.append(("staged." + policy, v))
    results = []
    for left, right in pairs:
        deltas = {}
        for key in ("miss_batch_p99_ms", "tpot_p99_ms", "tpot_p50_ms", "ttft_proxy_p50_ms", "ttft_proxy_p99_ms",
                    "itl_p99_ms", "request_latency_p99_ms", "tokens_per_s",
                    "sdk_materialized_bytes", "prefetch_bytes", "host_hit_rate", "memory_peak_bytes",
                    *(("steady_onload_p99_ms", "steady_itl_p99_ms", "steady_onload_cpu_us_per_layer", "cgroup_cpu_ms_per_token",
                       "worker_cpu_ms_per_token", "replay_cpu_ms_per_token", "cpu_copy_bytes",
                       "registered_fill_bytes", "verified_checksum_ms") if is_fill else ())):
            values = []
            for phase in PHASES[1:]:
                before, after = rounds[left, phase][key], rounds[right, phase][key]
                if before is not None and after is not None:
                    values.append(after - before)
            if len(values) == 3:
                deltas[key] = dict(rounds=values, median=median(values), minimum=min(values), maximum=max(values))
        comparison = dict(left=left, right=right, right_minus_left=deltas)
        if is_fill:
            comparison["matched_fill_work_per_round"] = [
                rounds[left, p]["cpu_copy_bytes"] == rounds[right, p]["registered_fill_bytes"]
                and rounds[left, p]["host_ready_hits"] == rounds[right, p]["host_ready_hits"]
                for p in PHASES[1:]]
        results.append(comparison)
    return results


def compare(directory):
    spec = json.loads((directory / "plan.json").read_bytes())
    campaign = json.loads((directory / "campaign.json").read_bytes())
    if digest(directory / "plan.json") != campaign["plan_sha256"]:
        raise ValueError("capture plan has changed")
    if spec.get("compare_fill"):
        probe = directory / "registered-slot-probe.json"
        proof = json.loads(probe.read_bytes())
        if (campaign.get("probe_sha256") != digest(probe) or proof.get("status") != "VERIFIED"
                or proof.get("pinned_neighbors_verified") != 2 or proof.get("gpu_sentinels_verified") is not True):
            raise ValueError("missing or changed registered-slot H2D hardware gate")
        staged_fill_probe.validate_counters(proof["cache"], proof["sdk"], proof["system_page_bytes"],
                                            owner_fill=proof.get("owner_fill", False))
        if campaign.get("site_counter_sha256"):
            ports = proof["site_counter_deltas"]["ports"]
            if not ports or min(sum(r[k] for r in ports.values()) for k in ("a_rx_bytes", "b_tx_bytes")) < proof["full_page_bytes"]:
                raise ValueError("registered-slot probe lacks matching physical endpoint byte counters")
    gaps, rows, profiles = [], [], {}
    ids, runs, scopes, common = set(), set(), set(), None
    for phase, variant in spec["jobs"]:
        path = directory / f"{phase}-{variant}.json"
        if path.with_suffix(".scope-ok").read_text().strip() != digest(path):
            raise ValueError("worker scope completion receipt differs")
        rec = json.loads(path.read_bytes())
        run = rec["run"]
        if (rec["returncode"] or run["status"] != "OK" or run["backend"] != "datasystem" or run["device"] != "cuda"
                or run["verify"] is not (phase == "check") or run["sample_worker_placement"] is not (phase == "placement")
                or run.get("layer_trace_enabled") or rec["arm"] != "pool-low"
                or not rec["worker_count"] or rec.get("local_client_only")):
            raise ValueError("wrong route, scope or observation level")
        if run["request_kv_bytes"] != spec["request_kv_bytes"]:
            raise ValueError("actual history size differs from plan")
        route, policy = variant.split(".")
        fill_path = ("dualreg" if route == "dualreg" else "copy") if spec.get("compare_fill") else None
        if fill_path:
            route = "staged"
        if fill_path != run.get("host_cache_fill"):
            raise ValueError("cache fill variant differs from replay acknowledgement")
        if fill_path == "dualreg":
            if run.get("owner_fill", False) != proof.get("owner_fill", False):
                raise ValueError("owner fill mode differs from the slot probe")
            actual_cache = run["data"]["host_cache"]
            for field, default in (("fill_workers", 1), ("fill_cq_mode", "serial")):
                if actual_cache.get(field, default) != spec.get(field, default):
                    raise ValueError("registered pipeline differs from the planned fill settings")
        if policy != "off" and run["data"]["host_cache"].get("reuse_window_bytes", 0) != spec.get("reuse_window_bytes", 0):
            raise ValueError("mismatched cache reuse window")
        settings = run["host_cache_policy"]
        if (run["mode"] != route or settings != {"capacity_bytes": 0 if policy == "off" else spec["cache_bytes"],
                "hint": "next-layer" if policy == "next-layer" else "none", "warmup_steps": spec["replay"]["cache_warmup_steps"],
                "admission_hits": spec["admission_hits"], "group_lookahead": policy in ("group", "next-layer")}):
            raise ValueError("actual host cache settings differ from the planned arm")
        for key, value in spec["replay"].items():
            if key != "cache_warmup_steps" and run.get(key, run["shape"].get(key, run["workload"].get(key))) != value:
                raise ValueError("actual workload differs from plan: " + key)
        mint = replay_pressure.capture_gaps(rec) + run["provenance"]["evidence_gaps"]
        for k in ("common_config_id", "placement_id", "software_id", "route_config_id"):
            if not run["provenance"][k]:
                mint.append("missing " + k)
        for seen, value in ((ids, rec["capture_id"]), (runs, run["run_id"]), (scopes, rec["cgroup_inode"])):
            if not value or value in seen:
                raise ValueError("capture, run and cgroup must be independent")
            seen.add(value)
        identity = [run["workload"], run["shape"], run.get("source_layouts"), run["max_active"], run["batch_size"], run["io_workers"],
                    run["gpu"], run["torch"], run["replay"]["trace_id"], run["replay"]["batch_schedule_id"], run["window_bytes"],
                    rec["environment_id"], rec["worker_count"], rec["before"]["limit_bytes"], rec["before"]["high_bytes"],
                    *[run["provenance"][k] for k in ("common_config_id", "placement_id", "software_id")],
                    *[run["data"][k] for k in ("miss_rows", "selected_onload_bytes", "issued_shards", "created_object_bytes", "max_live_requests")]]
        if common is not None and identity != common:
            raise ValueError("deployment, memory budget, actual trace, batch schedule or sparse work changed")
        common = identity
        by_route = run["provenance"]["route_config_id"]
        if profiles.setdefault(route, by_route) != by_route:
            raise ValueError("route configuration changed")
        cap, work, data = run["capacity"], run["workload"], run["data"]
        n = work["requests"] * work["steps"]
        if (cap["completed_requests"] != work["requests"] or cap["generated_tokens"] != n
                or data.get("verified_attention_outputs", 0) != (n * work["layers"] if phase == "check" else 0)
                or cap["owner_only_pages_at_admission"] != data["created_objects"] or not cap["post_read_checked_pages"]):
            raise ValueError("missing workload, placement or correctness evidence")
        if route == "required" and policy == "off" and cap["consumer_replica_pages_after_read"] != 0:
            raise ValueError("A has sampled replicas on the pure required route")
        m = metrics(run)
        if fill_path:
            cpu = json.loads(path.with_suffix(".cpu.json").read_bytes())
            if cpu["capture_sha256"] != digest(path) or cpu["before"]["group_inode"] != rec["cgroup_inode"]:
                raise ValueError("CPU counters belong to a different worker scope")
            m.update(fill_metrics(run, cpu["before"], cpu["after"]))
            if fill_path == "dualreg" and m["fill_workers"] > 1 and (
                    m["pipeline_submitted"] < 2 or m["pipeline_peak_active"] < 2):
                mint.append("parallel demand fills were not observed")
            if cpu.get("site_counter_sha256") != campaign.get("site_counter_sha256"):
                raise ValueError("physical counter sampler differs from campaign")
            if cpu.get("site_counter_sha256"):
                m["site_counter_deltas"] = fill_cpu.site_delta(cpu["site_before"], cpu["site_after"])
                m["b_owner_cpu_ms_per_token"] = m["site_counter_deltas"]["b_owner_cpu_ms"] / cap["generated_tokens"]
                if profiles.setdefault("site_counter_set", cpu["site_before"]["counter_set_id"]) != cpu["site_before"]["counter_set_id"]:
                    raise ValueError("B owner incarnation or physical counter set differs across arms")
            cpu_limit = [cpu["before"][k] for k in ("cpus", "cpu_max", "worker_affinities")]
            if profiles.setdefault("cpu_limit", cpu_limit) != cpu_limit:
                raise ValueError("CPU quota or cpuset differs across fill paths")
        route_compare._check_rails({**data, "selected_onload_bytes": m["direct_cold_selected_bytes"]}, route, mint)
        gaps.extend(mint)
        if phase == "placement" and path.with_suffix(".worker.json").exists():
            worker = json.loads(path.with_suffix(".worker.json").read_bytes())
            if worker["capture_sha256"] != digest(path):
                raise ValueError("worker counter snapshots belong to a different capture")
            m["worker_global_oc_hit_num"] = worker_cache_rates.delta(worker["before"], worker["after"])
        rows.append(dict(phase=phase, variant=variant, memory_peak_bytes=rec["after"]["lifetime_peak_bytes"], **m))
    return dict(status="MATCHED_CACHE_REPLAY" if not gaps else "FUNCTIONAL_ONLY", evidence_gaps=sorted(set(gaps)),
                site_cpu_and_port_counters=bool(campaign.get("site_counter_sha256")), rounds=rows, comparisons=[] if gaps else paired_changes(rows, spec["variants"]))


def fill_metrics(run, before, after):
    c = run["data"]["host_cache"]
    sdk = run["data"]["sdk"]
    if c["fill_path"] != run["host_cache_fill"] or c["quarantined_bytes"] or c["prefetch_failures"]:
        raise ValueError("fill failure, quarantine or wrong path")
    if c["fill_path"] == "dualreg":
        staged_fill_probe.validate_counters(c, sdk, run["system_page_bytes"], owner_fill=run.get("owner_fill", False))
    elif (c["cpu_copy_bytes"] <= 0 or c["registered_fill_bytes"] or c["slab_registrations"]
          or sdk.get("host_cache_registered_bytes", 0)):
        raise ValueError("copy arm did not exercise SDK-to-slab memcpy exclusively")
    later = run["data"]["cache_phases"]["later"]
    ticks = later["batch_layers"]
    count = run["capacity"]["generated_tokens"]
    cpu = fill_cpu.delta(before, after)
    warmup = run["host_cache_policy"]["warmup_steps"]
    steady_itl = [end - start for row in run["replay"]["per_request"]
                  for start, end in zip(row["token_ms"][warmup:], row["token_ms"][warmup + 1:])]
    return dict(scope_cpu=cpu, steady_itl_samples=len(steady_itl),
                steady_itl_p99_ms=_quantiles(steady_itl)["p99"] if len(steady_itl) >= 256 else None,
                cgroup_cpu_ms_per_token=cpu["cgroup_cpu_ms"] / count,
                worker_cpu_ms_per_token=(cpu["worker_system_ms"] + cpu["worker_user_ms"]) / count,
                replay_cpu_ms_per_token=run["replay_cpu"]["process_ns"] / count / 1e6,
                main_thread_cpu_ms_per_token=run["replay_cpu"]["main_thread_ns"] / count / 1e6,
                steady_onload_cpu_us_per_layer=later["process_onload_cpu_ns"] / ticks / 1000,
                steady_main_onload_cpu_us_per_layer=later["main_thread_onload_cpu_ns"] / ticks / 1000,
                steady_onload_p99_ms=(later["miss_batch_onload_ns"]["p99"] / 1e6 if later["miss_batch_samples"] >= 256 else None),
                cpu_copy_bytes=c["cpu_copy_bytes"], registered_fill_bytes=c["registered_fill_bytes"],
                registered_capacity_bytes=c["registered_capacity_bytes"], pinned_backing_bytes=c["backing_allocation_bytes"],
                verified_checksum_ms=(sdk.get("read_checksum_ns", 0) + sdk.get("host_cache_registered_checksum_ns", 0)) / 1e6,
                registered_checksum_ms=sdk.get("host_cache_registered_checksum_ns", 0) / 1e6,
                registered_provider_elapsed_ms=sdk.get("host_cache_registered_fill_ns", 0) / 1e6,
                fill_workers=c.get("fill_workers", 1), pipeline_peak_active=c.get("pipeline_peak_active", 0),
                pipeline_submitted=c.get("pipeline_submitted", 0), pipeline_failures=c.get("pipeline_failures", 0),
                owner_fill=run.get("owner_fill", False), registration=c.get("registration"))


def site_args(a):
    return [v for key in ("config", "owner_id", "consumer_id", "environment_id", "deployment_manifest", "evidence_key_file")
            for v in ("--" + key.replace("_", "-"), str(getattr(a, key)))]


def run(a):
    spec = plan(a)
    if json.loads(a.config.read_text()).get("host_cache"):
        raise ValueError("use the same base DataSystem config without host_cache for all matrix arms")
    identity = field_campaign.conditions(a)
    blocked = capacity_campaign.check_gate(json.loads(a.gate.read_bytes()), a.routes, identity)
    if blocked:
        return dict(status=blocked, reason="live route gate")
    a.out.mkdir(parents=True, mode=0o700, exist_ok=False)
    (a.out / "plan.json").write_text(json.dumps(spec, indent=2) + "\n")
    a.ttft_slo_ms = a.tpot_slo_ms = None
    scope = field_campaign.scope_settings(a)
    metadata = {"gate_condition_id": identity, **scope, "plan_sha256": digest(a.out / "plan.json")}
    if a.site_counters:
        if not a.compare_fill:
            raise ValueError("use the site counter sampler with --compare-fill")
        metadata["site_counter_sha256"] = digest(a.site_counters)
    if a.compare_fill:
        probe = a.out / "registered-slot-probe.json"
        rc = subprocess.run([str(a.scope_runner.resolve()), sys.executable, "-m", "onload_tests.staged_fill_probe",
                             "--config", str(a.config.resolve()), "--owner-id", a.owner_id, "--consumer-id", a.consumer_id,
                             "--output", str(probe.resolve()),
                             *(["--site-counters", str(a.site_counters.resolve())] if a.site_counters else [])],
                            stdout=sys.stderr).returncode
        if rc:
            return dict(status="BLOCKED" if rc == 77 else "FAILED", reason="registered-slot gate", report=str(probe))
        metadata["probe_sha256"] = digest(probe)
    (a.out / "campaign.json").write_text(json.dumps(metadata, indent=2) + "\n")
    for phase, variant in spec["jobs"]:
        cmd = [str(a.scope_runner.resolve()), sys.executable, "-m", "onload_tests.host_cache_matrix", "capture",
               "--out", str(a.out.resolve()), "--phase", phase, "--variant", variant, *site_args(a)]
        if a.row_trace:
            cmd.extend(["--row-trace", str(a.row_trace.resolve())])
        if a.site_counters:
            cmd.extend(["--site-counters", str(a.site_counters.resolve())])
        rc = subprocess.run(cmd, stdout=sys.stderr).returncode
        path = a.out / f"{phase}-{variant}.json"
        if rc:
            return dict(status="FAILED", phase=phase, variant=variant, returncode=rc, capture=str(path))
        if field_campaign.conditions(a) != identity or field_campaign.scope_settings(a) != scope:
            raise ValueError("field conditions changed during the matrix")
        record = json.loads(path.read_bytes())
        gaps = replay_pressure.capture_gaps(record) + record["run"]["provenance"]["evidence_gaps"]
        if gaps:
            return dict(status="FUNCTIONAL_ONLY", capture=str(path), evidence_gaps=gaps)
        metrics(record["run"])
        if a.compare_fill:
            cpu = json.loads(path.with_suffix(".cpu.json").read_bytes())
            fill_metrics(record["run"], cpu["before"], cpu["after"])
        path.with_suffix(".scope-ok").write_text(digest(path))
    result = compare(a.out)
    (a.out / "comparison.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    return dict(status=result["status"], comparison=str(a.out / "comparison.json"), evidence_gaps=result["evidence_gaps"])


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    subs = p.add_subparsers(dest="action", required=True)
    view, collect, cap, diff = [subs.add_parser(k) for k in ("plan", "run", "capture", "compare")]
    for sub in (view, collect):
        sub.add_argument("--pattern", choices=("uniform", "hotspot", "window", "controlled", "recorded"), default="hotspot")
        sub.add_argument("--row-trace", type=Path)
        sub.add_argument("--layout", choices=("linear", "split-kv", "plane-major", "head-major", "padded"), default="split-kv")
        sub.add_argument("--dtype", choices=("float16", "bfloat16", "float32"), default="float16")
        sub.add_argument("--routes", choices=("both", "staged"), default="both")
        sub.add_argument("--compare-fill", choices=("demand", "group", "next-layer"),
                         help="compare SDK-copy and dual-registered admission on staged using one fixed policy")
        sub.add_argument("--reuse-window-bytes", type=int, default=0)
        sub.add_argument("--fill-workers", type=int, default=1)
        sub.add_argument("--fill-cq-mode", choices=("serial", "exclusive", "per_group"), default="serial")
        sub.add_argument("--placement-diagnostic", action="store_true")
        sub.add_argument("--hotspot-fraction", type=float, default=.9)
        sub.add_argument("--locality-rows", type=int)
        sub.add_argument("--miss-count", type=int)
        sub.add_argument("--arrival-interval-ms", type=float, default=0)
        sub.add_argument("--repeats", type=int, default=0)
        for key, num in dict(cache_bytes=262144, admission_hits=2, warmup_steps=8, requests=32, steps=32, layers=4,
                             heads=2, head_dim=32, page_rows=16, context_rows=512, topk=8, hot_rows=16, batch_size=4,
                             max_active=4, io_workers=1, seed=2026).items():
            sub.add_argument("--" + key.replace("_", "-"), type=int, default=num)
    for sub in (collect, cap, diff):
        sub.add_argument("--out", type=Path, required=True)
    for sub in (collect, cap):
        sub.add_argument("--site-counters", type=Path, help="optional executable emitting the physical A/B member counters and B CPU")
        for key in ("config", "deployment-manifest", "evidence-key-file"):
            sub.add_argument("--" + key, type=Path, required=True)
        for key in ("owner-id", "consumer-id", "environment-id"):
            sub.add_argument("--" + key, required=True)
    for key in ("scope-runner", "gate"):
        collect.add_argument("--" + key, required=True, type=Path)
    cap.add_argument("--row-trace", type=Path)
    cap.add_argument("--phase", choices=(*PHASES, "placement"), required=True)
    cap.add_argument("--variant", required=True)
    cap.add_argument("--cgroup", type=Path, required=True)
    cap.add_argument("--a-worker-pid", type=int, action="append", required=True)
    return p


def main(argv=None):
    a = parser().parse_args(argv)
    try:
        if a.action == "capture":
            return capture(a)
        result = plan(a) if a.action == "plan" else compare(a.out) if a.action == "compare" else run(a)
        print(json.dumps(result, allow_nan=False))
        return {"MATCHED_CACHE_REPLAY": 0, "PLAN": 0, "FUNCTIONAL_ONLY": 77, "BLOCKED": 77, "FAILED": 1}[result["status"]]
    except (OSError, ValueError, TypeError, KeyError, RuntimeError) as exc:
        print(json.dumps(dict(status="INVALID", reason=str(exc))), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
