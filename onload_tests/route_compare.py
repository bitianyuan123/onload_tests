"""Pair staged and required GPU replays from the same release and workload."""

import argparse
import json
import math
from pathlib import Path
import sys

from .replay_pressure import capture_gaps
from .replay_workload import _quantiles, miss_batch_layer_latency, request_latency_samples


TIMING_PAIRS = 3
P99_SAMPLES = 256
IDENTITIES = ("software_id", "common_config_id", "placement_id", "environment_id")
_MISSING = object()


def _finite(value):
    return type(value) in (float, int) and math.isfinite(value) and value >= 0


def _check_rails(data, mode, gaps):
    count, rails = data.get("configured_rail_count", 0), data.get("rail_profile", {})
    if mode == "staged":
        if rails:
            raise ValueError("staged replay recorded device rail activity")
        return
    if type(count) is not int or count < 0:
        raise ValueError("invalid configured rail count")
    if not count:
        return
    expected = {f"rail_{i}" for i in range(count)}
    if rails.keys() - expected:
        raise ValueError("unconfigured device rail in replay counters")
    complete = rails.keys() == expected
    if not complete:
        gaps.append("missing configured logical rail counters")
    completed = 0
    for counters in rails.values():
        if not counters:
            continue
        if counters.get("cq_errors", 0):
            raise ValueError("device rail recorded a completion error")
        fields = ("posted_wrs", "posted_sges", "posted_bytes", "completed_wrs", "completed_bytes", "cq_errors")
        if not all(k in counters for k in fields):
            gaps.append("incomplete device rail WR, SGE or completion counters")
            complete = False
            continue
        if (any(type(counters[k]) is not int or counters[k] < 0 for k in fields)
                or counters["posted_wrs"] != counters["completed_wrs"]
                or counters["posted_bytes"] != counters["completed_bytes"]
                or counters["posted_sges"] < counters["posted_wrs"]
                or bool(counters["posted_bytes"]) != bool(counters["posted_wrs"])):
            raise ValueError("inconsistent device rail delivery")
        completed += counters["completed_bytes"]
    payload = data["selected_onload_bytes"]
    if completed > payload or (complete and completed != payload):
        raise ValueError("device rail bytes differ from sparse payload")


def _route(record, mode, verify, gaps):
    run = record["run"]
    if (run.get("host_cache_policy") or {}).get("capacity_bytes"):
        raise ValueError("use the host-cache matrix for explicitly mixed read paths")
    if (record["returncode"] != 0 or run["status"] != "OK" or run["mode"] != mode
            or run["verify"] is not verify or run["device"] != "cuda" or run["backend"] != "datasystem"
            or record["arm"] not in ("pool-low", "pool-high") or record.get("local_client_only")):
        raise ValueError(f"{mode}: expected successful CUDA DataSystem run, verify={verify}")
    if run.get("layer_trace_enabled") and not verify:
        raise ValueError("layer tracing perturbs the timing run")
    after = record.get("after", {})
    if not record.get("worker_count"):
        gaps.append("no A worker accounted for in the captured scope")
    gaps.extend(capture_gaps(record))
    gaps.extend(run.get("provenance", {}).get("evidence_gaps", []))
    replay, data, cap = run["replay"], run["data"], run["capacity"]
    workload, transfer, sdk = run["workload"], data["transfer"], data["sdk"]
    requests = workload["requests"]
    tokens = requests * workload["steps"]
    units = tokens * workload["layers"]
    shards, nbytes = data["issued_shards"], data["selected_onload_bytes"]
    if (cap["completed_requests"] != requests or cap["generated_tokens"] != tokens
            or cap["trace_id"] != replay["trace_id"] or not cap["trace_id"]
            or data["created_object_bytes"] != requests * run["request_kv_bytes"]
            or data.get("verified_attention_outputs", 0) != (units if verify else 0)
            or data["sdk_current_window_bytes"] != 0):
        raise ValueError(f"{mode}: incomplete workload, validation or window cleanup")
    peak = cap["observed_peak_active"]
    if peak != data["max_live_requests"] or not 0 < peak <= min(requests, run["max_active"]):
        raise ValueError("inconsistent active request accounting")
    batches = replay["batches_by_size"]
    if (not batches or any(not 0 < int(size) <= min(run["batch_size"], peak)
                           or type(count) is not int or count < 1 for size, count in batches.items())
            or sum(int(size) * count for size, count in batches.items()) != tokens
            or sum(batches.values()) * workload["layers"] != data["attention_batches"]):
        raise ValueError("decode batches did not deliver the declared steps and layers")
    if not shards or not nbytes or not data["miss_rows"]:
        gaps.append("no nonempty sparse misses")
    if shards and (cap.get("owner_checked_pages") != data["created_objects"]
                   or cap.get("owner_only_pages_at_admission") != data["created_objects"]):
        gaps.append("incomplete initial B-only placement evidence")
    checked, replicas = cap.get("post_read_checked_pages"), cap.get("consumer_replica_pages_after_read")
    if not checked or replicas is None:
        gaps.append("missing post-read placement samples")
    elif not 0 <= replicas <= checked or (mode == "required" and replicas):
        raise ValueError(f"{mode}: inconsistent A replica observations")
    if checked and checked > data["created_objects"]:
        raise ValueError("post-read samples exceed created shards")
    if (sdk.get("commits", 0) != data["created_objects"] or not sdk.get("commits")
            or transfer.get("read_pages", 0) != shards or transfer.get("read_selected_bytes", 0) != nbytes
            or transfer.get("read_rh2d_fallback_pages", 0)):
        raise ValueError(f"{mode}: SDK profiling or delivered work does not match the workload")
    direct = transfer.get("read_rh2d_pages", 0)
    staged = sum(transfer.get("read_" + path + "_pages", 0) for path in ("staging", "mapped", "mixed"))
    mats = sdk.get("materializations", 0)
    host_bytes = sdk.get("materialized_bytes", 0)
    if mode == "required" and (direct != shards or staged or mats or host_bytes):
        raise ValueError("required: found staged activity or missing direct completions")
    if mode == "staged" and (direct or staged != shards or (shards and (mats <= 0 or host_bytes <= 0))):
        raise ValueError("staged: missing host materialization or CUDA staged delivery evidence")
    _check_rails(data, mode, gaps)
    samples = request_latency_samples(replay["per_request"], workload)
    counts = {k: len(v) for k, v in samples.items()}
    latency = {k: _quantiles(v)["p99"] if v else None for k, v in samples.items()}
    rates = {key: replay[key] for key in ("tokens_per_s", "decode_active_tokens_per_s", "requests_per_s")}
    if any(not _finite(v) or v == 0 for v in rates.values()):
        raise ValueError("invalid throughput")
    return {"capture_id": record.get("capture_id"), "samples": counts, "p99": latency, **rates, "slo": replay.get("slo"), "miss_rows": data["miss_rows"],
            "shards": shards, "selected_bytes": nbytes, "materializations": mats, "materialized_bytes": host_bytes,
            "post_read_a_replicas": replicas, "post_read_sample_size": checked,
            "onload_ns": data.get("onload_ns"), "attention_ns": data.get("attention_ns"),
            "miss_batch_layer": miss_batch_layer_latency(data),
            "materialized_bytes_per_selected_byte": host_bytes / nbytes if nbytes else None,
            "sdk_read_native_calls": sdk.get("read_native_calls", 0),
            "logical_rails": data.get("rail_profile", {}), "observed_peak_active": cap["observed_peak_active"],
            "a_scope_peak_bytes": after.get("lifetime_peak_bytes"), "a_scope_events": record.get("event_deltas"),
            "a_process_maxrss_bytes": run.get("process_maxrss_bytes"),
            "gpu_peak_allocated_bytes": run.get("cuda_peak_allocated_bytes"),
            "peak_window_bytes": run["peak_window_bytes"], "decode_batch_counts": replay["batches_by_size"]}


def _conditions(record):
    run = record["run"]
    result = {key: run[key] for key in ("workload", "shape", "max_active", "batch_size", "io_workers", "gpu", "torch",
                                          "window_bytes", "request_kv_bytes")}
    slo = run["replay"].get("slo") or {}
    result["slo_limits"] = tuple(slo.get(k) for k in ("ttft_proxy_limit_ms", "tpot_limit_ms"))
    for key in ("trace_id", "generated_tokens", "completed_requests"):
        result[key] = run["capacity"][key]
    for key in ("miss_rows", "issued_shards", "selected_onload_bytes", "attention_input_bytes",
                "referenced_shard_bytes", "created_object_bytes", "created_objects"):
        result[key] = run["data"][key]
    provenance = run.get("provenance", {})
    for key in ("software_id", "common_config_id", "placement_id"):
        result[key] = provenance.get(key)
    limits = record.get("before", {})
    for key in ("limit_bytes", "high_bytes", "swap_limit_bytes"):
        result[key] = limits.get(key, _MISSING)
    for key in ("environment_id", "worker_count", "arm"):
        result[key] = record.get(key)
    result["configured_rail_count"] = run["data"].get("configured_rail_count", _MISSING)
    return result


def compare(pairs, check_pair=None):
    if not pairs:
        raise ValueError("at least one timing pair is required")
    evidence = []
    rounds = []
    baseline = None
    route_configs = {}
    seen = set()
    replay_ids = set()
    scopes = set()
    checked = None
    if len(pairs) < TIMING_PAIRS:
        evidence.append("fewer than three timing pairs")
    if check_pair is None:
        evidence.append("missing independent verified pair")
    for n, pair in enumerate(([check_pair] if check_pair else []) + list(pairs)):
        verify = check_pair is not None and n == 0
        summaries = {}
        for record, mode in zip(pair, ("staged", "required"), strict=True):
            capture_id = record.get("capture_id")
            if not capture_id:
                evidence.append("missing capture identity; independent repetitions cannot be verified")
            elif capture_id in seen:
                raise ValueError("duplicate capture ID")
            else:
                seen.add(capture_id)
            run_id = record.get("run", {}).get("run_id")
            if not run_id:
                evidence.append("missing replay identity")
            elif run_id in replay_ids:
                raise ValueError("duplicate replay ID")
            else:
                replay_ids.add(run_id)
            scope = record.get("cgroup_inode")
            if not scope or scope in scopes:
                evidence.append("fresh A cgroup per capture could not be established")
            scopes.add(scope)
            gaps = []
            summaries[mode] = summary = _route(record, mode, verify, gaps)
            cond = _conditions(record)
            if baseline is None:
                baseline = cond
            for field, value in cond.items():
                if value is _MISSING:
                    continue
                if baseline[field] is _MISSING:
                    baseline[field] = value
                if field in IDENTITIES:
                    if not value:
                        continue
                    if not baseline[field]:
                        baseline[field] = value
                if value != baseline[field]:
                    raise ValueError(f"mismatched {field}")
            if not all(cond[k] for k in IDENTITIES):
                gaps.append("incomplete release, common configuration or placement evidence")
            route_config = record["run"].get("provenance", {}).get("route_config_id")
            if not route_config:
                gaps.append("missing fixed route configuration identity")
            elif route_configs.setdefault(mode, route_config) != route_config:
                raise ValueError(f"{mode}: route settings changed between repetitions")
            if not verify and min(summary["samples"].values()) < P99_SAMPLES:
                gaps.append("fewer than 256 request or interval samples in this timing repetition")
            evidence.extend(gaps)
        if verify:
            checked = {mode: summary["capture_id"] for mode, summary in summaries.items()}
            continue
        a, b = summaries["staged"], summaries["required"]
        schedules = [rec["run"]["replay"].get("batch_schedule_id") for rec in pair]
        schedule_matches = bool(schedules[0]) and schedules[0] == schedules[1]
        if not schedule_matches:
            evidence.append("actual decode batch schedule missing or different between modes")
        if (a["decode_batch_counts"] != b["decode_batch_counts"]
                or pair[0]["run"]["capacity"]["observed_peak_active"] != pair[1]["run"]["capacity"]["observed_peak_active"]):
            evidence.append("achieved admission or batch distribution differs between the two modes")
        left, right = a["miss_batch_layer"], b["miss_batch_layer"]
        qualified_miss = (schedule_matches and left and right and left["samples"] == right["samples"]
                          and left["samples"] >= P99_SAMPLES)
        rounds.append({
            "pair": len(rounds) + 1, **summaries,
            "required_minus_staged_miss_batch_p99_ms": right["p99_ms"] - left["p99_ms"] if qualified_miss else None,
            "required_minus_staged_p99_ms": {key: b["p99"][key] - a["p99"][key] if a["p99"][key] is not None else None
                                             for key in a["p99"]},
            "required_over_staged_tokens_per_s": b["tokens_per_s"] / a["tokens_per_s"],
        })
    return {"status": "FUNCTIONAL_ONLY" if evidence else "MATCHED_ROUTE_REPLAY",
            "evidence_gaps": sorted(set(evidence)), "trace_id": baseline["trace_id"],
            "common_provenance": {k: baseline[k] for k in IDENTITIES}, "route_config_ids": route_configs,
            "checked_pair": checked, "rounds": rounds}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pair", nargs=2, metavar=("STAGED", "REQUIRED"), action="append", required=True, type=Path)
    parser.add_argument("--check-pair", nargs=2, metavar=("STAGED", "REQUIRED"), type=Path)
    parser.add_argument("--require-measured", action="store_true")
    args = parser.parse_args(argv)

    def read(paths):
        return [json.loads(p.read_text()) for p in paths]

    try:
        report = compare([read(paths) for paths in args.pair], read(args.check_pair) if args.check_pair else None)
        print(json.dumps(report, allow_nan=False))
    except (ValueError, TypeError, KeyError, OSError) as exc:
        print(json.dumps({"status": "INVALID", "reason": str(exc)}), file=sys.stderr)
        return 2
    return 77 if args.require_measured and report["status"] != "MATCHED_ROUTE_REPLAY" else 0


if __name__ == "__main__":
    sys.exit(main())
