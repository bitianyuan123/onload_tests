"""Compare same-route replay optimizations against independent A/A repeats."""

import argparse
import hashlib
import json
import math
import sys
from pathlib import Path

from .replay_workload import _quantiles, miss_batch_layer_latency, request_latency_samples


def _number(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def _observations(record, seen, warnings):
    capture = "run" in record
    if capture and record["returncode"] != 0:
        raise ValueError("failed pressure capture")
    run = record["run"] if capture else record
    replay, work, data = run["replay"], run["workload"], run["data"]
    if (run["status"] != "OK" or run["verify"] is not False or data.get("verified_attention_outputs", 0)
            or run.get("layer_trace_enabled", False) is not False or "run_start_ns" in replay):
        raise ValueError("timing runs must succeed with verification and layer trace disabled")
    legacy = "run_id" not in run and "layer_trace_enabled" not in run
    if legacy:
        warnings.add("Legacy replay has no run ID or trace switch. Confirm separate untraced invocations from the field log.")
    elif not run.get("run_id") or "layer_trace_enabled" not in run:
        raise ValueError("incomplete replay identity or trace status")
    if (capture and record.get("evidence_gaps")) or run.get("provenance", {}).get("evidence_gaps"):
        warnings.add("An input declares evidence gaps. Review the original captures.")
    identity = {("contents", hashlib.sha256(json.dumps(replay, sort_keys=True, allow_nan=False).encode()).hexdigest())}
    if not legacy:
        identity.add(("run", run["run_id"]))
    if capture and record.get("capture_id"):
        if run.get("capture_id") is not None and run["capture_id"] != record["capture_id"]:
            raise ValueError("replay belongs to a different capture")
        if not run.get("capture_id"):
            warnings.add("Replay did not echo the capture identity. Confirm the matching invocation in the field log.")
        identity.add(("capture", record["capture_id"]))
    if identity & seen:
        raise ValueError("a replay or capture is reused")
    seen.update(identity)

    requests, steps, layers = (work[k] for k in ("requests", "steps", "layers"))
    rows = replay["per_request"]
    samples = request_latency_samples(rows, work)

    batch = replay["batches_by_size"]
    cap = run["capacity"]
    if (not cap["trace_id"] or cap["trace_id"] != replay["trace_id"]
            or any(cap[k] != replay[k] for k in ("generated_tokens", "completed_requests", "observed_peak_active"))
            or cap["generated_tokens"] != requests * steps or cap["completed_requests"] != requests
            or not batch or any(not 0 < int(k) <= run["batch_size"] or type(v) is not int or v < 1 for k, v in batch.items())
            or sum(int(k) * v for k, v in batch.items()) != requests * steps
            or sum(batch.values()) * layers != data["attention_batches"]
            or data.get("sdk_current_window_bytes") not in (0, None)):
        raise ValueError("incomplete workload, batch accounting or window cleanup")

    conditions = {k: run[k] for k in ("backend", "device", "mode", "case", "workload", "shape", "max_active", "batch_size",
                                        "io_workers", "gpu", "torch", "local_copy", "local_memory", "window_bytes", "request_kv_bytes")}
    conditions.update({k: replay[k] for k in ("trace_id", "observed_peak_active", "peak_batch", "batches_by_size", "miss_histogram_by_step")})
    conditions.update({k: data[k] for k in ("miss_rows", "issued_shards", "topk_rows", "unique_selected_rows", "selected_onload_bytes", "attention_input_bytes")})
    conditions["arrival_ms"] = [r["arrival_ms"] for r in sorted(rows, key=lambda r: r["request_id"])]
    slo = replay.get("slo") or {}
    conditions["slo_limits"] = [slo.get(k) for k in ("ttft_proxy_limit_ms", "tpot_limit_ms")]
    conditions["capture"] = capture
    if capture:
        conditions.update({k: record.get(k) for k in ("arm", "worker_count", "local_client_only", "environment_id")})
        conditions["limits"] = {k: record.get("before", {}).get(k) for k in ("limit_bytes", "high_bytes", "swap_limit_bytes")}
    ids = run.get("provenance", {})
    for name in ("placement_id", "route_config_id"):
        conditions[name] = ids.get(name)

    metrics = {k + "_p99": _quantiles(v)["p99"] for k, v in samples.items() if v}
    for k in ("tokens_per_s", "decode_active_tokens_per_s"):
        metrics[k] = replay[k]
        if not _number(metrics[k]) or not metrics[k]:
            raise ValueError("nonpositive timing throughput")
    guard = {k: run[k] for k in ("process_maxrss_bytes", "cuda_peak_allocated_bytes", "peak_window_bytes")}
    guard.update(good_requests_per_s=slo.get("good_requests_per_s"),
                 a_cgroup_peak_bytes=record.get("after", {}).get("lifetime_peak_bytes") if capture else None)
    if any(not _number(v) for v in guard.values() if v is not None):
        raise ValueError("invalid memory or SLO result")
    return conditions, {k: len(v) for k, v in samples.items()}, metrics, guard, tuple(
        ids.get(k) for k in ("software_id", "route_config_id", "common_config_id"))


def _miss_comparison(left, right, group, aa_deltas, warnings):
    runs = [record.get("run", record) for record in (left, right)]
    latencies = [miss_batch_layer_latency(r["data"]) for r in runs]
    counts = [latency["samples"] if latency else None for latency in latencies]
    schedules = [r["replay"].get("batch_schedule_id") for r in runs]
    matched = isinstance(schedules[0], str) and bool(schedules[0]) and schedules[0] == schedules[1]
    result = dict(batch_schedule_id=schedules[0] if matched else None, samples=counts,
                  p99_difference_ms=None, aa_absolute_noise_ms=None, matching_aa_pairs=0,
                  outside_observed_aa_noise=None)
    if not matched:
        warnings.add("Miss-batch layer p99 omitted for a pair with a missing or differing batch schedule.")
    elif counts[0] is None or counts[0] != counts[1] or counts[0] < 256:
        warnings.add("Miss-batch layer p99 requires matching counts and at least 256 miss batch/layer samples per run.")
    else:
        key = (schedules[0], counts[0])
        delta = latencies[1]["p99_ms"] - latencies[0]["p99_ms"]
        if group == "aa":
            aa_deltas.setdefault(key, []).append(delta)
            result["p99_difference_ms"] = delta
        elif key in aa_deltas:
            noise = max(abs(value) for value in aa_deltas[key])
            result.update(p99_difference_ms=delta, aa_absolute_noise_ms=noise,
                          matching_aa_pairs=len(aa_deltas[key]), outside_observed_aa_noise=abs(delta) > noise)
            if len(aa_deltas[key]) < 3:
                warnings.add("Miss-batch layer noise uses fewer than three matched A/A pairs.")
        else:
            warnings.add("Miss-batch layer p99 omitted for A/B: no A/A pair with the same batch schedule and miss count.")
    return result


def compare(aa, ab):
    if not aa or not ab:
        raise ValueError("at least one A/A and one A/B pair are required")
    seen, warnings, side_ids = set(), set(), {}
    fixed = None
    groups, aa_miss_deltas = {}, {}
    for group, pairs in (("aa", aa), ("ab", ab)):
        rounds = groups[group] = []
        for left, right in pairs:
            measurements = []
            for record, side in ((left, "A"), (right, "A" if group == "aa" else "B")):
                conditions, counts, metrics, guard, ids = _observations(record, seen, warnings)
                if fixed is None:
                    fixed = conditions
                changed = [k for k in fixed if fixed[k] != conditions.get(k)]
                if changed:
                    raise ValueError("workload, device or deployment differs: " + ", ".join(changed))
                if side_ids.setdefault(side, ids) != ids:
                    raise ValueError(f"inconsistent software or effective configuration within arm {side}")
                measurements.append((metrics, guard))
            (a, guard_a), (b, guard_b) = measurements
            guard_change = {k: guard_b[k] - guard_a[k] if guard_a[k] is not None and guard_b[k] is not None else None
                            for k in guard_a}
            rounds.append(dict(base=a, repeat_or_candidate=b, difference={k: b[k] - a[k] for k in a},
                               token_rate_ratio=b["tokens_per_s"] / a["tokens_per_s"],
                               miss_batch_layer=_miss_comparison(left, right, group, aa_miss_deltas, warnings),
                               guard_base=guard_a, guard_repeat_or_candidate=guard_b, guard_difference=guard_change))
    noise = {k: max(abs(r["difference"][k]) for r in groups["aa"]) for k in groups["aa"][0]["difference"]}
    guard_noise = {}
    for k in groups["aa"][0]["guard_difference"]:
        changes = [r["guard_difference"][k] for r in groups["aa"]]
        guard_noise[k] = max(abs(v) for v in changes) if all(v is not None for v in changes) else None
    for r in groups["ab"]:
        r["outside_observed_aa_noise"] = {k: abs(v) > noise[k] for k, v in r["difference"].items()}
    if min(len(aa), len(ab)) < 3 or min(counts.values()) < 256:
        warnings.add("Sparse tail evidence: fewer than three pairs per group or fewer than 256 samples for a latency.")
    summary = {k: fixed[k] for k in ("case", "device", "backend", "mode", "shape", "trace_id", "batches_by_size")}
    return dict(status="OBSERVATIONS_ONLY", workload=summary, samples_per_run=counts,
                aa_absolute_noise=noise, aa_absolute_guard_noise=guard_noise, **groups,
                warnings=sorted(warnings), confirm_in_field=[
                    "Confirm the same hosts, placement, memory limits, frequency, affinity, observer, cache warmth and competing load.",
                    "Confirm A is one build/config and B differs only in the intended patch or option. Interleave execution order.",
                    "Review independently verified outputs, failure recovery, memory/CPU and agreed SLO guardrails before adopting a patch."])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name, second in (("aa", "BASE_REPEAT"), ("ab", "CANDIDATE")):
        parser.add_argument("--" + name, nargs=2, action="append", metavar=("BASE", second), type=Path, required=True)
    args = parser.parse_args(argv)

    def load(pairs):
        return [(json.loads(a.read_text()), json.loads(b.read_text())) for a, b in pairs]

    try:
        print(json.dumps(compare(load(args.aa), load(args.ab)), allow_nan=False, indent=2))
    except (OSError, ValueError, KeyError, TypeError, IndexError) as exc:
        print(str(exc), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
