"""Audit the R9-v10 text archive offline. Only numeric aggregates and known labels are emitted."""

import argparse
from collections import Counter
import itertools
import json
import math
from pathlib import Path
import re
from statistics import fmean, stdev


ARMS = ("hbm", "pinned", "ds-local", "staged", "packed", "pull-host", "required", "pull-gpu")
PULL = ("pull-host", "pull-gpu")
SCREEN = ("aa1", "cpin", "diag-fused", "gcp0", "gcp1", "gcp2", "gr256", "gr64", "prof-live")
FINALS = ("reserve-before", "reserve-after")
METRICS = ("tokens_per_s", "steady_batch_tokens_per_s", "steady_batch_p99_ms",
           "steady_itl_p99_ms", "onload_p99_ms", "cpu_ms_per_token")
STAGES = ("publish", "delta_wait", "delta_commit", "delta_prepare", "delta_worker",
          "delta_worker_cpu", "delta_d2h_wait", "decode_write_intent_set", "decode_write_data_set",
          "decode_write_intent_verify", "decode_write_confirm", "pull_bind", "pull_copy",
          "pull_plan", "pull_lookup_and_queue", "pull_write_prepare", "pull_retire")
QUEUE = ("miss_queue_replay_pack", "miss_queue_replay_submit", "miss_queue_produce", "miss_queue_consume")
COUNTERS = ("delta_groups", "delta_peak_groups", "delta_depth", "delta_objects", "delta_ack_steps",
            "decode_write_intent_set_calls", "decode_write_data_set_calls", "decode_write_intent_verify_calls",
            "decode_write_confirm_calls", "pull_demand_prepare_calls", "pull_write_prepare_calls",
            "pull_history_prepare_calls", "pull_calls", "pull_selected_bytes", "pull_total_wire_bytes",
            "pull_wr_per_post", "pull_sge_per_wr")


def number(metrics, field):
    value = metrics[field]
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError("invalid metric")
    return value


def parse(lines):
    data = {}
    rows = None
    for line in lines:
        line = line.strip()
        if line.startswith("=== "):
            rows = None
            marker = re.fullmatch(r"=== \./env/([a-z0-9-]+)-rows\.jsonl ===", line)
            if marker:
                group = marker[1]
                if group in data or group not in SCREEN + FINALS:
                    raise ValueError("unexpected or duplicate table")
                rows = data[group] = {}
        elif rows is not None and line:
            row = json.loads(line)
            key = row["arm"], row["phase"]
            if key in rows:
                raise ValueError("duplicate arm or round")
            rows[key] = row
    if set(data) != set(SCREEN + FINALS):
        raise ValueError("missing table")
    for group, rows in data.items():
        rounds = range(1, 6 if group in FINALS else 2)
        if set(rows) != {(a, f"r{i}") for a in ARMS for i in rounds}:
            raise ValueError("incomplete matrix")
        for (arm, _), row in rows.items():
            validate_row(row, group, arm)
    return data


def validate_row(row, group, arm):
    final = group in FINALS
    diag = group in ("diag-fused", "prof-live")
    exclusions = {"unstable_trials"} if final else {
        "insufficient_distinct_batch_intervals", "insufficient_repeats", "insufficient_steady_itls",
        "insufficient_steady_layers", "screening_only"}
    if diag:
        exclusions.add("diagnostic_only")
    if (row["status"] != "EXPLORATORY_ONLY" or set(row["exclusions"]) != exclusions
            or row["case"] != ("origin" if final else "screen") or row["diagnostic"] is not diag):
        raise ValueError("unexpected evidence status")
    m, t = row["metrics"], row["tail"]
    if (t["arm"], t["seed"], t["batch_size"], t["page_rows"], t["diagnostic"]) != (
            arm, 4807 if final else 917, 4, 16, diag):
        raise ValueError("mismatched workload")
    intervals = 1190 if final else 238
    demand = (26962944 if final else 5375744) if arm != "hbm" else 0
    if (m["selected_bytes"] != demand or m["samples"] != (4800 if final else 960)
            or m["steady_itl_samples"] != intervals * 4 or m["steady_batch_samples"] != intervals
            or t["intervals"]["samples"] != intervals or (final and t["intervals"]["p99_ms"] != m["steady_batch_p99_ms"])):
        raise ValueError("mismatched demand or time population")
    for key in METRICS if final else ("tokens_per_s", "steady_batch_tokens_per_s"):
        if number(m, key) == 0 and not (arm == "hbm" and key == "onload_p99_ms"):
            raise ValueError("missing positive measurement")
    if final and arm in PULL:
        controls = ("HISPARSE_MISS_QUEUE_WIDTH", "HISPARSE_PULL_JOIN", "HISPARSE_NATIVE_READ")
        if tuple(row["env"][k] for k in controls) != ((0, 0, 0) if group == FINALS[0] else (8, 1, 1)):
            raise ValueError("unexpected read configuration")
        if m["pull_selected_bytes"] != demand or m["pull_total_wire_bytes"] != demand:
            raise ValueError("inconsistent pull byte counters")


def paired(before, after):
    """Enumerate the 5**5 ordered paired draws. This cannot correct execution-order bias."""
    if len(before) != 5 or len(after) != 5 or min(before + after) <= 0:
        raise ValueError("five positive pairs required")

    def pct(indices):
        return 100 * (sum(after[i] for i in indices) / sum(before[i] for i in indices) - 1)

    draws = sorted(pct(idx) for idx in itertools.product(range(5), repeat=5))
    return dict(change_pct=pct(range(5)), changes_pct=[pct([i]) for i in range(5)],
                bootstrap_pct=[draws[math.ceil(len(draws) * q) - 1] for q in (0.025, 0.975)],
                leave_one_out_pct=[pct([j for j in range(5) if j != i]) for i in range(5)])


def summarize(rows, arm, after):
    metrics = [r["metrics"] for r in rows]

    def average(key):
        return fmean(number(m, key) for m in metrics)

    mean = {k: average(k) for k in METRICS}
    cvs = {k: 100 * stdev(m[k] for m in metrics) / mean[k] for k in METRICS
           if mean[k] and k not in ("steady_batch_p99_ms", "cpu_ms_per_token")}
    result = dict(mean=mean, cv_pct=cvs)
    if arm in PULL:
        transfer = "pull_staged" if arm == "pull-host" else "pull_gpu"
        stages = STAGES + (transfer + "_transfer",) + (QUEUE if after else ())
        seconds = {k: average(k + "_ns") * 1e-9 for k in stages}
        seconds["decode_active"] = average("decode_active_s")
        counters = COUNTERS + tuple(transfer + "_" + k for k in ("wrs", "posts", "sges", "inferred_cqes"))
        result.update(mean_seconds=seconds, mean_counters={k: average(k) for k in counters},
                      wait_pct=100 * seconds["delta_wait"] / seconds["decode_active"],
                      batch_p99_ms=[m["steady_batch_p99_ms"] for m in metrics],
                      itl_p99_ms=[m["steady_itl_p99_ms"] for m in metrics])
    return result


def audit(lines):
    data = parse(lines)
    exclusions = Counter(reason for group in data.values() for r in group.values() for reason in r["exclusions"])
    runs = {}
    for group in FINALS:
        runs[group] = {arm: summarize([data[group][arm, f"r{i}"] for i in range(1, 6)], arm, group == FINALS[1])
                       for arm in ARMS}
    comparisons = {}
    cache = {}
    for arm in PULL:
        comparisons[arm] = {
            k: paired(*[[data[g][arm, f"r{i}"]["metrics"][k] for i in range(1, 6)] for g in FINALS])
            for k in ("tokens_per_s", "steady_batch_p99_ms", "steady_itl_p99_ms")}
        m = data["gcp0"][arm, "r1"]["metrics"]
        cache[arm] = {k: number(m, k) for k in ("row_hits", "row_requests", "row_full_hit_batches",
                                               "row_batches", "row_overlap_batches", "row_fill_bytes",
                                               "pull_selected_bytes", "pull_total_wire_bytes")}
    return dict(rows=sum(map(len, data.values())), exclusions=exclusions, runs=runs,
                paired=comparisons, gcp0_only=cache)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    try:
        with parser.parse_args().log.open(encoding="utf-8") as archive:
            print(json.dumps(audit(archive), indent=2, allow_nan=False))
    except (KeyError, ValueError, OSError, TypeError, ZeroDivisionError, OverflowError):
        parser.error("invalid or incomplete R9-v10 field archive")
