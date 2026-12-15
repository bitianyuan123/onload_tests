"""Recompute the sanitized 2026-12-15 staged fill comparisons from the field handoff."""

import argparse
import json
import math
from pathlib import Path
import re
from statistics import mean, median, stdev

from .replay_workload import _quantiles
from .staged_fill_probe import validate_counters

# File prefixes, reported rounds and logical connections in this handoff.
SERIES = {"udma2-38": (4, 1), "udma2-udma5-38": (3, 2), "paired-opt-39": (3, 1), "adjacent-hotspot05": (3, 1)}
ARMS = ("copy", "dualreg")
TIMING = ("steady_onload_p99_ms", "steady_itl_p99_ms", "tokens_per_s")
CPU = ("replay_cpu_ms", "a_worker_cpu_ms", "b_owner_cpu_ms")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def check_summary(row, rails):
    check = row["phase"] == "check"
    require(row["status"] == "OK" and row["fill"] == row["arm"], "status or route mismatch")
    require(row["verified_attention_outputs"] == (10240 if check else 0), "verification count mismatch")
    require(row["tokens"] == 2560 and row["miss_batch_samples"] == 2304 and row["steady_itl_samples"] == 2272,
            "different workload or incomplete sample")
    for key in (*TIMING, "wall_s", "elapsed_s", *(CPU if not check else ())):
        require(type(row[key]) in (int, float) and math.isfinite(row[key]) and row[key] > 0, "invalid " + key)
    require(all(type(row[key]) is int for key in ("admissions", "lookups", "hits")), "invalid count")
    require(math.isclose(row["wall_s"] * row["tokens_per_s"], row["tokens"]), "throughput denominator")
    require(row["hits"] >= 0 and row["admissions"] > 0 and row["hits"] + row["admissions"] == row["lookups"],
            "inconsistent admissions")
    size = row["admissions"] * 2048
    direct = row["arm"] == "dualreg"
    require(row["quarantined_bytes"] == 0 and row["cpu_copy_bytes"] == (0 if direct else size)
            and row["registered_fill_bytes"] == (size if direct else 0)
            and row["sdk_materialized_bytes"] == row["cpu_copy_bytes"], "fill bytes or teardown mismatch")
    if direct:
        profile = row["rails"]
        require(row["registered_rails"] == rails and set(profile) == {f"rail_{i}" for i in range(rails)},
                "rail configuration mismatch")
        for rail in profile.values():
            require(rail["cq_errors"] == 0 and rail["posted_bytes"] == rail["completed_bytes"] > 0
                    and rail["posted_wrs"] * 2048 == rail["posted_bytes"], "WR or completion mismatch")
        require(sum(v["completed_bytes"] for v in profile.values()) == size, "incomplete rail bytes")


def check_raw(run, row):
    data, replay, cap = run["data"], run["replay"], run["capacity"]
    cache = data["host_cache"]
    require(run["status"] == "OK" and run["device"] == "cuda" and run["backend"] == "datasystem"
            and run["mode"] == "staged" and run["host_cache_fill"] == cache["fill_path"] == row["arm"]
            and run["verify"] is (row["phase"] == "check"), "unexpected replay mode")
    require(cap["owner_only_pages_at_admission"] == data["created_objects"] == 8192
            and cap["generated_tokens"] == row["tokens"] and data["max_object_bytes"] == 2048
            and data["sdk_current_window_bytes"] == cache["active_leases"] == cache["used_bytes"] == 0,
            "unexpected shape, placement or leaked lease")
    if row["arm"] == "dualreg":
        validate_counters(cache, data["sdk"], run["system_page_bytes"])
        actual = cache["registration"]["rail_profile"]
        require(set(actual) == set(row["rails"]), "summary rail set differs from raw")
        for name, counters in row["rails"].items():
            require(all(actual[name].get(k, 0) == v for k, v in counters.items()), "per-rail counts disagree")
    warmup = run["host_cache_policy"]["warmup_steps"]
    times = []
    for req in replay["per_request"]:
        tokens = req["token_ms"]
        require(len(tokens) == 80 and warmup == 8, "different token count or warmup")
        times.extend(end - start for start, end in zip(tokens[warmup:], tokens[warmup + 1:]))
    require(len(times) == row["steady_itl_samples"] and all(math.isfinite(t) and t >= 0 for t in times),
            "invalid ITL sample")
    phase = data["cache_phases"]["later"]
    verify = dict(steady_itl_p99_ms=_quantiles(times)["p99"], miss_batch_samples=phase["miss_batch_samples"],
                  steady_onload_p99_ms=phase["miss_batch_onload_ns"]["p99"] / 1e6,
                  tokens_per_s=replay["tokens_per_s"], wall_s=replay["wall_s"],
                  replay_cpu_ms=run["replay_cpu"]["process_ns"] / 1e6,
                  verified_attention_outputs=data.get("verified_attention_outputs", 0),
                  sdk_materialized_bytes=data["sdk"].get("materialized_bytes", 0))
    for key in ("hits", "lookups", "admissions", "cpu_copy_bytes", "registered_fill_bytes", "quarantined_bytes"):
        verify[key] = cache[key]
    for key, value in verify.items():
        require(math.isclose(row[key], value, abs_tol=1e-7), "raw and summary disagree on " + key)
    require(all(replay.get(key) for key in ("trace_id", "batch_schedule_id")), "missing trace identifier")
    return (run["workload"], run["shape"], run["max_active"], run["batch_size"], run["io_workers"],
            run["host_cache_policy"], replay["trace_id"], replay["batch_schedule_id"], data["miss_rows"],
            data["selected_onload_bytes"])


def summarize(timings):
    stats = {}
    for arm, rows in timings.items():
        reported = {}
        for name in TIMING:
            values = [r[name] for r in rows]
            reported[name] = dict(median=median(values), minimum=min(values), maximum=max(values),
                                  sample_cv_pct=100 * stdev(values) / mean(values))
        for name in CPU:
            reported[name + "_per_token"] = median(r[name] / r["tokens"] for r in rows)
        reported["three_process_cpu_ms_per_token"] = median(sum(r[k] for k in CPU) / r["tokens"] for r in rows)
        reported["provider_ms_per_fill"] = median(r["registered_provider_elapsed_ms"] / r["admissions"] for r in rows)
        stats[arm] = reported
    diffs = {}
    for key in TIMING:
        delta = median(dual[key] - copy[key] for copy, dual in zip(timings["copy"], timings["dualreg"], strict=True))
        diffs[key] = 100 * delta / stats["copy"][key]["median"]
    return dict(arms=stats, paired_delta_over_copy_median_pct=diffs)


def audit_series(directory, prefix, rounds, rails):
    report = json.loads((directory / (prefix + "-summary.json")).read_bytes())
    phases = [f"r{i}" for i in range(1, rounds + 1)]
    rows = {(r["phase"], r["arm"]): r for r in report["rows"]}
    require(len(rows) == len(report["rows"]) and set(rows) == {(p, a) for p in ["check", *phases] for a in ARMS},
            "missing, duplicate or extra arm")
    raw_coverage = {}
    unbound = 0
    reference = None
    work = None
    first_round = {}
    for (phase, arm), row in sorted(rows.items()):
        check_summary(row, rails)
        counts = row["admissions"], row["hits"], row["lookups"]
        if work is None:
            work = counts
        require(work == counts, "fill work differs between runs")
        name = f"{phase}-{arm}"
        path = directory / f"{prefix}-{name}.json"
        if not path.exists() or not path.stat().st_size:
            raw_coverage[name] = "empty" if path.exists() else "absent"
            continue
        run = json.loads(path.read_bytes())
        conditions = check_raw(run, row)
        if reference is None:
            reference = conditions
        require(reference == conditions, "replay trace, scheduling or workload changed")
        raw_coverage[name] = "checked"
        if run["provenance"]["evidence_gaps"]:
            unbound += 1
        if phase == "r1":
            data = run["data"]
            first_round[arm] = {key: data[key] for key in ("publish_ns", "release_pool_ns", "onload_ns",
                                 "attention_ns", "miss_rows", "selected_onload_bytes", "consumer_replica_pages_after_read")}
            first_round[arm].update(wall_s=row["wall_s"], tpot_p50_ms=run["replay"]["tpot_ms"]["p50"],
                                    cold_selected_bytes=data["transfer"]["host_cache_miss_selected_bytes"])
            require(all(type(v) in (int, float) and math.isfinite(v) and v >= 0 for v in first_round[arm].values()),
                    "invalid per-stage value")
    result = summarize({arm: [rows[p, arm] for p in phases] for arm in ARMS})
    paired = [p for p in phases if all(raw_coverage[f"{p}-{arm}"] == "checked" for arm in ARMS)]
    return dict(**result, timed_pairs=rounds, admissions=work[0], ready_hits=work[1], lookups=work[2],
                bytes_per_fill=2048, raw_coverage=raw_coverage, raw_runs_with_provenance_gaps=unbound,
                raw_timed_pairs=paired,
                first_timing_pair=first_round)


def profile(directory):
    pmu = (directory / "pmu-retry.txt").read_text()
    counts = {event: int(n.replace(",", "")) for n, event in re.findall(r"^\s*([\d,]+)\s+(\w+)", pmu, re.M)}
    times = {event: float(n) for n, event in re.findall(r"([\d.]+) seconds (user|sys|time elapsed)", pmu)}
    samples = 0
    hot = {}
    with (directory / "perf-hotspots-recovered.txt").open() as source:
        for line in source:
            weight, n, _, _, _, symbol, *_ = line.split()
            samples += int(n)
            if symbol in ("blas_thread_server", "_PyEval_EvalFrameDefault", "try_to_wake_up", "pthread_mutex_lock"):
                hot[symbol] = hot.get(symbol, 0) + float(weight.rstrip("%"))
    require(samples > 0 and hot, "empty perf report")
    return dict(perf_samples=samples, symbol_pct=hot, ipc=counts["instructions"] / counts["cycles"],
                l1d_refill_pct=100 * counts["l1d_cache_refill"] / counts["l1d_cache"],
                l2d_refill_pct=100 * counts["l2d_cache_refill"] / counts["l2d_cache"],
                ll_read_miss_pct=100 * counts["ll_cache_miss_rd"] / counts["ll_cache_rd"],
                system_cpu_pct=100 * times["sys"] / (times["sys"] + times["user"]), elapsed_s=times["time elapsed"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("handoff", type=Path, help="root containing raw/perf-json and profiling")
    root = parser.parse_args().handoff
    cases = {p: audit_series(root / "raw/perf-json", p, *shape) for p, shape in SERIES.items()}
    profiles = {p: profile(root / "profiling" / p) for p in ("wide-cold", "active-eight")}
    print(json.dumps(dict(series=cases, profiles=profiles), indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
