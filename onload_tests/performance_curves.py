"""Recheck raw RH2D field captures and plot controlled sweeps of measured replay latencies."""

import argparse
import csv
from collections import defaultdict
import hashlib
import json
import math
from pathlib import Path
from statistics import median
import sys

from . import replay_pressure, route_compare, route_matrix
from .replay_workload import _quantiles, miss_batch_layer_latency, request_latency_samples


GIB = 1 << 30
VARIANTS = ("local-serial", "local-low", "staged-low", "required-low", "staged-high", "required-high")
METRICS = {
    "miss_batch_p99_ms": "Onload p99, batch-layers with misses (ms)",
    "itl_p99_ms": "Replay inter-token p99 (ms)",
    "steady_itl_p99_ms": "ITL p99, unchanged active requests (ms)",
    "tpot_p99_ms": "Replay per-request TPOT p99 (ms)",
    "ttft_proxy_p99_ms": "Replay TTFT proxy p99 (ms)",
    "request_p99_ms": "Replay request latency p99 (ms)",
    "tokens_per_s": "Generated tokens / wall second",
    "queue_p50_ms": "Replay admission wait p50 (ms)",
    "tpot_p50_ms": "Replay per-request TPOT p50 (ms)",
}


def _freeze(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _unique(records):
    for key, getter in (("capture", lambda r: r["capture_id"]), ("run", lambda r: r["run"]["run_id"]),
                        ("cgroup", lambda r: r["cgroup_inode"])):
        values = [getter(record) for record in records]
        if any(not value for value in values) or len(set(values)) != len(values):
            raise ValueError(f"missing or reused {key} in point")


def _conditions(record):
    run = record["run"]
    return {**run["workload"], **run["shape"], **{k: run[k] for k in route_matrix.SCHEDULER_FIELDS},
            "window_bytes": run["window_bytes"], "gpu": run["gpu"], "torch": run["torch"],
            "worker_count": record["worker_count"], "memory_max": record["before"]["limit_bytes"],
            "memory_high": record["before"]["high_bytes"], "environment_id": record["environment_id"],
            "slo_limits": {k: (run["replay"].get("slo") or {}).get(k)
                           for k in ("ttft_proxy_limit_ms", "tpot_limit_ms")}}


def _row(family, cell, round_id, variant, record, *, miss_matched=True, offered=None, pressure=None):
    run = record["run"]
    work, data, replay = run["workload"], run["data"], run["replay"]
    latency = request_latency_samples(replay["per_request"], work)
    miss = miss_batch_layer_latency(data)
    requests, steps, layers = (work[k] for k in ("requests", "steps", "layers"))
    selections = requests * steps * layers
    size = run["request_kv_bytes"]
    peak = run["capacity"]["observed_peak_active"]
    row = dict(experiment=family, cell=cell, round=round_id, variant=variant,
               capture_id=record["capture_id"], trace_id=run["capacity"]["trace_id"],
               schedule_id=replay.get("batch_schedule_id"), layout=run["shape"]["layout"],
               heads=run["shape"]["heads"], head_dim=run["shape"]["head_dim"], dtype=run["shape"]["dtype"],
               pattern=work["pattern"], configured_misses=work["miss_count"], batch_size=run["batch_size"],
               io_workers=run["io_workers"], max_active=run["max_active"], peak_active=peak,
               request_kv_bytes=size, observed_peak_history_bytes=size * peak,
               offered_history_bytes=(size * offered if offered is not None else None),
               miss_rows=data["miss_rows"], selected_bytes=data["selected_onload_bytes"], issued_shards=data.get("issued_shards"),
               high_exceeds_hard_limit_this_round=pressure,
               mean_misses_per_request_layer=data["miss_rows"] / selections,
               mean_payload_bytes_per_request_layer=data["selected_onload_bytes"] / selections,
               request_samples=len(latency["ttft_proxy_ms"]), itl_samples=len(latency["itl_ms"]),
               miss_batch_samples=miss["samples"] if miss else 0, miss_batch_p99_ms=None,
               tokens_per_s=replay["tokens_per_s"], scope_peak_bytes=record["after"]["lifetime_peak_bytes"],
               materialized_bytes=data["sdk"].get("materialized_bytes", 0) if data.get("sdk") else None,
               onload_ms=_milliseconds(data, "onload_ns"), attention_ms=_milliseconds(data, "attention_ns"))
    if not math.isfinite(row["tokens_per_s"]) or row["tokens_per_s"] <= 0:
        raise ValueError("missing positive replay throughput")
    if miss and miss_matched and miss["samples"] >= route_compare.P99_SAMPLES:
        row["miss_batch_p99_ms"] = miss["p99_ms"]
    for field, label in (("ttft_proxy_ms", "ttft_proxy_p99_ms"), ("tpot_ms", "tpot_p99_ms"),
                         ("itl_ms", "itl_p99_ms"), ("request_latency_ms", "request_p99_ms")):
        samples = latency[field]
        row[label] = _quantiles(samples)["p99"] if len(samples) >= route_compare.P99_SAMPLES else None
    row["tpot_p50_ms"] = _quantiles(latency["tpot_ms"])["p50"] if latency["tpot_ms"] else None
    queue = replay.get("queue_ms") or {}
    row["queue_p50_ms"] = queue.get("p50")
    if row["queue_p50_ms"] is not None and not 0 <= row["queue_p50_ms"] < math.inf:
        raise ValueError("invalid queue duration")
    row.update(_residency_metrics(replay.get("itl_by_residency"), row["itl_samples"]))
    transfer = data.get("transfer") or {}
    for field in ("acquire_ns", "gather_submit_ns", "gather_drain_release_ns"):
        row[field.removesuffix("_ns") + "_thread_sum_ms"] = _milliseconds(transfer, field)
    return row


def _residency_metrics(groups, itl_samples):
    fields = dict(itl_unchanged_samples=None, itl_admit_or_release_samples=None, steady_itl_p50_ms=None, steady_itl_p99_ms=None)
    if groups is None:
        return fields
    for group in ("unchanged", "admit_or_release"):
        count, q = groups[group]["samples"], groups[group]["quantiles_ms"]
        if type(count) is not int or count < 0 or (count == 0) != (q is None):
            raise ValueError("invalid residency ITL group")
        fields["itl_" + group + "_samples"] = count
        if not count:
            continue
        qs = [q[k] for k in ("p50", "p95", "p99")]
        if not all(type(v) in (int, float) and 0 <= v < math.inf for v in qs) or qs != sorted(qs):
            raise ValueError("invalid residency ITL quantiles")
        if group == "unchanged":
            fields["steady_itl_p50_ms"] = qs[0]
            fields["steady_itl_p99_ms"] = qs[-1] if count >= route_compare.P99_SAMPLES else None
    if fields["itl_unchanged_samples"] + fields["itl_admit_or_release_samples"] != itl_samples:
        raise ValueError("residency ITL counts do not cover the token intervals")
    return fields


def _milliseconds(counts, name):
    value = counts.get(name)
    if value is None:
        return None
    if not (type(value) in (float, int) and math.isfinite(value) and value >= 0):
        raise ValueError(f"invalid {name}")
    return value / 1e6


def route_point(root, cell):
    campaign = (root / "campaign.json").is_file()
    if not campaign and (any((root / cell).glob("*.scope-ok")) or any((root / cell).glob("*.pending"))):
        raise ValueError("scope receipts present without their campaign metadata")
    if campaign:
        for phase in route_matrix.PHASES:
            for mode in route_matrix.MODES:
                path = route_matrix.capture_path(root, cell, phase, mode)
                if path.with_suffix(".pending").exists():
                    raise FileNotFoundError(f"{cell}/{path.name}: scope completion is pending")
                digest = path.with_suffix(".scope-ok").read_text().strip()
                if digest != hashlib.sha256(path.read_bytes()).hexdigest():
                    raise ValueError(f"{cell}/{path.name}: campaign scope receipt does not cover this capture")
    records = {(phase, mode): route_matrix.read_capture(root, cell, phase, mode)
               for phase in route_matrix.PHASES for mode in route_matrix.MODES}
    check, *pairs = [[records[p, m] for m in route_matrix.MODES] for p in route_matrix.PHASES]
    report = route_compare.compare(pairs, check_pair=check)
    if campaign:
        completed = json.loads((root / cell / "comparison.json").read_text())
        if completed != (route_matrix.specification(cell) | report):
            raise ValueError(f"{cell}: campaign comparison differs from independently rechecked captures")
    if report["status"] != "MATCHED_ROUTE_REPLAY":
        return {}, [], report["evidence_gaps"]
    _unique(records.values())
    controls = _conditions(check[0]) | report["common_provenance"] | {"route_config_ids": report["route_config_ids"]}
    rows = []
    for phase, pair, result in zip(route_matrix.PHASES[1:], pairs, report["rounds"], strict=True):
        for mode, record in zip(route_matrix.MODES, pair, strict=True):
            rows.append(_row("route", cell, phase, mode, record,
                             miss_matched=result["required_minus_staged_miss_batch_p99_ms"] is not None))
    return controls, rows, []


def capacity_point(directory, modes="both"):
    from . import capacity_sweep

    spec = capacity_sweep.read_point(directory / "point.json")
    if modes not in ("both", "staged"):
        raise ValueError("expected both or staged capacity modes")
    selected = route_matrix.MODES if modes == "both" else ("staged",)
    variants = [v for v in VARIANTS if modes == "both" or not v.startswith("required")]
    campaign = (directory.parent / "capacity-campaign.json").is_file()
    if not campaign and (any(directory.glob("*.scope-ok")) or any(directory.glob("*.pending"))):
        raise ValueError("capacity scope receipts or pending jobs found without their campaign metadata")
    if campaign:
        for phase in route_matrix.PHASES:
            for variant in variants:
                capacity_sweep.verify_receipt(directory / f"{phase}-{variant}.json")
    records = {(p, v): capacity_sweep.read_capture(directory, spec, p, v) for p in route_matrix.PHASES
               for v in variants}
    _unique(records.values())
    ref = records["check", "staged-low"]
    work = ref["run"]["workload"]
    gaps, route_ids, matched_misses = [], {}, {}
    for level in ("low", "high"):
        by_phase = [[records[p, f"{m}-{level}"] for m in selected] for p in route_matrix.PHASES]
        if modes == "both":
            route = route_compare.compare(by_phase[1:], check_pair=by_phase[0])
            gaps.extend(g for g in route["evidence_gaps"]
                        if g != "fewer than 256 request or interval samples in this timing repetition")
            settings = route["route_config_ids"]
            for phase, result in zip(route_matrix.PHASES[1:], route["rounds"], strict=True):
                matched_misses[phase, level] = result["required_minus_staged_miss_batch_p99_ms"] is not None
        else:
            baseline = route_compare._conditions(by_phase[0][0])
            staged_route = by_phase[0][0]["run"]["provenance"].get("route_config_id")
            if not staged_route or not all(baseline[k] for k in route_compare.IDENTITIES):
                gaps.append("missing release, worker, route or deployment evidence for staged-only capacity")
            for phase, (record,) in zip(route_matrix.PHASES, by_phase, strict=True):
                route_compare._route(record, "staged", phase == "check", gaps)
                if (route_compare._conditions(record) != baseline
                        or record["run"]["provenance"].get("route_config_id") != staged_route):
                    raise ValueError(f"{level}: staged capacity changed release, settings or workload")
                matched_misses[phase, level] = True
            settings = {"staged": staged_route}
        if route_ids and route_ids != settings:
            raise ValueError("route settings differ by admission")
        route_ids = settings
    base_controls = _conditions(ref)
    for (phase, variant), record in records.items():
        run = record["run"]
        actual = _conditions(record)
        for key in ("max_active", "batch_size", "io_workers", "window_bytes"):
            actual.pop(key)
        if any(value != base_controls[key] for key, value in actual.items()):
            raise ValueError(f"{variant}: deployment, workload or shape differs")
        if (run["capacity"]["trace_id"] != ref["run"]["capacity"]["trace_id"]
                or run["replay"]["trace_id"] != run["capacity"]["trace_id"]
                or run["data"]["miss_rows"] != ref["run"]["data"]["miss_rows"]
                or run["data"]["selected_onload_bytes"] != ref["run"]["data"]["selected_onload_bytes"]):
            raise ValueError(f"{variant}: trace or sparse work differs")
        if not variant.startswith("local"):
            continue
        if (run.get("local_memory") != "pinned" or run.get("local_copy") not in ("packed", "spans")
                or run["request_kv_bytes"] != spec["request_kv_bytes"] or run.get("layer_trace_enabled")
                or run.get("local_copy") != records["check", "local-low"]["run"].get("local_copy")
                or run["data"]["created_object_bytes"] != run["request_kv_bytes"] * work["requests"]
                or run["capacity"]["completed_requests"] != work["requests"]
                or run["capacity"]["generated_tokens"] != work["requests"] * work["steps"]
                or run["data"].get("verified_attention_outputs", 0) != (
                    work["requests"] * work["steps"] * work["layers"] if phase == "check" else 0)):
            raise ValueError(f"{variant}: local pinned backing, contents or completed workload unverified")
        gaps.extend(replay_pressure.capture_gaps(record))
        measured_peak = record.get("after", {}).get("lifetime_peak_bytes")
        if measured_peak is None or measured_peak < run["data"]["peak_local_source_bytes"]:
            gaps.append(f"{variant}: A cgroup peak does not cover the simultaneously resident pinned histories")
    pressure = {}
    fits = "simultaneous full local backing was not shown to exceed the hard A limit"
    for phase in route_matrix.PHASES[1:]:
        pressure[phase] = True
        for mode in selected:
            comparison = replay_pressure.compare({"local-low": records[phase, "local-low"],
                                                  "pool-low": records[phase, mode + "-low"],
                                                  "pool-high": records[phase, mode + "-high"]})
            gaps.extend(g for g in comparison["evidence_gaps"] if g != fits)
            pressure[phase] &= fits not in comparison["evidence_gaps"]
    if gaps:
        return {}, [], sorted(set(gaps))
    high = spec["requested_high_active"]
    controls = base_controls | {k: ref["run"]["provenance"][k] for k in route_compare.IDENTITIES
                                if k != "environment_id"}
    controls.update(capacity_modes="STAGED_ONLY" if modes == "staged" else "STAGED_AND_REQUIRED",
                    route_config_ids=route_ids, offered=high, pool_budget_bytes=spec["pool_budget_bytes"],
                    a_non_kv_reserve_bytes=spec["a_non_kv_reserve_bytes"], requested_low_active=spec["requested_low_active"],
                    local_copy=records["check", "local-low"]["run"]["local_copy"])
    controls.pop("max_active")  # The bounded-host policy chooses low admission from request size.
    family = "capacity-staged-only" if modes == "staged" else "capacity"
    rows = [_row(family, directory.name, phase, variant, records[phase, variant], offered=high, pressure=pressure[phase],
                 miss_matched=variant.startswith("local") or matched_misses[phase, variant.rpartition("-")[2]])
            for phase in route_matrix.PHASES[1:] for variant in variants]
    return controls, rows, []


# An axis removes only its explicitly named sweep variable from the conditions for joining points.
# Derived payload is displayed separately for each cause of a byte-width change.
ROUTE_AXES = (
    ("Configured misses after first step", "configured_misses", "miss_count"),
    ("Maximum requests per decode batch", "batch_size", "batch_size"),
    ("Admission limit (requests)", "max_active", "max_active"),
    ("Read workers", "io_workers", "io_workers"),
    ("KV memory layout", "layout", "layout"),
    ("KV heads", "heads", "heads"),
    ("Head dimension", "head_dim", "head_dim"),
    ("Head partition at equal KV row width", "head_partition", "heads"),
    ("Hot-region selection fraction", "hotspot_fraction", "hotspot_fraction"),
    ("Access pattern", "pattern", "pattern"),
    ("Mean payload per request/layer/step (B), varying KV heads", "mean_payload_bytes_per_request_layer", "heads"),
    ("Mean payload per request/layer/step (B), varying head dimension", "mean_payload_bytes_per_request_layer", "head_dim"),
    ("Mean payload per request/layer/step (B), varying dtype", "mean_payload_bytes_per_request_layer", "dtype"),
    ("Rows per source page", "page_rows", "page_rows"),
)
CAPACITY_AXES = (
    ("Initial KV per request (GiB)", "request_gib", "context_rows"),
    ("Offered active initial KV (GiB), varying context", "offered_gib", "context_rows"),
    ("Offered active initial KV (GiB), varying high admission", "offered_gib", "offered"),
    ("Observed peak live initial KV (GiB), varying context", "peak_gib", "context_rows"),
    ("Observed peak live initial KV (GiB), varying high admission", "peak_gib", "offered"),
)


def panels(points):
    groups = defaultdict(list)
    for point in points:
        c, rows = point["controls"], point["rows"]
        if not rows:
            continue
        for title, axis, vary in (ROUTE_AXES if rows[0]["experiment"] == "route" else CAPACITY_AXES):
            if axis == "hotspot_fraction" and c["pattern"] != "hotspot":
                continue
            stable = {k: v for k, v in c.items() if k != vary}
            if vary not in ("miss_count", "pattern", "hotspot_fraction", "context_rows"):
                stable["trace_id"] = rows[0]["trace_id"]
            if rows[0]["experiment"] == "route" and vary not in ("max_active", "batch_size"):
                stable["actual_batch_schedules"] = sorted(r["schedule_id"] for r in rows if r["variant"] == "staged")
            if axis == "head_partition":
                stable.pop("head_dim")
                stable["kv_elements_per_plane"] = c["heads"] * c["head_dim"]
            key = (title, axis, _freeze(stable))
            for row in rows:
                if axis in ("request_gib", "offered_gib", "peak_gib"):
                    column = {"request_gib": "request_kv_bytes", "offered_gib": "offered_history_bytes",
                              "peak_gib": "observed_peak_history_bytes"}[axis]
                    x = row[column] / GIB
                elif axis == "head_partition":
                    x = f"{c['heads']} × {c['head_dim']}"
                else:
                    x = row.get(axis, c.get(axis))
                if x is not None:
                    groups[key].append((x, row))
    return {key: entries for key, entries in groups.items()
            if len({r["cell"] for _, r in entries}) >= 2 and len({x for x, _ in entries}) >= 2}


def _plot(path, groups):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.backends.backend_pdf import PdfPages

    with PdfPages(path) as pdf:
        for (axis_label, _, key), entries in sorted(groups.items()):
            points = defaultdict(list)
            for x, row in entries:
                points[row["variant"], row["cell"], x].append(row)
            values = sorted({x for _, _, x in points})
            categories = isinstance(values[0], str)
            coords = {v: (i if categories else v) for i, v in enumerate(values)}
            fig, axes = plt.subplots(3, 3, figsize=(12.5, 10), constrained_layout=True)
            for ax, (metric, title) in zip(axes.flat, METRICS.items()):
                variants = sorted({v for v, _, _ in points})
                for color, variant in enumerate(variants):
                    measurements, separate = [], []
                    for (v, _, x), reps in points.items():
                        if v != variant:
                            continue
                        y = [r[metric] for r in reps if r[metric] is not None]
                        if len(y) == route_compare.TIMING_PAIRS:
                            measurements.append((coords[x], median(y), min(y), max(y)))
                        else:
                            separate.extend((coords[x], val) for val in y)
                    if separate:
                        xs, ys = zip(*separate)
                        ax.scatter(xs, ys, marker="x", c=f"C{color}", label=variant if not measurements else None)
                    if measurements:
                        xs, mid, lo, hi = zip(*sorted(measurements))
                        style = "none" if categories or len(set(xs)) != len(xs) else "-"
                        ax.errorbar(xs, mid, yerr=[[m-l for m, l in zip(mid, lo)], [h-m for h, m in zip(hi, mid)]],
                                    label=variant, marker="o", linestyle=style, color=f"C{color}", capsize=3)
                if categories:
                    ax.set_xticks(list(coords.values()), values, rotation=18)
                ax.set_title(title, fontsize=10)
                ax.grid(True, alpha=.2)
            axes.flat[list(METRICS).index("tokens_per_s")].legend(loc="best", fontsize=7)
            mode_label = " [STAGED_ONLY]" if json.loads(key).get("capacity_modes") == "STAGED_ONLY" else ""
            fig.suptitle(axis_label + mode_label + "\nMedian and range of three rounds; × = individual eligible round")
            fig.supxlabel("Controls " + hashlib.sha256(key.encode()).hexdigest()[:12])
            pdf.savefig(fig)
            plt.close(fig)


def analysis(rows):
    by_arm = defaultdict(dict)
    for row in rows:
        by_arm[row["variant"]][row["round"]] = row
    profiles = {}
    for name, repeats in by_arm.items():
        profile = {}
        for field in ("onload_ms", "attention_ms", "acquire_thread_sum_ms", "gather_submit_thread_sum_ms",
                      "gather_drain_release_thread_sum_ms"):
            values = [r[field] for r in repeats.values()]
            if all(v is not None for v in values):
                profile[field] = median(values)
        profile["minimum_samples"] = {k: min(row[k] for row in repeats.values())
                                      for k in ("request_samples", "itl_samples", "miss_batch_samples")}
        profile["omitted_metrics"] = [k for k in METRICS if any(r[k] is None for r in repeats.values())]
        if all(r["materialized_bytes"] is not None and r["selected_bytes"] for r in repeats.values()):
            profile["median_host_bytes_per_selected_byte"] = median(
                r["materialized_bytes"] / r["selected_bytes"] for r in repeats.values())
        if all(r["issued_shards"] for r in repeats.values()):
            profile["median_selected_bytes_per_issued_shard"] = median(
                r["selected_bytes"] / r["issued_shards"] for r in repeats.values())
        thread_times = [k for k in profile if k.endswith("_thread_sum_ms")]
        if len(thread_times) == 3 and any(profile[k] for k in thread_times):
            profile["largest_transfer_thread_time_to_investigate"] = max(thread_times, key=profile.get)
        profiles[name] = profile
    pairs = [("staged", "required")] if "staged" in by_arm else [
        ("staged-low", "required-low"), ("staged-high", "required-high"),
        ("local-serial", "local-low"), ("local-low", "staged-low"), ("local-low", "required-low"),
        ("local-low", "staged-high"), ("local-low", "required-high")]
    deltas = []
    for base, candidate in pairs:
        if base not in by_arm or candidate not in by_arm:
            continue
        for phase in route_matrix.PHASES[1:]:
            a, b = by_arm[base][phase], by_arm[candidate][phase]
            # Only the two equivalent pool policies have a paired miss-layer sample-size gate.
            matched_route = base.startswith("staged") and candidate.startswith("required")
            deltas.append(dict(baseline=base, candidate=candidate, round=phase,
                               compared_policy="matched_transport" if matched_route else "deployment",
                               tokens_per_s_ratio=b["tokens_per_s"] / a["tokens_per_s"],
                               latency_delta_ms={metric: b[metric] - a[metric] for metric in METRICS
                                                 if metric != "tokens_per_s" and (matched_route or metric != "miss_batch_p99_ms")
                                                 and (metric != "steady_itl_p99_ms" or
                                                      a["itl_unchanged_samples"] == b["itl_unchanged_samples"])
                                                 and a[metric] is not None and b[metric] is not None}))
    return dict(phase_profile=profiles, round_differences=deltas)


def build(routes, capacity, out, plots="auto", capacity_modes="both"):
    if out.exists() and any(out.iterdir()):
        raise ValueError("use a fresh output directory to preserve earlier reports")
    points = []
    for root, family in ((routes, "route"), (capacity, "capacity")):
        if root is None:
            continue
        if not root.is_dir():
            raise ValueError(f"{family}: missing capture directory")
        candidates = [root / k for k in route_matrix.CELLS if (root / k).is_dir()] if family == "route" else [
            p.parent for p in sorted(root.glob("*/point.json"))]
        if not candidates:
            points.append(dict(cell=family, status="INCOMPLETE", gaps=["no captured points"], rows=[]))
        for directory in candidates:
            try:
                controls, rows, gaps = (route_point(root, directory.name) if family == "route"
                                        else capacity_point(directory, capacity_modes))
                status = "QUALIFIED" if not gaps else "FUNCTIONAL_ONLY"
            except (KeyError, ValueError, TypeError, OSError) as exc:
                controls, rows, gaps = {}, [], [str(exc)]
                status = "INCOMPLETE" if isinstance(exc, FileNotFoundError) else "INVALID"
            points.append(dict(experiment=family, cell=directory.name, controls=controls, rows=rows, gaps=gaps, status=status))

    seen = set()
    for point in points:
        ids = {r["capture_id"] for r in point["rows"]}
        if seen.intersection(ids):
            raise ValueError("timing capture reused across points")
        seen.update(ids)
    # Keep an empty but machine-readable report when the field run is blocked.
    out.mkdir(parents=True, exist_ok=True)
    rows = [row for p in points for row in p["rows"]]
    with (out / "rounds.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]) if rows else ["experiment", "cell", "variant", "round", *METRICS])
        writer.writeheader()
        writer.writerows(rows)
    groups = panels([p for p in points if p["rows"]])
    plot_status = "NO_CONTROLLED_SWEEP" if not groups else "DISABLED"
    if groups and plots != "off":
        try:
            _plot(out / "curves.pdf", groups)
            plot_status = "GENERATED"
        except ImportError:
            plot_status = "MATPLOTLIB_UNAVAILABLE"
    report = {
        "status": ("INVALID" if any(p["status"] == "INVALID" for p in points) else
                   "QUALIFIED" if points and all(p["status"] == "QUALIFIED" for p in points) else "PARTIAL"),
        "capacity_modes": (None if capacity is None else
                           "STAGED_ONLY" if capacity_modes == "staged" else "STAGED_AND_REQUIRED"),
        "plot_status": plot_status, "qualified_round_rows": len(rows),
        "curves": [{"axis": title, "axis_field": axis, "control_id": hashlib.sha256(key.encode()).hexdigest()[:12],
                    "fixed_conditions": json.loads(key), "cells": sorted({r["cell"] for _, r in entries})}
                   for (title, axis, key), entries in sorted(groups.items())],
        "measurement_notes": [
            "Request metrics come from token timestamps in the synthetic replay. The 256-sample threshold applies per round and metric.",
            "Steady ITL covers token intervals with no global admit/release; fewer than 256 intervals leave that p99 blank. Legacy captures lack these counters.",
            "Capacity offered history = requested high admission × bytes/request. Observed live history uses the measured peak of that arm.",
            "Local arms share the recorded scope, GPU, torch and environment ID. Record the same local replay checkout and copy-library build at deployment.",
            "Phase totals and transfer thread sums are medians across rounds. Parallel thread sums can overlap and cannot decompose a p99.",
            "Round-to-round ranges in the PDF are observed ranges, not statistical confidence intervals."
        ],
        "points": [({k: v for k, v in p.items() if k != "rows"} | (analysis(p["rows"]) if p["rows"] else {}))
                   for p in points],
    }
    (out / "report.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    return report


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--routes", type=Path, help="one topology directory containing route_matrix cell directories")
    p.add_argument("--capacity", type=Path, help="capacity_sweep output containing point directories")
    p.add_argument("--capacity-modes", choices=("both", "staged"), default="both",
                   help="require both pool routes, or explicitly analyze only the staged and local capacity arms")
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("--plots", choices=("auto", "off"), default="auto", help="write a PDF when matplotlib is installed")
    args = p.parse_args(argv)
    if args.routes is None and args.capacity is None:
        p.error("provide --routes or --capacity")
    if args.capacity_modes == "staged" and args.capacity is None:
        p.error("--capacity-modes staged needs capacity captures")
    try:
        report = build(args.routes, args.capacity, args.out, args.plots, args.capacity_modes)
        print(json.dumps({k: report[k] for k in ("status", "capacity_modes", "plot_status", "qualified_round_rows")}))
        return {"QUALIFIED": 0, "PARTIAL": 77, "INVALID": 2}[report["status"]]
    except (OSError, KeyError, TypeError, ValueError) as exc:
        print(json.dumps({"status": "INVALID", "reason": str(exc)}), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
