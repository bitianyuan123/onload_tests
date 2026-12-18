"""Audit R4 local evidence. Report logical bytes, overlapping timers and policy differences separately."""

import argparse
from collections import Counter
import json
import math
from pathlib import Path
from statistics import median
import sys

from .field_archive import ARMS, ROUNDS, digest, numbers, require, strict_json
from .residency_audit import _diagnostics, _load, _metrics, _tokens
from .residency_matrix import TUNABLE
from .replay_workload import ReplaySpec, run_replay


RAIL_TIMES = ("source_acquire", "export_and_bind", "post_ack", "cq_wait", "visibility", "release")


def _receipt(raw):
    # R4 appends a location note as a second JSON object. Never follow or print its paths.
    try:
        return strict_json(raw)
    except json.JSONDecodeError:
        lines = [line for line in raw.splitlines() if line.strip()]
        require(len(lines) == 2 and set(strict_json(lines[1])) == {"plan", "out", "note"},
                "unexpected receipt trailer")
        return strict_json(lines[0])


def _verify_plan(root, runs):
    path = root / "final" / "r4-final-archive-plan.json"
    if not path.exists():
        return False
    manifest = strict_json((root / "review" / "manifest.json").read_bytes())
    raw = path.read_bytes().replace(b"\r\n", b"\n")
    plan = strict_json(raw)
    canonical = (json.dumps(plan, indent=2) + "\n").encode()
    require(manifest["plan_sha256"] in (digest(raw), digest(canonical)), "plan digest mismatch")
    matrices = {m["matrix"]: m["plan_id"] for m in plan["matrices"]}
    require(len(plan["runs"]) == len(runs) and len(matrices) == len(plan["matrices"]), "plan count mismatch")
    for rid, job in enumerate(plan["runs"], 1):
        row = runs[rid]
        require(all(row[k] == job[k] for k in ("matrix", "round", "arm"))
                and matrices[row["matrix"]] == row["plan_id"], "foreign run or plan")
    return True


def _ratio(n, d):
    return n / d if d else None


def _read(row):
    tx, sdk, counters = row["transfer"], row["sdk"], row["counters"]
    selected = counters["selected_onload_bytes"]
    obj = tx.get("read_object_bytes")
    base = tx.get("write_base_read_bytes", 0)
    out = dict(selected_bytes=selected, referenced_bytes=obj, write_base_bytes=base,
               referenced_over_selected=_ratio(obj, selected) if obj is not None else None)
    if row["arm"] not in ("staged", "ds-local", "required"):
        return out
    require(tx["read_selected_bytes"] == selected and not tx.get("read_rh2d_fallback_pages"),
            "selected byte or fallback mismatch")
    out.update(numbers(tx, "read_pages read_tail_pages read_host_cache_pages read_staging_pages read_rh2d_pages "
                       "read_rh2d_selected_bytes read_direct_groups read_direct_serial_pages"))
    out.update(numbers(sdk, "read_native_calls read_native_keys materialized_bytes"))
    out["transfer_s"] = {k: tx[k + "_ns"] / 1e9 for k in
                         ("acquire", "gather_submit", "gather_drain_release", "read") if k + "_ns" in tx}
    if "materialized_bytes" in sdk:
        materialized = sdk["materialized_bytes"]
        out["sdk_over_selected"] = _ratio(materialized, selected)
        # Plain staged loads its write base via the SDK. Registered fills and direct reads
        # can have different accounting, so only separate the base after reconciling the bytes.
        hot, tail = tx.get("read_host_cache_pages", 0), tx.get("read_tail_pages", 0)
        cold = tx.get("read_staging_pages", 0)
        if (row["arm"] != "required" and not sdk.get("host_cache_registered_fills")
                and obj is not None and cold and cold + hot + tail == tx["read_pages"]
                and obj % tx["read_pages"] == 0 and materialized - base == cold * (obj // tx["read_pages"])):
            out.update(onload_materialized_bytes=materialized - base,
                       onload_over_selected=_ratio(materialized - base, selected))
            payload = tx.get("host_cache_miss_selected_bytes", None if tail or hot else selected)
            if payload is not None:
                require(0 <= payload <= selected, "incorrect cold bytes")
                out.update(cold_selected_bytes=payload, onload_over_cold=_ratio(materialized - base, payload))
    rails = row["rails"]["device"]
    if row["arm"] == "required":
        require(len(rails) == counters.get("configured_rail_count", 0), "missing configured rail")
    if rails:
        require(row["arm"] == "required"
                and all(r["posted_wrs"] == r["completed_wrs"] and r["posted_bytes"] == r["completed_bytes"]
                        and not r["cq_errors"] for r in rails.values()), "rail completion mismatch")
        totals = Counter()
        for rail in rails.values():
            totals.update(rail)
        direct, size = tx["read_rh2d_pages"], tx["read_rh2d_selected_bytes"]
        require(direct > 0 and size == totals["completed_bytes"], "direct payload mismatch")
        out.update(rails=len(rails), completed_bytes=size, completed_wrs=totals["completed_wrs"],
                   bytes_per_direct_page=size / direct, read_ms_per_direct_page=tx["read_ns"] / direct / 1e6,
                   rail_s={k: totals[k + "_ns"] / 1e9 for k in RAIL_TIMES if k + "_ns" in totals})
    return out


def _correlation(xs, ys):
    dx, dy = sum(xs) / len(xs), sum(ys) / len(ys)
    a = [x - dx for x in xs]
    b = [y - dy for y in ys]
    return _ratio(sum(x * y for x, y in zip(a, b)),
                  math.sqrt(sum(x * x for x in a) * sum(y * y for y in b)))


def _diagnose(row, samples, intervals):
    layers = samples["layers"]
    stats = _diagnostics(row, layers, intervals)
    if "seal_confirmed" in row["transfer"]:
        stats["outside_layers"] = {
            key: row["transfer"][key] - sum(r["transfer"].get(key, 0) for r in layers)
            for key in ("seal_wait_ns", "seal_confirmed") if key in row["transfer"]}
        require(min(stats["outside_layers"].values()) >= 0, "invalid seal totals")
    warm = row["policy"]["warmup_steps"]
    steady = [r for r in layers if all(step >= warm for _, step, _ in r["requests"])]
    onload = [r["onload_ns"] for r in steady]
    fields = ("read_rh2d_pages", "read_rh2d_selected_bytes", "posted_wrs", "host_cache_miss_pages",
              "read_selected_bytes", "sdk_read_native_ns")
    stats["onload_pearson"] = {
        k: _correlation([r["transfer"].get(k, 0) for r in steady], onload)
        for k in fields if any(k in r["transfer"] for r in steady)}
    direct = [r["transfer"] for r in steady if r["transfer"].get("read_rh2d_pages")]
    if direct:
        stats["median_layer_ms_per_direct_page"] = {
            k: median(t.get(k + "_ns", 0) / t["read_rh2d_pages"] / 1e6 for t in direct)
            for k in RAIL_TIMES if any(k + "_ns" in t for t in direct)}
    system = samples.get("system")
    if system:
        stats["system"] = {k: sum(r[k] for r in system if k in r)
                           for k in ("main_runqueue_ns", "main_runtime_ns", "group_nr_throttled", "group_nr_periods")
                           if any(k in r for r in system)}
    return stats


def _summary(row, samples, intervals):
    runtime, work, shape = row["runtime"], row["workload"], row["shape"]
    tuning = row.get("tuning") or {}
    config = dict(numbers(work, "seed requests steps context_rows layers topk hot_rows hotspot_fraction miss_count"),
                  **numbers(shape, "page_rows heads head_dim"),
                  **numbers(runtime, "request_kv_bytes batch_size max_active io_workers"),
                  **numbers(row["occupancy"], "observed_peak_active"),
                  warmup=row["policy"]["warmup_steps"], decode_writeback=runtime.get("decode_writeback", False),
                  cache_bytes=row["policy"].get("capacity_bytes", 0),
                  env=numbers(tuning.get("env"), " ".join(TUNABLE)))
    metrics = _metrics(row, intervals)
    summary = dict(run=row["run"], matrix=row["matrix"], arm=row["arm"], trial=row["round"],
                   diagnostic=row["diagnostic"], config=config, read=_read(row),
                   metrics=numbers(metrics, "wall_s active_s whole_tps active_tps steady_active_tokens_per_s "
                                   "steady_batch_tps distinct_intervals steady_layers steady_itl_ms "
                                   "active_onload_pct onload_s onload_p50_ms onload_p99_ms "
                                   "cpu_ms_token publish_s release_pool_s writeback_s decode_commits "
                                   "writeback_boundary_p50_ms decode_write_metadata_s history_write_metadata_s "
                                   "read_native_s steady_cache_bytes_pct steady_a_replica_pct"),
                   **numbers(row["counters"], "decode_superseded_objects decode_committed_bytes "
                             "decode_written_bytes decode_unsealed_bytes decode_replace_discard_ns"))
    if "steady_itl_ms" in summary["metrics"]:
        summary["metrics"]["steady_itl_p99_ms"] = summary["metrics"].pop("steady_itl_ms")
    summary["metrics"]["steady_itl_p95_ms"] = row["request"]["steady_itl_ms"]["p95"]
    if row["diagnostic"]:
        summary["diagnosis"] = _diagnose(row, samples, intervals)
    return summary


def _compare(a, b):
    differences = [k for k in ("workload", "shape", "layout_sha256", "diagnostic", "policy", "tuning")
                   if a.get(k) != b.get(k)]
    for group, fields in (("runtime", ("batch_size", "max_active", "decode_writeback", "io_workers", "request_kv_bytes")),
                          ("ids", ("software_id", "residency_environment_id", "trace_id", "batch_schedule_id",
                                   "placement_id", "common_config_id", "client_id", "route_config_id"))):
        differences.extend(k for k in fields if a[group].get(k) != b[group].get(k))
    for key in ("plan_id", "matrix"):
        if a[key] != b[key]:
            differences.append(key)
    return dict(runs=[a["run"], b["run"]], differing_fields=differences)


class _ObjectTrace:
    """Count reads from committed pages, keeping each request and layer independent."""

    def __init__(self, spec, rows):
        self.decode_steps = spec.steps
        self.context = spec.context_rows
        self.rows = rows
        self.histogram = Counter()
        self.payload_rows = self.tail_pages = 0
        self.chunks = Counter({n: 0 for n in (1, 4, 16, 64, rows) if n <= rows and not rows % n})

    def admit(self, request_id):
        pass

    def release(self, request_id):
        pass

    def layer(self, layer_id, selections):
        for selection in selections:
            sealed_end = (self.context + selection.step) // self.rows * self.rows
            rows = [row for row, _ in selection.misses if row < sealed_end]
            self.tail_pages += int(len(rows) != len(selection.misses))
            self.payload_rows += len(rows)
            self.histogram[len({r // self.rows for r in rows})] += 1
            for n in self.chunks:
                self.chunks[n] += len({r // n for r in rows})


def _project(row):
    runtime, shape = row["runtime"], row["shape"]
    spec, rows = ReplaySpec(**row["workload"]), shape["page_rows"]
    require(row["arm"] == "required" and shape["layout"] == "linear" and runtime["decode_writeback"]
            and not spec.arrival_interval_ms and spec.pattern != "recorded" and not spec.context_rows % rows
            and not row["policy"].get("capacity_bytes") and not row["tuning"]["env"].get("HISPARSE_ASYNC_SEAL_DEPTH"),
            "projection needs aligned linear direct reads with synchronous tails and simultaneous arrivals")
    trace = _ObjectTrace(spec, rows)
    result = run_replay(spec, trace, max_active=runtime["max_active"], batch_size=runtime["batch_size"])
    require(all(result[k] == row["ids"][k] for k in ("trace_id", "batch_schedule_id")), "different trace")
    width, rem = divmod(runtime["request_kv_bytes"], spec.layers * spec.context_rows)
    tx = row["transfer"]
    require(not rem and width and trace.chunks[rows] == tx["read_rh2d_pages"]
            and trace.payload_rows * width == tx["read_rh2d_selected_bytes"]
            and trace.tail_pages == tx.get("read_tail_pages", 0), "different direct payload or tail")
    capacity = runtime["window_bytes"] // (rows * width)
    require(capacity > 0 and spec.topk <= 4096, "unsupported window or selection size")
    batches = {}
    for limit in (1, 2, 4, 8, 16, 64):
        cap = min(capacity, limit)
        batches[limit] = sum(count * ((n + cap - 1) // cap) for n, count in trace.histogram.items())
    return dict(estimate_only=True, trace_matched=True, max_window_pages=capacity,
                request_layer_histogram=dict(sorted(trace.histogram.items())), batches_by_limit=batches,
                aligned_source_bytes_by_chunk_rows={n: count * width * n for n, count in trace.chunks.items()})


def audit(root, *, compare=(), project=()):
    runs, samples, result = _load(root, parse_receipt=_receipt, include_system=True)
    result["plan_matched"] = _verify_plan(root, runs)
    summaries, checked = [], {}
    for rid, row in runs.items():
        require(row["status"] == "OK" and row["arm_attested"] is True and row["arm"] in ARMS
                and row["round"] in ROUNDS and row["diagnostic"] is row["layer_trace_enabled"]
                and type(row["diagnostic"]) is bool and type(row["matrix"]) is int, "invalid or incomplete trial")
        intervals = _tokens(samples[rid]["requests"], row)
        key = row["matrix"], row["arm"]
        require((row["round"] == "check") == row["runtime"]["verify"], "mixed check and timing")
        if row["round"] == "check":
            require(key not in checked, "duplicate check")
            _read(row)
            checked[key] = row
            continue
        require(key in checked and not _compare(checked[key], row)["differing_fields"], "missing or mismatched check")
        summaries.append(_summary(row, samples[rid], intervals))
    ids = {r["run"] for r in summaries}
    require(all(a in ids and b in ids for a, b in compare) and set(project) <= ids, "expected timed runs")
    for summary in summaries:
        if summary["run"] in project:
            summary["projection"] = _project(runs[summary["run"]])
    result.update(checks=len(checked), trials=summaries,
                  comparisons=[_compare(runs[a], runs[b]) for a, b in compare])
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--compare", nargs=2, type=int, action="append", default=[], metavar=("RUN_A", "RUN_B"))
    parser.add_argument("--runs", nargs="+", type=int, help="only print these timed run numbers after auditing all")
    parser.add_argument("--project", nargs="+", type=int, default=[], help="simulate batch and chunk counts on timed direct runs")
    args = parser.parse_args(argv)
    try:
        report = audit(args.root, compare=args.compare, project=args.project)
        if args.runs:
            require(set(args.runs) <= {r["run"] for r in report["trials"]}, "unknown timed trial")
            report["trials"] = [r for r in report["trials"] if r["run"] in args.runs]
        print(json.dumps(report, allow_nan=False, indent=2))
    except BrokenPipeError:
        return 0
    except (OSError, KeyError, ValueError, TypeError, ArithmeticError, IndexError, AttributeError):
        print("R4 audit failed. Check input integrity, sampling, check trials and run numbers.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
