"""Same-trace CUDA screen for the fused R9 branch. Never infer physical UDMA from a software report."""

import argparse
import json
import math
import os
from pathlib import Path
import subprocess
import sys

from .field_budget import Budget, Deferred, budget_args

ROUTES = {
    "rounds": ("staged", "rounds", False),
    "packed": ("staged", "packed", False),
    "write": ("required", "owner", False),
    "pull-host": ("staged", "pull", False),
    "pull-gpu": ("required", "pull", False),
    "write-cache": ("required", "owner", True),
    "pull-cache": ("required", "pull", True),
    "packed-rows": ("staged", "packed", False),
    "pull-host-rows": ("staged", "pull", False),
    "write-rows": ("required", "owner", True),
    "pull-gpu-rows": ("required", "pull", True),
}


def _check_arms(names):
    if not ({"write", "pull-gpu"} < set(names) <= {"write", "pull-gpu", "rounds", "packed", "pull-host"}):
        raise ValueError("require pure write, pull-gpu and at least one of rounds, packed or pull-host")


def _check_route(name, row):
    trace = row["trace"]
    steps = trace["steps"]
    pages = steps * trace["objects"] * trace["fanout"]
    selected, unique = row["selected_bytes"], row["unique_source_bytes"]
    tx, sdk, rails = (row["evidence"][k] for k in ("transfer", "sdk", "rails"))
    direct = name in ("write", "pull-gpu")
    if (selected != pages * trace["ranges"] * trace["row_bytes"] or not 0 < unique <= selected
            or tx.get("read_pages") != pages or tx.get("read_selected_bytes") != selected
            or tx.get("read_rh2d_pages", 0) != (pages if direct else 0)
            or tx.get("read_host_cache_selected_bytes") or tx.get("read_sparse_fallback_pages")):
        raise ValueError(f"{name} incomplete delivery, fallback or host hit")
    lane = {"pull-gpu": "pull_gpu", "pull-host": "pull_staged"}.get(name)
    gauges = ("pull_bar1_windows", "pull_bar1_registered_bytes")
    if name == "pull-gpu":
        closed = row["evidence"].get("bar1_after_close", {})
        if any(type(tx.get(k)) is not int or tx[k] <= 0 or type(closed.get(k)) is not int or closed[k] != 0
               for k in gauges):
            raise ValueError("missing active BAR1 registration or incomplete release")
    elif any(tx.get(k) for k in gauges):
        raise ValueError(f"{name} unexpectedly used local BAR1 READ registration")
    for other in ("pull_gpu", "pull_staged", "pull_fill"):
        if other != lane and any(v for k, v in tx.items() if k.startswith(other + "_")):
            raise ValueError(f"{name} unexpected {other} activity")
    if name == "write":
        batches = tx.get("read_owner_batches", 0)
        if (not steps <= batches <= pages or tx.get("read_owner_batch_pages") != pages
                or tx.get("read_rh2d_selected_bytes") != selected
                or sum(r.get("device_gather_calls", 0) for r in rails.values()) != batches
                or sum(r.get("completed_bytes", 0) for r in rails.values()) != selected):
            raise ValueError("incomplete owner WRITE receipts")
        for rail in rails.values():
            if not rail:
                continue
            if (rail.get("posted_wrs", 0) != rail.get("completed_wrs", 0)
                    or rail.get("posted_bytes", 0) != rail.get("completed_bytes", 0) or rail.get("cq_errors")
                    or (rail.get("posted_bytes") and not 0 < rail.get("cq_batches", 0) <= rail.get("posted_wrs", 0))):
                raise ValueError("incomplete owner WRITE completions")
    elif (tx.get("read_owner_batches") or tx.get("read_owner_batch_pages")
          or any(r.get("device_gather_calls") or r.get("posted_bytes") for r in rails.values())):
        raise ValueError(f"{name} unexpectedly used owner WRITE")
    if lane:
        wr, posts, sges = (tx.get(lane + "_" + k, 0) for k in ("wrs", "posts", "sges"))
        if (not steps <= tx.get(lane + "_batches", 0) <= posts <= wr <= sges <= tx[lane + "_bytes"]
                or tx.get("pull_selected_bytes") != selected or tx.get("pull_unique_bytes") != unique
                or tx.get("read_pull_staged_pages", 0) != (0 if direct else pages)
                or row["measured_source_bytes"] is not None):
            raise ValueError(f"{name} incomplete READ accounting")
    elif name in ("rounds", "packed"):
        if (sdk.get("read_native_calls", 0) <= 0 or row["measured_source_bytes"] != unique
                or row.get("planned_source_bytes") != unique or row.get("cold_group_bytes") != unique):
            raise ValueError(f"{name} baseline requires exact uncached materialization")


def _rh2d_comparison(rows, diagnostic):
    _check_arms(rows)
    for name, row in rows.items():
        _check_route(name, row)
    read = rows["pull-gpu"]["steps"]["all"]
    ratios = {}
    for name, row in rows.items():
        if name == "pull-gpu":
            continue
        stats = row["steps"]["all"]
        ratios[name] = {}
        for metric in ("wall", "thread_cpu"):
            a, b = stats[metric + "_ns"]["p99"], read[metric + "_ns"]["p99"]
            if min(a, b) <= 0:
                raise ValueError("missing positive p99")
            ratios[name][metric + "_p99"] = a / b
    return dict(baseline_over_gpu_read=ratios, diagnostic=diagnostic,
                p99_exploratory=diagnostic or read["wall_ns"]["n"] < 1000)


def review(rows, *, require_rh2d=False, diagnostic=False):
    if not rows:
        raise ValueError("no arms")
    first = next(iter(rows.values()))
    arms = {}
    for name, row in rows.items():
        mode, intervals, hybrid = ROUTES[name]
        cap = row["capabilities"]
        cached_rows = name.endswith("-rows")
        host_fill = "rows" if cached_rows else "dualreg" if hybrid else "none"
        if (row["status"] != "verified" or row["cleanup"] != "purged" or row["all_hit_unchanged"] is not True
                or (cap["device"], cap["backend"], cap["route"], cap["intervals"], cap["host_fill"])
                != ("cuda", "datasystem", mode, intervals, host_fill)):
            raise ValueError(f"{name} failed route or cleanup checks")
        if any(row[k] != first[k] for k in ("trace", "output_sha256", "selected_bytes",
                                            "unique_source_bytes", "group_refs")):
            raise ValueError("trace, logical work or output mismatch")
        tx = row["evidence"]["transfer"]
        sdk = row["evidence"]["sdk"]
        n = row["trace"]["steps"]
        stats = row["steps"]["all"]
        if (sdk.get("resolve_calls") or row["admission"]["sdk"].get("resolve_calls") != 1
                or tx.get("pull_demand_prepare_calls") or tx.get("pull_prepare_calls")
                or tx.get("read_rh2d_fallback_pages") or tx.get("pull_retire_calls")):
            raise ValueError("control work or fallback in decode")
        for key in ("wall_ns", "thread_cpu_ns", "call_ns"):
            q = stats[key]
            samples = [q[k] for k in ("p50", "p95", "p99", "max")]
            if (q["n"] != n or samples != sorted(samples)
                    or any(not math.isfinite(v) or v < 0 for v in samples) or not samples[-1]):
                raise ValueError("invalid samples")
        lane = "pull_gpu" if mode == "required" else "pull_staged"
        fg = tx.get(lane + "_bytes", 0) if intervals == "pull" else None
        bg = tx.get("pull_fill_bytes", 0)
        if not hybrid and (bg or (not cached_rows and tx.get("read_host_cache_pages"))):
            raise ValueError("unexpected host cache traffic")
        expected = (row["unique_source_bytes"] if mode == "staged" else
                    row["selected_bytes"] - tx.get("read_host_cache_selected_bytes", 0))
        metrics = {}
        if cached_rows:
            from .portable_onload_probe import row_accounting

            trace = row["trace"]
            pages = n * trace["objects"] * trace["fanout"]
            metrics = row_accounting(tx, row["selected_bytes"], row["unique_source_bytes"],
                                     trace["row_bytes"], pages, n)
            if metrics != row.get("row_cache"):
                raise ValueError("incorrect row cache summary")
            if mode == "staged":
                expected = metrics["cold_unique_bytes"]
                if (row["cold_group_bytes"] != expected or row["planned_source_bytes"] != expected
                        or (intervals == "packed" and row["measured_source_bytes"] != expected)):
                    raise ValueError("unexpected cold staged row traffic")
            elif (metrics["fill_bytes"] != bg or not row["admission"]["transfer"].get("pull_prepared_objects")
                  or tx.get("read_rh2d_pages", 0) != pages - tx.get("read_host_cache_pages", 0)):
                raise ValueError("missing hybrid row traffic evidence")
            if intervals == "pull" and tx.get("pull_unique_bytes", 0) != metrics["cold_unique_bytes"]:
                raise ValueError("unexpected cold row union")
        elif row.get("row_cache") is not None or tx.get("row_requests"):
            raise ValueError("row cache active in reference arm")
        if intervals == "pull":
            if (fg != expected or sdk.get("read_native_calls") or
                    not row["admission"]["transfer"].get("pull_prepared_objects")):
                raise ValueError("unaccounted READ data")
        for prefix in (lane, "pull_fill"):
            wr = tx.get(prefix + "_wrs", 0)
            traffic = tx.get(prefix + "_bytes", 0)
            if (wr != tx.get(prefix + "_completions", 0) or bool(wr) != bool(traffic)
                    or sum(v for k, v in tx.items() if k.startswith(prefix + "_rail_") and k.endswith("_bytes"))
                    != traffic):
                raise ValueError("READ rail or CQ mismatch")
        arms[name] = dict(wall_ns=stats["wall_ns"], thread_cpu_ns=stats["thread_cpu_ns"],
                          first_ns=row["steps"]["first"]["wall_ns"], admission_ns=row["admission_ns"],
                          release_ns=row["release_ns"], teardown_ns=row["teardown_ns"],
                          cache_drain_ns=row.get("cache_drain_ns"), target_ns=row.get("target_ns"),
                          bar1_prepare_ns=row.get("bar1_prepare_ns"), target_release_ns=row.get("target_release_ns"),
                          sdk_materialized=row["measured_source_bytes"], foreground_read_bytes=fg,
                          reader={k: sdk.get(k, 0) for k in (
                              "read_native_calls", "read_native_keys", "read_native_ns", "sparse_copy_bytes",
                              "sparse_copy_ns", "sparse_contiguous_bytes", "sparse_split_plans")},
                          background_read_bytes=bg, combined_read_bytes=None if fg is None else fg + bg,
                          local_hits=tx.get("read_host_cache_pages", 0), owner_batches=tx.get("read_owner_batches", 0),
                          counters={k: v for k, v in tx.items() if k.startswith(("pull_", "row_"))},
                          **({"row_cache": metrics} if cached_rows else {}))
    comparison = {"rh2d_comparison": _rh2d_comparison(rows, diagnostic)} if require_rh2d else {}
    return dict(status="SOFTWARE_CHECK_ONLY", trace=first["trace"], output_sha256=first["output_sha256"],
                selected=first["selected_bytes"], unique=first["unique_source_bytes"], order=list(rows),
                arms=arms, physical_transport_verified=False, **comparison)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arm", nargs=2, metavar=("NAME", "JSON"), action="append", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--reverse", action="store_true")
    parser.add_argument("--diagnostic", action="store_true")
    parser.add_argument("--gpu-target-factory", metavar="module:factory", help="same CUDA holder factory for every arm")
    parser.add_argument("--prepare-bar1", action="store_true", help="pre-register only on active GPU READ arms")
    parser.add_argument("--require-rh2d", action="store_true",
                        help="require and compare uncached staged, B WRITE and A GPU READ with per-route accounting")
    parser.add_argument("--layout", choices=("linear", "c4"), default="linear")
    parser.add_argument("--pattern", choices=("mixed", "hot", "cold", "sticky", "burst", "spread", "phase", "onehot"), default="mixed")
    for key, default in (("warmup", 0), ("steps", 16), ("seed", 917), ("objects", 4), ("ranges", 3),
                         ("fanout", 2), ("row-bytes", 576), ("page-rows", 64), ("cold-groups", 4)):
        parser.add_argument("--" + key, type=int, default=default)
    budget_args(parser)
    args = parser.parse_args(argv)
    if len(dict(args.arm)) != len(args.arm) or any(name not in ROUTES for name, _ in args.arm):
        parser.error("each arm once from " + ", ".join(ROUTES))
    if args.prepare_bar1 and not any(name in ("pull-gpu", "pull-gpu-rows", "pull-cache") for name, _ in args.arm):
        parser.error("--prepare-bar1 requires a GPU READ arm")
    if args.require_rh2d:
        try:
            _check_arms(dict(args.arm))
        except ValueError as exc:
            parser.error(str(exc))
    if args.layout == "c4" and (args.page_rows, args.row_bytes) != (64, 584):
        parser.error("use --page-rows 64 --row-bytes 584 for c4")
    if args.pattern in ("burst", "spread", "phase", "onehot") and (args.objects, args.ranges, args.fanout, args.page_rows) != (8, 4, 1, 64):
        parser.error("use --objects 8 --ranges 4 --fanout 1 --page-rows 64 for burst/spread")
    if args.pattern == "sticky" and args.ranges < 2:
        parser.error("sticky requires at least two selected rows")
    gate = Budget(args.budget_seconds, args.deadline_unix)
    args.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    trace = {k: getattr(args, k) for k in ("pattern", "layout", "warmup", "steps", "seed", "objects", "ranges",
                                         "fanout", "row_bytes", "page_rows", "cold_groups")}
    rows = {}
    try:
        for name, path in args.arm[::-1] if args.reverse else args.arm:
            mode, _, hybrid = ROUTES[name]
            command = [sys.executable, "-B", "-m", "onload_tests.portable_onload_probe", "--config", path,
                       "--device", "cuda", "--mode", mode]
            for key, value in trace.items():
                command += ["--" + key.replace("_", "-"), str(value)]
            if args.gpu_target_factory:
                command += ["--gpu-target-factory", args.gpu_target_factory]
            prewarm = args.prepare_bar1 and name in ("pull-gpu", "pull-gpu-rows", "pull-cache")
            if prewarm:
                command.append("--prepare-bar1")
            if hybrid:
                command.append("--hybrid")
            if args.diagnostic:
                command += ["--step-output", str(args.out / (name + "-steps.jsonl"))]
            report = args.out / (name + ".json")
            with gate.job("arm"), report.open("xb") as out:
                env = os.environ.copy()
                if name in ("rounds", "packed", "packed-rows"):
                    env["HISPARSE_PACKED_INTERVALS"] = "0" if name == "rounds" else "1"
                rc = subprocess.run(command, stdout=out, env=env).returncode
                if rc:
                    return 77 if rc == 77 else 1
            rows[name] = json.loads(report.read_bytes())
            if (bool(rows[name].get("holder_target")) != bool(args.gpu_target_factory)
                    or bool(rows[name].get("bar1_prepare_ns")) != prewarm):
                raise ValueError(f"{name} target allocation or BAR1 admission does not match the command")
            if args.require_rh2d and any(rows[name]["trace"].get(k) != v for k, v in trace.items()):
                raise ValueError(f"{name} does not match the requested trace")
            review(rows)
    except Deferred as exc:
        return exc.report()
    summary = json.dumps(review(rows, require_rh2d=args.require_rh2d, diagnostic=args.diagnostic), sort_keys=True)
    (args.out / "summary.json").write_text(summary + "\n")
    print(summary)
    return 0


if __name__ == "__main__":
    sys.exit(main())
