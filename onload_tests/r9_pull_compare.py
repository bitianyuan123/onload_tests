"""Same-trace CUDA screen for the fused R9 branch. Never infer physical UDMA from a software report."""

import argparse
import json
import math
from pathlib import Path
import subprocess
import sys

from .field_budget import Budget, Deferred, budget_args

ROUTES = {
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


def review(rows):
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
                          cache_drain_ns=row.get("cache_drain_ns"),
                          sdk_materialized=row["measured_source_bytes"], foreground_read_bytes=fg,
                          background_read_bytes=bg, combined_read_bytes=None if fg is None else fg + bg,
                          local_hits=tx.get("read_host_cache_pages", 0), owner_batches=tx.get("read_owner_batches", 0),
                          counters={k: v for k, v in tx.items() if k.startswith(("pull_", "row_"))},
                          **({"row_cache": metrics} if cached_rows else {}))
    return dict(status="SOFTWARE_CHECK_ONLY", trace=first["trace"], output_sha256=first["output_sha256"],
                selected=first["selected_bytes"], unique=first["unique_source_bytes"], order=list(rows),
                arms=arms, physical_transport_verified=False)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arm", nargs=2, metavar=("NAME", "JSON"), action="append", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--reverse", action="store_true")
    parser.add_argument("--diagnostic", action="store_true")
    parser.add_argument("--layout", choices=("linear", "c4"), default="linear")
    parser.add_argument("--pattern", choices=("mixed", "hot", "cold", "sticky", "burst", "spread", "phase", "onehot"), default="mixed")
    for key, default in (("warmup", 0), ("steps", 16), ("seed", 917), ("objects", 4), ("ranges", 3),
                         ("fanout", 2), ("row-bytes", 576), ("page-rows", 64), ("cold-groups", 4)):
        parser.add_argument("--" + key, type=int, default=default)
    budget_args(parser)
    args = parser.parse_args(argv)
    if len(dict(args.arm)) != len(args.arm) or any(name not in ROUTES for name, _ in args.arm):
        parser.error("each arm once from " + ", ".join(ROUTES))
    if args.layout == "c4" and (args.page_rows, args.row_bytes) != (64, 584):
        parser.error("use --page-rows 64 --row-bytes 584 for c4")
    if args.pattern in ("burst", "spread", "phase", "onehot") and (args.objects, args.ranges, args.fanout, args.page_rows) != (8, 4, 1, 64):
        parser.error("use --objects 8 --ranges 4 --fanout 1 --page-rows 64 for burst/spread")
    if args.pattern == "sticky" and args.ranges < 2:
        parser.error("sticky requires at least two selected rows")
    gate = Budget(args.budget_seconds, args.deadline_unix)
    args.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    rows = {}
    try:
        for name, path in args.arm[::-1] if args.reverse else args.arm:
            mode, _, hybrid = ROUTES[name]
            command = [sys.executable, "-B", "-m", "onload_tests.portable_onload_probe", "--config", path,
                       "--device", "cuda", "--mode", mode]
            for k in ("pattern", "layout", "warmup", "steps", "seed", "objects", "ranges", "fanout", "row_bytes",
                      "page_rows", "cold_groups"):
                command += ["--" + k.replace("_", "-"), str(getattr(args, k))]
            if hybrid:
                command.append("--hybrid")
            if args.diagnostic:
                command += ["--step-output", str(args.out / (name + "-steps.jsonl"))]
            report = args.out / (name + ".json")
            with gate.job("arm"), report.open("xb") as out:
                rc = subprocess.run(command, stdout=out).returncode
                if rc:
                    return 77 if rc == 77 else 1
            rows[name] = json.loads(report.read_bytes())
            review(rows)
    except Deferred as exc:
        return exc.report()
    summary = json.dumps(review(rows), sort_keys=True)
    (args.out / "summary.json").write_text(summary + "\n")
    print(summary)
    return 0


if __name__ == "__main__":
    sys.exit(main())
