"""Measure an identical sparse gather on staged and required without replaying decode writes."""

import argparse
import json
import math
from pathlib import Path
import subprocess
import sys

from .field_budget import Budget, Deferred, budget_args


def review(rows):
    if set(rows) != {"staged", "required"}:
        raise ValueError("need both routes")
    baseline = rows["staged"]
    views = {}
    for mode, intervals in (("staged", "packed"), ("required", "owner")):
        row = rows[mode]
        caps = row["capabilities"]
        if (row["status"] != "verified" or row["cleanup"] != "purged" or row["all_hit_unchanged"] is not True
                or (caps["device"], caps["backend"], caps["route"], caps["intervals"]) !=
                   ("cuda", "datasystem", mode, intervals)):
            raise ValueError(f"{mode} did not verify its requested route")
        if any(row[key] != baseline[key] for key in ("trace", "selected_bytes", "unique_source_bytes",
                                                    "group_refs", "output_sha256")):
            raise ValueError("unequal trace, output or logical byte counts")
        trace = row["trace"]
        n = trace["steps"]
        if (trace["pattern"] != "mixed" or n < 2 or row["unique_source_bytes"] != n * 9216
                or row["selected_bytes"] != n * 13824):
            raise ValueError("unexpected mixed trace")
        view = {k: row[k] for k in ("publication_ns", "admission_ns", "release_ns", "purge_ns",
                                    "cold_group_bytes", "planned_source_bytes", "measured_source_bytes")}
        for group, expected in (("all", n), ("hot", (n + 1) // 2), ("cold", n // 2)):
            metrics = row["steps"][group]
            view[group] = {"n": expected}
            for metric in ("wall_ns", "thread_cpu_ns", "call_ns"):
                stats = metrics[metric]
                value = stats["p50"]
                if (stats["n"] != expected or not math.isfinite(value)
                        or value < 0 or (metric == "wall_ns" and not value)):
                    raise ValueError("missing or invalid gather sample")
                view[group][metric + "_p50"] = value
        views[mode] = view
    ratios = {g: views["required"][g]["wall_ns_p50"] / views["staged"][g]["wall_ns_p50"]
              for g in ("all", "hot", "cold")}
    return dict(status="EXPLORATORY_ONLY", physical_transport_verified=False,
                trace=baseline["trace"], output_sha256=baseline["output_sha256"],
                arms=views, required_over_staged_p50=ratios)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("staged", "required", "out"):
        parser.add_argument("--" + arg, type=Path, required=True)
    parser.add_argument("--reverse", action="store_true")
    parser.add_argument("--steps", type=int, default=16)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--seed", type=int, default=917)
    budget_args(parser)
    args = parser.parse_args(argv)
    if args.steps < 2 or args.warmup < 0 or args.seed < 0:
        parser.error("invalid steps, warmup or seed")
    gate = Budget(args.budget_seconds, args.deadline_unix)
    args.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    rows = {}
    order = ("required", "staged") if args.reverse else ("staged", "required")
    try:
        for mode in order:
            command = [sys.executable, "-B", "-m", "onload_tests.portable_onload_probe",
                       "--config", str(getattr(args, mode)), "--mode", mode, "--device", "cuda",
                       "--pattern", "mixed", "--seed", str(args.seed), "--objects", "4", "--fanout", "2",
                       "--ranges", "3", "--page-rows", "64", "--row-bytes", "576",
                       "--warmup", str(args.warmup), "--steps", str(args.steps)]
            with gate.job(mode), (args.out / (mode + ".json")).open("xb") as stream:
                result = subprocess.run(command, stdout=stream)
                if result.returncode:
                    return 77 if result.returncode == 77 else 1
            rows[mode] = json.loads((args.out / (mode + ".json")).read_bytes())
    except Deferred as exc:
        return exc.report()
    summary = dict(review(rows), order=order)
    output = json.dumps(summary, sort_keys=True, allow_nan=False)
    (args.out / "summary.json").write_text(output + "\n")
    print(output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
