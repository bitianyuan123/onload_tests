"""Additive decomposition on per-step paired clocks, after BW22 final validation."""

import argparse
import csv
import json
from dataclasses import asdict, replace
from pathlib import Path
from statistics import median

from bw20_report import pct
from bw22_final import inventory, schedule, signature
from bw23_review import inspect_runtime, phase, provenance
from probe_pd import require

CLOCKS = ("prepare", "onload", "write", "finish")
NESTED = (
    "cpu",
    "process_cpu",
    "gpu_onload",
    "plan",
    "acquire",
    "read_row_gather",
    "read_ds_map_prepare",
    "read_row_window_wait_release",
)


def compare(a, b):
    c = a["case"]
    left, right = a["samples"], b["samples"]
    require(
        a["trace"] == b["trace"]
        and len(left) == len(right) == 128
        and all(x["misses_by_request"] == y["misses_by_request"] for x, y in zip(left, right)),
        "unequal trace or miss vectors",
    )
    for label in ("all", "cold", "new", "after_new", "append", "seal"):
        rows = [(x, y) for i, (x, y) in enumerate(zip(left, right)) if label == "all" or label == phase(i)]

        def diff(key):
            return [y.get(key, 0) - x.get(key, 0) for x, y in rows]

        stage = {k: sum(diff(k + "_ns")) for k in CLOCKS}
        wall = diff("wall_ns")
        require(sum(stage.values()) == sum(wall), "stage differences do not reconcile with wall")
        summary = dict(
            contrast=b["case"]["mode"] + "-minus-" + c["mode"],
            batch=c["batch"],
            context=c["context"],
            topk=c["topk"],
            hot=c["hot_rows"],
            pattern=c["pattern"],
            seed=c["seed"],
            verify=c["verify_rows"],
            phase=label,
            steps=len(rows),
            misses=sum(x["misses"] for x, _ in rows),
            wall_delta_ns=sum(wall),
            wall_delta_p50_us=median(wall) / 1000,
            wall_delta_p99_us=pct(wall, 99) / 1000,
            **{k + "_delta_ns": v for k, v in stage.items()},
        )
        for k in NESTED:
            field = k + "_ns"
            summary[k + "_nested_delta_ns"] = (
                sum(diff(field)) if any(field in x or field in y for x, y in rows) else None
            )
        summary["drain_delta_ns"] = summary["retire_delta_ns"] = summary["with_drain_delta_ns"] = None
        if label == "all":
            summary["drain_delta_ns"] = b["drain_ns"] - a["drain_ns"]
            summary["retire_delta_ns"] = b["info"].get("retire_ns", 0) - a["info"].get("retire_ns", 0)
            summary["with_drain_delta_ns"] = sum(wall) + summary["drain_delta_ns"]
        yield summary


def analyze(root, groups):
    status = inventory(root, groups)
    require(not status["missing"] and not status["pending"], "missing cases or unrecovered journals")
    frozen = None
    for group, name, grid in groups:
        comparisons = {}
        for case in grid:
            path = root / ("rt-" + name) / (case.key() + ".json")
            doc = json.loads(path.read_text())
            provenance(doc)
            require(doc["group"] == group, "wrong workload group")
            current = signature(doc)
            frozen = frozen or current
            require(current == frozen, "frozen build, budget or settings changed")
            inspect_runtime(doc, score=True)
            require(doc["case"] == asdict(case), "misplaced result")
            if case.mode != "mixed":
                key = replace(case, mode="ref", local_pct=0)
                comparisons.setdefault(key, {})[case.mode] = doc
        for matched in comparisons.values():
            for lhs, rhs in (("pinned", "local"), ("local", "remote")):
                if lhs in matched and rhs in matched:
                    for row in compare(matched[lhs], matched[rhs]):
                        yield dict(group=name, **row)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root", type=Path)
    p.add_argument("--local-mib", type=int, required=True)
    p.add_argument("--export", default="packed")
    a = p.parse_args()
    require(json.loads((a.root / "coverage.json").read_text()).get("verified"), "first run bw22_final.py")
    results = list(analyze(a.root, list(schedule(a.local_mib, a.export))))
    require(results, "no paired workloads")
    with (a.root / "attribution.csv").open("x") as f:
        w = csv.DictWriter(f, fieldnames=list(results[0]))
        w.writeheader()
        w.writerows(results)
    print(len(results), "phase comparisons")


if __name__ == "__main__":
    main()
