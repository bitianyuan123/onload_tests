"""Validate one frozen set of Runtime measurements. Never combine tuning runs into the final curves."""

import argparse
import csv
import itertools
import json
from collections import defaultdict
from dataclasses import replace
from pathlib import Path
from statistics import median

from bw5_native import check
from bw20_report import metrics, pct
from bw20_runtime import cases

GROUPS = (
    "smoke",
    "batch",
    "long",
    "fixedhot",
    "working",
    "context",
    "locality",
    "cache",
    "mixed",
    "mixed128",
    "observer",
    "holdout",
)
REVERSE = ("batch", "long", "mixed", "mixed128")


def schedule(local_mib, export):
    for group in GROUPS:
        grid = cases(group, seed=3037 if group == "holdout" else 2027, local_mib=local_mib, export=export)
        yield group, group, grid[::-1] if group == "holdout" else grid
        if group in REVERSE:
            yield group, group + "-reverse", grid[::-1]


def inventory(root, groups):
    missing, marked = [], []
    for _, name, grid in groups:
        folder = root / ("rt-" + name)
        for case in grid:
            if not (folder / (case.key() + ".json")).is_file():
                missing.append(f"{name}/{case.key()}")
        for suffix in ("*.private", "*.unchecked"):
            marked.extend(str(path.relative_to(root)) for path in folder.glob(suffix))
    return {"planned": sum(len(g) for _, _, g in groups), "missing": missing, "pending": marked}


def signature(doc):
    settings = doc["settings"]
    check(settings.get("HISPARSE_VERIFY_MAPPED") == "1", "missing mapping gate")
    check(
        all(
            key in settings
            for key in ("HISPARSE_CPU_PLANS", "HISPARSE_PACK_SLOTS", "HISPARSE_DS_MAP_STRIDE_BYTES")
        ),
        "missing explicit runtime configuration",
    )
    check(len(doc["builds"].get("onload_ops_sha256", "")) == 64, "missing loaded operator digest")
    return tuple(doc[k] for k in ("device", "torch", "runtime_sha", "settings", "builds", "budget"))


def pair(label, lhs, rhs):
    a, b = lhs["samples"], rhs["samples"]
    check(lhs["trace"] == rhs["trace"] and len(a) == len(b) == 128, "unmatched steps")
    check(
        all(x["misses_by_request"] == y["misses_by_request"] for x, y in zip(a, b)),
        "compared paths have different misses",
    )
    row = {
        "contrast": label,
        "batch": lhs["case"]["batch"],
        "context": lhs["case"]["context"],
        "topk": lhs["case"]["topk"],
        "hot_rows": lhs["case"]["hot_rows"],
        "pattern": lhs["case"]["pattern"],
        "trace": lhs["trace"],
        "seed": lhs["case"]["seed"],
    }
    for phase in ("wall", "process_cpu", "gpu_onload", "onload", "finish", "write"):
        key = phase + "_ns"
        delta = [(r[key] - l[key]) / 1000 for l, r in zip(a, b)]
        row[phase + "_paired_p50_us"] = median(delta)
        row[phase + "_paired_p99_us"] = pct(delta, 99)

    def duration(doc):
        return doc["drain_ns"] + sum(s["wall_ns"] for s in doc["samples"])

    row["duration_ratio"] = duration(rhs) / duration(lhs)
    row["throughput_ratio"] = duration(lhs) / duration(rhs)
    return row


def contrasts(group, docs):
    pairs = defaultdict(dict)
    for case, doc in docs:
        key = replace(case, mode="reference", local_pct=0, verify_rows=0)
        if group == "observer":
            pairs[(key, case.mode)][case.verify_rows] = doc
        elif case.mode != "mixed":
            pairs[key][case.mode] = doc
    for key, row in pairs.items():
        if group == "observer":
            yield pair(key[1] + "_sample32_over_full", row[0], row[32])
        else:
            if "pinned" in row and "local" in row:
                yield pair("local_over_pinned", row["pinned"], row["local"])
            if "local" in row and "remote" in row:
                yield pair("remote_over_local", row["local"], row["remote"])


def write_csv(path, rows):
    with path.open("w") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def audit(root, local_mib, export):
    groups = list(schedule(local_mib, export))
    status = inventory(root, groups)
    status["verified"] = False
    index = root / "coverage.json"
    index.write_text(json.dumps(status, indent=2) + "\n")
    check(not status["missing"] and not status["pending"], "incomplete final set, see coverage.json")
    summary, comparisons, intervals = [], [], []
    fixed = None
    forward = {}
    for group, name, grid in groups:
        folder = root / ("rt-" + name)
        end = 0
        docs = []
        matched = {}
        for case in grid:
            doc = json.loads((folder / (case.key() + ".json")).read_text())
            check(doc["group"] == group and doc["start"] >= end, "wrong group or order")
            end = doc["stop"]
            intervals.append((doc["start"], end))
            current = signature(doc)
            if fixed is None:
                fixed = current
            check(current == fixed, "changed code, binary, device, environment or budget after freeze")
            row = metrics(doc, case)
            if case.mode != "hbm":
                misses = [s["misses_by_request"] for s in doc["samples"]]
                key = (doc["trace"], case.hot_rows)
                check(matched.setdefault(key, misses) == misses, "misses differ by placement")
            if group in REVERSE:
                identity = (group, case.key())
                if group == name:
                    forward[identity] = (end, doc["trace"])
                else:
                    stop, trace = forward[identity]
                    check(stop <= doc["start"] and trace == doc["trace"], "missing independent reverse run")
            summary.append({"group": name, "trace": doc["trace"], "case": case.key(), **row})
            docs.append((case, doc))
        comparisons.extend({"group": name, **r} for r in contrasts(group, docs))
    check(all(a[1] <= b[0] for a, b in itertools.pairwise(sorted(intervals))), "overlapping GPU runs")
    write_csv(root / "final.csv", summary)
    write_csv(root / "paired.csv", comparisons)
    status.update(
        verified=True,
        runs=len(summary),
        contrasts=len(comparisons),
        shape_counts={name: len(grid) for _, name, grid in groups},
    )
    index.write_text(json.dumps(status, indent=2) + "\n")
    print(json.dumps(status))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root", type=Path)
    p.add_argument("--local-mib", required=True, type=int)
    p.add_argument("--export", default="packed")
    p.add_argument("--inventory", action="store_true")
    args = p.parse_args()
    if args.inventory:
        print(json.dumps(inventory(args.root, list(schedule(args.local_mib, args.export))), indent=2))
    else:
        audit(args.root, args.local_mib, args.export)
