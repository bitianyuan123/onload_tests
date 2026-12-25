"""Preserve per-run sample denominators and counter deltas without mixing conditions."""

import argparse
import hashlib
import importlib.util
import json
import re
from math import ceil
from pathlib import Path
from statistics import median

TRANSFER = [
    "read_sparse_plan_ns",
    "read_sparse_fetch_ns",
    "read_sparse_unpack_ns",
    "read_sparse_raw_cold_bytes",
    "read_sparse_planned_bytes",
    "read_sparse_pack_bytes",
    "read_ds_map_register_ns",
    "read_ds_map_prepare_ns",
    "read_ds_map_submit_ns",
    "read_ds_map_wait_ns",
    "read_ds_map_bytes",
    "read_ds_map_registrations",
    "read_ds_map_hits",
    "read_ds_map_evictions",
    "read_sparse_fallback_pages",
    "read_scoped_batches",
]
NATIVE = [
    "batches",
    "compact_plan_batches",
    "compact_plan_ranges",
    "compact_plan_keys",
    "intervals",
    "bytes",
    "binds",
    "hits",
    "rpc_calls",
    "rotations",
    "releases",
    "posts",
    "wrs",
    "completed",
    "completion_groups",
    "dst_sges",
    "bind_ns",
    "read_ns",
    "post_ns",
    "wait_ns",
    "refreshes",
]


def counters(run, group, names):
    a, b = (run[k][group] for k in ("after_warmup", "after"))
    result = {
        name: b.get(name, 0) - a.get(name, 0)
        for name in names
        if name in b or name in a
    }
    if any(v < 0 for v in result.values()):
        raise ValueError("counter reset within measurement")
    return result


def summarize(directory, compare):
    order = json.loads((directory / "order.json").read_text())
    if not order or len(order) != len(set(order)):
        raise ValueError("empty or repeated order")
    signature = None
    for position, name in enumerate(order):
        if not re.fullmatch(r"(client|off|worker)-[1-9][0-9]*\.json", name):
            raise ValueError("unexpected run name")
        raw = (directory / name).read_bytes()
        run = json.loads(raw)
        found = compare.signature(run)
        if signature is None:
            signature = found
        if signature != found or not name.startswith(run["mode"] + "-"):
            raise ValueError("incompatible workload, output or mode")
        rows = [r for r in run["samples"] if not r["warmup"]]
        if not rows or not sum(r["ready_ns"] for r in rows):
            raise ValueError("no timed steps")
        for r in rows:
            if (
                any(r[k] < 0 for k in compare.METRICS)
                or r["gather_ns"] != r["gather_host_ns"] + r["fence_ns"]
                or r["total_ns"] != r["ready_ns"] + r["mirror_ns"]
                or r["ready_ns"]
                != r["plan_export_ns"] + r["gather_host_ns"] + r["fence_ns"]
            ):
                raise ValueError("invalid timing identity")
        stats = {}
        for metric in compare.METRICS:
            values = sorted(r[metric] for r in rows)
            stats[metric] = dict(
                compare.summarize(values),
                p95_ns=values[ceil(0.95 * len(values)) - 1],
                max_ns=values[-1],
            )
        transfer = counters(run, "transfer", TRANSFER)
        native = counters(run, "native", NATIVE)
        if run["mode"] != "off" and (
            "wrs" not in native or native["wrs"] != native.get("completed")
        ):
            raise ValueError("incomplete READ")
        digest = hashlib.sha256(raw).hexdigest()
        yield {
            "group": directory.name,
            "run": name,
            "order": position,
            "source_sha256": digest,
            "conditions": {k: run[k] for k in compare.CONDITIONS},
            "compact_plan": run.get("settings", {}).get("DS_NATIVE_READ_COMPACT_PLAN"),
            "gc_policy": run.get("gc_policy"),
            "gc_summary": run.get("gc_summary"),
            "gc_coincidence": run.get("gc_coincidence"),
            "n": len(rows),
            "prefill_ns": run["prefill_ns"],
            "close_ns": run["close_ns"],
            "latency": stats,
            "gather_share": sum(r["gather_host_ns"] for r in rows)
            / sum(r["ready_ns"] for r in rows),
            "selected_bytes": sum(r["selected_bytes"] for r in rows),
            "median_misses": median(r["misses"] for r in rows),
            "transfer_delta": transfer,
            "native_delta": native,
            "slowest": sorted(rows, key=lambda row: row["total_ns"], reverse=True)[:3],
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lab", type=Path, required=True)
    parser.add_argument("directories", type=Path, nargs="+")
    args = parser.parse_args()
    spec = importlib.util.spec_from_file_location(
        "compare", args.lab / "scripts/native_read_compare.py"
    )
    compare = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(compare)
    for directory in args.directories:
        for record in summarize(directory, compare):
            print(json.dumps(record, separators=(",", ":")))
