"""Validate same-session samples before contrasting per-step wall, CPU and RPC."""

import argparse
import json
from pathlib import Path
from types import SimpleNamespace

from compare_extents import quantiles
from probe_pd import require
from shared_decode import check_step


def compare(records):
    require(set(records) == {"serial", "locked", "threads", "batch", "sharded"}, "missing trial arm")
    reference = records["serial"]
    limit = records["threads"]["limit"]
    require(limit in (2, 4, 8), "expected concurrent session")
    result = {}
    for arm, record in records.items():
        args = SimpleNamespace(**record)
        require(args.status == "pass" and args.steps == len(args.samples) > 0, "incomplete sample set")
        require(all(record[k] == reference[k] for k in
                    ("requests", "rows", "pages", "steps", "warmup", "digest", "mode")), "unpaired trace")
        require(args.limit == (1 if arm in ("serial", "locked") else limit)
                and args.schedule == ("threads" if arm == "locked" else arm)
                and (args.minimum > 0) == (arm == "sharded") and 0 < args.peak <= args.limit,
                "mismatched method or admission limit")
        for item in args.samples:
            check_step(args, item, item["native"])
        summary = {key: quantiles([s[key] for s in args.samples]) for key in ("wall_ns", "cpu_ns", "release_ns", "trace_setup_ns", "sdk_peak")}
        for key in ("queue_waits", "queue_wait_ns", "rpc_calls", "wrs", "posts", "completed",
                    "read_ns", "post_ns", "wait_ns", "completion_groups", "bytes", "hot_batches"):
            summary[key] = sum(s["native"].get(key, 0) for s in args.samples)
        summary.update(peak=args.peak, limit=args.limit, overlap_observed=args.peak > 1,
                       exact_Bps=summary["bytes"] * 1e9 / sum(s["wall_ns"] for s in args.samples))
        result[arm] = summary
    for new, old in (("threads", "locked"), ("batch", "serial"), ("sharded", "batch")):
        result[new]["minus_" + old] = {
            key: {q: result[new][key][q] - result[old][key][q] for q in ("p50", "p95", "p99")}
            for key in ("wall_ns", "cpu_ns")
        }
    return result


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("out", type=Path)
    ap.add_argument("trial")
    args = ap.parse_args()
    data = {k: json.loads((args.out / f"{args.trial}-{k}.json").read_text())
            for k in ("serial", "locked", "threads", "batch", "sharded")}
    print(json.dumps({"trial": args.trial, "results": compare(data)}, separators=(",", ":")))
