"""Check paired workload digests and print one JSON line per real B089 trial."""

import argparse
import json
from math import ceil
from pathlib import Path

from probe_pd import PAGE, require


def quantiles(values):
    values = sorted(values)
    return {f"p{q}": values[ceil(len(values) * q / 100) - 1] for q in (50, 95, 99)}


def summarize(record, reference):
    require(record["status"] == "pass", "incomplete run")
    count, steps = record["concurrency"], record["steps"]
    n = record["pages"]
    expected = ceil(n / record["extent_pages"])
    require(count == len(record["publish"]) == len(record["decode"]), "missing request")
    key = (n, steps, count, record["pattern"])
    samples = []
    for rank, (p, d) in enumerate(zip(record["publish"], record["decode"])):
        require(
            d["rank"] == rank
            and p["objects"] == expected
            and len(d["samples"]) == steps,
            "invalid dimensions",
        )
        require(
            d["digest"] == reference.setdefault((key, rank), d["digest"]),
            "paired digest mismatch",
        )
        if record["policy"] == "all":
            require(d["prepared"] == expected, "incomplete prebind")
        for i, row in enumerate(d["samples"], 1):
            rows = 2 + int(record["pattern"] == "mixed") + int(i % 64 == 0)
            require(
                row["step"] == i
                and row["native"]["bytes"] == rows * 584
                and row["native"]["wrs"] == row["native"]["completed"],
                "incorrect byte or completion count",
            )
        samples.extend(d["samples"])
    out = {
        k: record[k]
        for k in (
            "mode",
            "policy",
            "commit_bind",
            "pattern",
            "concurrency",
            "steps",
            "pages",
            "extent_pages",
            "live_bytes",
            "cohort_ns",
        )
    }
    out.update(
        objects_per_request=expected,
        per_request_kv_bytes=n * PAGE,
        samples=len(samples),
    )
    for name in ("lookup_ns", "read_wall_ns", "release_ns", "seal_ns"):
        out[name] = quantiles(
            [s[name] for s in samples if name != "seal_ns" or s[name]]
        )
    out["read_steady_ns"] = quantiles(
        [s["read_wall_ns"] for s in samples if not s["seal_ns"]]
    )
    out["read_seal_ns"] = quantiles(
        [s["read_wall_ns"] for s in samples if s["seal_ns"]]
    )
    for field in (
        "binds",
        "rpc_calls",
        "wrs",
        "completed",
        "bytes",
        "refreshes",
        "rotations",
    ):
        out[field] = sum(s["native"].get(field, 0) for s in samples)
    out["keys"] = sum(s["keys"] for s in samples)
    out["native_read_ns"] = quantiles([s["native"].get("read_ns", 0) for s in samples])
    out["retire_ns"] = quantiles(record["retire_ns"])
    for name in ("write_ns", "publish_ns", "index_bytes"):
        out[name] = quantiles([p[name] for p in record["publish"]])
    for name in (
        "claim_ns",
        "adopt_ns",
        "prepare_ns",
        "reserve_ns",
        "ack_ns",
        "close_ns",
        "rss_peak_kib",
    ):
        out[name] = quantiles([d[name] for d in record["decode"]])
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("runs", nargs="+", type=Path)
    args = ap.parse_args()
    reference = {}
    results = []
    for path in args.runs:
        results.append(
            dict(trial=path.stem, **summarize(json.loads(path.read_text()), reference))
        )
    for item in results:
        print(json.dumps(item))
