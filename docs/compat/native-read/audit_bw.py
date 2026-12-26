"""Recompute B089 throughput from the two text tables, without running any bundled code."""

import argparse
from collections import Counter
import hashlib
import json
from math import isclose
from pathlib import Path
import re

ROW = 584
COUNTERS = ("bytes", "wrs", "completed", "posts", "batches", "process_cpu_ns")
SHAPE = ("mode", "transport", "layout", "pattern", "requests", "rows", "submitters",
         "schedule", "burst", "chain", "depth", "events")
TABLES = {"bandwidth-runs": 175, "raw-device": 17}
SOURCE_LF_SHA256 = "5f1e708743d426b2f137c82522aae5807d930b51dd3a0940bc749fbcb34742df"
PAIRS = (
    ("spin1-b1-off", "spin1-b1-on"), ("spin2-b1-off", "spin2-b1-on"),
    ("spin1-b8-off", "spin1-b8-on"), ("spin2-b8-off", "spin2-b8-on"),
    ("spin-p4-off", "spin-p4-on"), ("dir-sp0-d1", "dir-sp1-d1"),
    ("dir-sp0-d4", "dir-sp1-d4"), ("dir-sp0-dp4", "dir-sp1-dp4"),
    ("dir2-sp0-dp4", "dir2-sp1-dp4"), ("dir2-sp0-dp8", "dir2-sp1-dp8"),
    ("cq-off", "on-b1"), ("off-b8", "on-b8"), ("jfs1024-dp8", "jfs8192-dp8"),
    ("dir-sp1-dp4", "rails-dir-dp4"), ("dir2-sp1-dp4", "rails-dir-dp4"),
)


def require(ok, message):
    if not ok:
        raise ValueError(message)


def read_tables(text):
    tables = {}
    name = None
    for number, line in enumerate(text.splitlines(), 1):
        if line.startswith("=== "):
            match = re.fullmatch(r"=== \./(bandwidth-runs|raw-device)\.jsonl ===", line)
            name = match[1] if match else None
            if name:
                require(name not in tables, "duplicate section")
                tables[name] = {}
        elif name and line.strip():
            row = json.loads(line)
            tag = row["tag"]
            require(tag not in tables[name] and re.fullmatch(r"[a-zA-Z0-9.-]{1,48}", tag),
                    f"duplicate or invalid tag at line {number}")
            tables[name][tag] = row
    require({n: len(t) for n, t in tables.items()} == TABLES, "missing or truncated section")
    return tables["bandwidth-runs"], tables["raw-device"]


def validate(rows):
    runs = {k: v for k, v in rows.items() if not re.search(r"\.s\d+$", k)}
    children = set()
    for tag, row in rows.items():
        elapsed = row["elapsed_ns"]
        require(row["status"] == "pass" and elapsed > 0 and row["processes"] in (1, 2, 4, 8), tag)
        require(0 < row["batch_p50_ns"] <= row["batch_p95_ns"] <= row["batch_p99_ns"], tag)
        require(0 < row["posts"] <= row["wrs"] == row["completed"] <= row["posts"] * row["chain"], tag)
        require(row["bytes"] % ROW == 0 and row["batches"] > 0 and row["process_cpu_ns"] > 0, tag)
        require(isclose(row["bytes"] / elapsed, row["GBps"], rel_tol=1e-10), tag)
        require(isclose(row["wrs"] * 1000 / elapsed, row["million_wrs_per_second"], rel_tol=1e-10), tag)
        if row["processes"] == 1:
            continue
        parts = [f"{tag}.s{i}" for i in range(row["processes"])]
        require(not children.intersection(parts) and all(p in rows for p in parts), tag)
        children.update(parts)
        for child in parts:
            require(rows[child]["processes"] == 1 and all(rows[child][k] == row[k] for k in SHAPE), tag)
            require(rows[child]["elapsed_ns"] <= elapsed, tag)
        require(all(sum(rows[p][k] for p in parts) == row[k] for k in COUNTERS), tag)
    require(set(rows) - children == set(runs) and len(runs) == 65, "broken run hierarchy")
    return runs


def perftest(row):
    mib = row["bw_avg_MBps"]
    size = row["bytes"]
    mpps = row["msg_rate_Mpps"]
    require(size > 0 and row["iterations"] > 0 and mib > 0 and mpps > 0, "invalid perftest sample")
    # Mpps has six decimal places and the bandwidth two. Bound the combined rounding error.
    bps = mib * (1 << 20)
    require(abs(bps - mpps * 1e6 * size) <= 0.501 * size + 0.00501 * (1 << 20), row["tag"])
    return {"bytes": size, "GBps": round(bps / 1e9, 6), "Mpps": mpps}


def metrics(row):
    calls = row["batches"]
    return {
        "GBps": round(row["GBps"], 5),
        "p50_us": row["batch_p50_ns"] / 1000,
        "p99_us": row["batch_p99_ns"] / 1000,
        "D_cpu_s_per_elapsed_s": round(row["process_cpu_ns"] / row["elapsed_ns"], 4),
        "D_cpu_us_per_call": round(row["process_cpu_ns"] / calls / 1000, 4),
        "bytes_per_call": round(row["bytes"] / calls, 4),
        "WR_per_call": round(row["wrs"] / calls, 5),
        "posts_per_call": round(row["posts"] / calls, 5),
        "Mwr_s": round(row["million_wrs_per_second"], 4),
    }


def compare(a, b):
    require(all(a[k] == b[k] for k in (*SHAPE, "processes", "bytes", "batches", "wrs")), "shape mismatch")
    return {k: round(100 * (b[k] / a[k] - 1), 3)
            for k in ("GBps", "batch_p50_ns", "batch_p99_ns", "process_cpu_ns")}


def audit(text):
    rows, device = read_tables(text)
    runs = validate(rows)
    summary = {
        "same_source_after_lf_normalization": hashlib.sha256(text.encode()).hexdigest() == SOURCE_LF_SHA256,
        "application_records": len(rows),
        "runs": len(runs),
        "child_records": len(rows) - len(runs),
        "process_count_histogram": dict(Counter(v["processes"] for v in runs.values())),
        "completed_WRs_seen_in_top_level_summaries": sum(v["completed"] for v in runs.values()),
        "devices": {k: perftest(v) for k, v in device.items()},
        "application": {k: metrics(v) for k, v in runs.items()},
        "differences_percent_by_label_only": {f"{a} -> {b}": compare(runs[a], runs[b]) for a, b in PAIRS},
    }
    for name in ("contig-dp1", "contig-dp4", "contig-dp8"):
        row = runs[name]
        batch_bytes = ROW * row["requests"] * row["rows"]
        batches, remainder = divmod(row["bytes"], batch_bytes)
        require(not remainder and batches > 0, name)
        summary["application"][name].update(logical_batches=batches, B_per_batch=batch_bytes,
                                           calls_per_batch=row["batches"] / batches, WR_per_batch=row["wrs"] / batches)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    info = audit(parser.parse_args().bundle.read_text(encoding="utf-8"))
    print(json.dumps(info, ensure_ascii=False, indent=2))
