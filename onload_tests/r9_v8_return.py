"""Recompute R9-v8 run-level comparisons without executing or exporting field patches."""

import argparse
import json
from math import isfinite
from pathlib import Path
import re
from statistics import fmean


def section(text, name):
    parts = text.split(f"=== ./tables/{name} ===\n")
    if len(parts) != 2:
        raise ValueError("missing or duplicate table")
    return parts[1].split("\n=== ./", 1)[0].splitlines()


def metrics(lines):
    fields = ("tok/s", "steady", "p50", "p95", "sel", "sealed", "prep", "trans", "wr/post", "sge/wr")
    rows = {}
    for line in lines:
        if not line.startswith("read-"):
            continue
        run, arm, values = line.split(maxsplit=2)
        key = run[5:], arm
        cells = re.findall(r"([a-z0-9/]+)=\s*([^\s]+)", values)
        if key in rows or tuple(k for k, _ in cells) != fields:
            raise ValueError("duplicate run or incomplete metrics")
        row = {k: float(v.removesuffix("s")) for k, v in cells if v != "None"}
        if (any(not isfinite(v) or v < 0 for v in row.values()) or row["sealed"] > row["sel"]
                or row["p95"] < row["p50"] or min(row[k] for k in fields[:5]) <= 0):
            raise ValueError("invalid run measurements")
        rows[key] = row
    return rows


def compare(base, candidate):
    if base["sel"] != candidate["sel"]:
        raise ValueError("selected byte mismatch")
    result = {k + "_ratio": round(candidate[k] / base[k], 5) for k in ("tok/s", "steady", "p50", "p95")}
    result["sealed_bytes_delta"] = int(candidate["sealed"] - base["sealed"])
    return result


def audit(text):
    rows = metrics(section(text, "09-run-metrics-full.txt"))
    gpu = rows["full", "pull-gpu"]
    pairs = {arm: compare(rows["full", arm], gpu) for arm in ("staged", "required", "pull-host")}
    joined = compare(rows["single", "pull-gpu"], rows["joined", "pull-gpu"])
    means = {}
    for prefix, count in (("aa", 4), ("pc16-", 3)):
        runs = [rows[f"{prefix}{i}", "pull-gpu"] for i in range(1, count + 1)]
        for run in runs:
            compare(gpu, run)
        means[prefix.strip("-")] = {k: round(fmean(r[k] for r in runs), 6)
                                      for k in ("steady", "p95", "wr/post", "sge/wr", "prep", "trans")}
    table = {}
    for line in section(text, "02-full-eight-arms.tsv"):
        if not line.strip() or line.startswith("arm "):
            continue
        name, tok, steady, p50, p95, selected, *_ = line.split()
        if name in table:
            raise ValueError("duplicate full summary")
        table[name] = float(steady)
        if ("full", name) in rows:
            r = rows["full", name]
            pairs_to_check = [(r["tok/s"], tok, 0.051), (r["p50"], p50, 0.0051),
                              (r["p95"], p95, 0.0051), (r["sel"], selected, 0)]
            if any(abs(v - float(cell)) > eps for v, cell, eps in pairs_to_check):
                raise ValueError("inconsistent full summary")
    if set(table) != {"hbm", "pinned", "ds-local", "staged", "packed", "required", "pull-host", "pull-gpu"}:
        raise ValueError("missing full arm")
    return dict(run_rows=len(rows), table09_full_gpu=gpu, table02_steady=table,
                table09_gpu_over_other=pairs, table09_joined_over_single=joined,
                table09_means=means, pc16_steady_pct=round((means["pc16"]["steady"] / means["aa"]["steady"] - 1) * 100, 3))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    try:
        print(json.dumps(audit(parser.parse_args().log.read_text(encoding="utf-8")), indent=2, allow_nan=False))
    except (KeyError, ValueError, OSError, ZeroDivisionError):
        parser.error("invalid R9-v8 field transcript")
