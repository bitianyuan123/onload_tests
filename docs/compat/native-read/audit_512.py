"""Re-extract timing groups without running code from the field delivery."""
import argparse
import csv
import json
from pathlib import Path
import re
import sys


def sections(path):
    expected = {"rows-pairs": 528, "indexed-trials": 84, "function-groups": 17,
                "adaptive-deep-short": 6, "index-pairs": 32, "a-worker-observation": 9}
    groups = {k: [] for k in expected}
    key = None
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("=== "):
            name = re.fullmatch(r"=== ./([a-z-]+)\.jsonl ===", line)
            key = name[1] if name else None
        elif key in groups and line.strip():
            groups[key].append(json.loads(line))
    for name, size in expected.items():
        if len(groups[name]) != size:
            raise ValueError(f"incomplete {name}")
    return groups


def extract(data):
    flags = {(r["group"], r["order"], r["arm"]): r["compact_plan"]
             for r in data["rows-pairs"] if r["shape"] == "_run"}
    for record in data["rows-pairs"]:
        match = re.fullmatch(r"rows-(index|local)-(timing|profile)-(worker|client)", record["group"])
        if not match or "arm" in record:
            continue
        axis, phase, route = match.groups()
        n = 512 if phase == "timing" and axis == "index" else 128
        for arm in (record["baseline"], record["candidate"]):
            metrics = record[arm]
            # Field aggregate.py looked under sdk.total for two native.total counters.
            counts = {k: v for k, v in metrics["counts"].items() if not k.startswith("compact_plan_")}
            wall = metrics["wall_ns"]
            if metrics["n"] != n or counts["read_index_batches"] != (n if arm == "indexed" else 0):
                raise ValueError("mismatched sample or index count")
            if arm == "indexed" and counts["read_native_worker_calls"] != (n if route == "worker" else 0):
                raise ValueError("unexpected issuer")
            yield dict(group=record["group"], order=record["order"], shape=record["shape"],
                       arm=arm, n=n, p50_ns=wall["p50"], p95_ns=wall["p95"], p99_ns=wall["p99"],
                       cpu_p50_ns=metrics["cpu_ns"]["p50"],
                       requested_compact=flags[(record["group"], record["order"], arm)], **counts)


def validate(data):
    cold = [r for r in data["function-groups"] if r["group"].startswith("cold-")]
    if len(cold) != 9 or any((r["bytes"], r["wrs"], r["completed"]) != (150672, 516, 516) for r in cold):
        raise ValueError("cold replay mismatch")
    seal = next(r for r in cold if r["variant"] == "client-all-bind-compact")
    if (seal["rpc_calls"], seal["binds"], seal["seal_commit_bind_installed"]) != (0, 0, 2):
        raise ValueError("seal grant mismatch")
    for r in data["index-pairs"]:
        if r["metric"] == "gather_host_ns":
            print(r["group"], r["baseline_p50_ns"], r["candidate_p50_ns"], file=sys.stderr)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    data = sections(parser.parse_args().archive)
    validate(data)
    results = list(extract(data))
    ids = {(r["group"], r["order"], r["arm"], r["shape"]) for r in results}
    if len(ids) != 192 or len(results) != len(ids):
        raise ValueError("unpaired rows")
    out = csv.DictWriter(sys.stdout, fieldnames=list(results[0]), lineterminator="\n")
    out.writeheader()
    out.writerows(results)
