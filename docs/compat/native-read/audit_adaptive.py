"""Audit the 512-cycle field delivery in place and emit only the formal time and count columns."""
import argparse
import csv
import json
from itertools import product
from pathlib import Path


def audit(path, stream):
    sections = {}
    current = None
    for line in path.read_text().splitlines():
        if line.startswith("=== ./") and line.endswith(" ==="):
            name = line[6:-4]
            current = sections.setdefault(name, []) if name.endswith(".jsonl") else None
        elif current is not None and line.startswith("{"):
            current.append(json.loads(line))
    formal = sections["adaptive-3a1-formal512.jsonl"]
    shared = sections["shared-session-spec.jsonl"]
    expected = set(product(("formal512-01", "formal512-02"), ("legacy", "grouped", "deep", "auto"),
                           ("1x1", "4x1", "4x8", "4x64", "1x32", "4x16")))
    if (len(formal) != 48 or len(shared) != 30 or len(sections["gc-tail-diagnosis.jsonl"]) != 60
            or len(sections["single-variable-paired.jsonl"]) != 42
            or len(sections["adaptive-3a1-screening.jsonl"]) != 72):
        raise ValueError("Unexpected matrix size")
    for r in formal:
        n, k = map(int, r["shape"].split("x"))
        expected.remove((r["trial"], r["arm"], r["shape"]))
        depth = 1 if k == 1 else 4
        if (r["n"] != 512 or r["bytes"] != n * k * 584 or r["status"] != "pass" or r["credit_stalls"]
                or any(r[f"auto_depth_{d}"] != 512 * (r["arm"] == "auto" and d == depth) for d in range(1, 5))):
            raise ValueError("Invalid formal counters")
    combinations = set(product(("0001", "0002"), ("serial", "locked", "threads", "batch", "sharded"), (1, 16, 64)))
    for r in shared:
        combinations.remove((r["trial"], r["arm"], r["rows"]))
        if (r["requests"] != 4 or r["bytes_per_step"] != 4 * r["rows"] * 584
                or r["rpc_calls"] != (128 if r["arm"] == "batch" else 512) or r["wrs"] != r["completed"]):
            raise ValueError("Invalid shared-session counters")
    writer = csv.writer(stream, lineterminator="\n")
    fields = ("trial", "arm", "shape", "n", "bytes", "cpu_p50_us", "sdk_native_p50_us", "post_p50_us",
              "wait_p50_us", "credit_stalls", "auto_depth_1", "auto_depth_4")
    writer.writerow((*fields, "wall_p50_us", "wall_p95_us", "wall_p99_us", "wall_max_us"))
    for r in formal:
        writer.writerow([*(r[k] for k in fields), *(r["wall_us"][q] for q in ("p50", "p95", "p99")), r["wall_max_us"]])


if __name__ == "__main__":
    import sys
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    audit(parser.parse_args().archive, sys.stdout)
