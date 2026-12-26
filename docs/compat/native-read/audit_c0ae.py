"""Check the returned B089 text bundle without executing its embedded programs."""
import argparse
import csv
import json
from pathlib import Path
import re
import sys

SHAPES = {"1x1", "4x1", "4x8", "4x64", "1x32", "4x16"}
FORMAL = {f"{x}-{m}" for x in ("index", "layout", "planes") for m in ("worker", "client")}
GROUPS = {**dict.fromkeys(FORMAL | {"grouped-native-rows"}, 12), "combo-worker": 2, "index-pairs": 32,
          "single-variable-trials": 132, "traced-phases": 18, "shared-session": 40, "function-groups": 34}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def sections(path):
    groups = {}
    key = None
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("=== "):
            head = re.fullmatch(r"=== \./([a-z-]+)\.jsonl ===", line)
            key = head[1] if head else None
            if key:
                require(key in GROUPS and key not in groups, f"duplicate or unknown section {key}")
                groups[key] = []
        elif key and line.strip() and not line.rstrip().endswith("]#"):
            groups[key].append(json.loads(line))
    require({k: len(v) for k, v in groups.items()} == GROUPS, "missing or truncated section")
    return groups


def table(groups):
    result = {}

    def add(group, order, shape, arm, n, wall, counts, policy, cpu=None):
        require(shape in SHAPES and order in ("ab", "ba") and arm in ("a", "b"), "pair id")
        key = group, order, shape, arm
        require(key not in result, f"duplicate {key}")
        batch, miss = map(int, shape.split("x"))
        logical = batch * miss
        layout = policy["layout"]
        packed = layout == "interleaved"
        wr = logical * (1 if packed else 2)
        require(n in (128, 512) and counts["wrs"] == counts["completed"] == n * wr, f"completions {key}")
        require(0 < wall["p50"] <= wall["p99"], f"latency {key}")
        if group != "combo-worker":
            require(counts["bytes"] == logical * 584 * n, f"payload {key}")
            chain = policy["chain"]
            require(counts["posts"] * chain >= n * wr and counts["posts"] <= n * wr, f"chain {key}")
            require(counts["dst_sges"] == n * wr * (2 if policy.get("planes") else 1), f"SGE {key}")
        if "worker" in group:
            require(counts["rpc_calls"] == n, f"worker RPC {key}")
        result[key] = dict(group=group, order=order, shape=shape, arm=arm, steps=n, layout=layout,
                           events=policy["events"], p50_ns=wall["p50"], p99_ns=wall["p99"], cpu_p50_ns=cpu,
                           wrs=counts["wrs"], completed=counts["completed"], posts=counts.get("posts"),
                           dst_sges=counts.get("dst_sges"), payload_bytes=counts.get("bytes"),
                           rpc_calls=counts.get("rpc_calls"))

    for name in sorted(FORMAL | {"grouped-native-rows"}):
        for row in groups[name]:
            arms = (("native_rows", "indexed") if name.startswith("index") else
                    ("grouped", "native_rows") if name.startswith("grouped") else ("a", "b"))
            for ab, label in zip("ab", arms):
                v = row["arms"][label]
                require(v["n"] == (128 if name.startswith("grouped") else 512), "timing length")
                require(not v["policy"]["profile"] and not v["policy"]["issuer_trace"], "traced timing")
                add(name, row["order"], row["shape"], ab, v["n"], v["wall_ns"],
                    v["native"]["total"], v["policy"], v["cpu_ns"]["p50"])
    for row in groups["single-variable-trials"]:
        for ab in "ab":
            v = row[ab]
            add(row["group"], row["order"], row["shape"], ab, v["n"], v["wall_ns"], v["counts"],
                v["config"], v["cpu_ns_p50"])
    for row in groups["combo-worker"]:
        for ab in "ab":
            require(row[ab]["status"] == "pass" and set(row[ab]["by_shape"]) == SHAPES, "combo status")
            for shape, v in row[ab]["by_shape"].items():
                require(v["n"] == 512, "combo length")
                add("combo-worker", row["order"], shape, ab, v["n"],
                    {"p50": v["wall_p50_ns"], "p99": v["wall_p99_ns"]}, v,
                    dict(layout="c4" if ab == "a" else "interleaved", events=0 if ab == "a" else 2))
    require(len(result) == 456 and len({k[0] for k in result}) == 19, "missing AB/BA arm")
    for r in groups["traced-phases"]:
        c = r["counts"]
        require(r["n"] == 512 and c["batches"] == (1 if r["issuer"] == "A" else 512), "trace unit")
        require(c["wrs"] == c["completed"] and c["posts"] == c["trace_chains"], "trace counts")
    for r in groups["function-groups"]:
        if r["group"] == "cold-client" and r["variant"] == "client-all-bind-compact":
            require(r["binds"] == r["rpc_calls"] == 0 and r["seal_commit_bind_installed"] == 2, "cold read")
        if r["group"].startswith("p-pd"):
            require(r["status"] == "pass" and r["hot"]["binds"] == 0, "P/D probe")
    return [result[k] for k in sorted(result)]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    rows = table(sections(parser.parse_args().log))
    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
