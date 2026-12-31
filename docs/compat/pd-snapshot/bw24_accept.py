"""Re-audit the raw B089 probe and independent SDK training/holdout legs before promotion."""
import argparse
import hashlib
import json
import math
import re
from pathlib import Path
from statistics import median

import bw20_sdk
from bw20_linear import BATCHES, Shape, window_signatures
from bw23_review import collect
from probe_pd import require


LIMITS = {"read_release_us": .95, "read_release_p99_us": 1.05, "cpu_ns_per_row": 1.10}
ERRORS = (KeyError, TypeError, IndexError, AttributeError, ArithmeticError, ValueError, RuntimeError, OSError)


def probe_group(root, group, arm, windows):
    expected = bw20_sdk.expected_paths(root, group, arm, windows)
    rows, gaps, hashes = [], [], {}
    extra = set(root.glob("*.json")) - {p for _, p in expected}
    if extra or list(root.glob("*.private")) or list(root.glob("*.unchecked")):
        gaps.append({"error": "unexpected ledger or unresolved journal"})
    for test, path in expected:
        if not path.is_file() or path.with_suffix(".private").exists():
            gaps.append({"case": path.name, "error": "missing or pending"})
            continue
        try:
            raw = path.read_bytes()
            rows.append(bw20_sdk.score(test, json.loads(raw)))
            hashes[path.name] = hashlib.sha256(raw).hexdigest()
        except ERRORS as e:
            gaps.append({"case": path.name, "error": type(e).__name__})
    if not gaps:
        try:
            bw20_sdk.compare(rows, group)
        except ERRORS as e:
            gaps.append({"error": "unmatched probe sequence", "cause": type(e).__name__})
    return dict(group=group, expected=len(expected), validated=len(rows), gaps=gaps, sha256=hashes)


def probe(a):
    require(128 <= a.windows <= 1024 and a.check.resolve() != a.scan.resolve(), "invalid probe inputs")
    groups = [probe_group(getattr(a, g), g, a.arm, a.windows) for g in ("check", "scan")]
    return dict(status="gap" if any(g["gaps"] for g in groups) else "pass", groups=groups,
                expected=sum(g["expected"] for g in groups), validated=sum(g["validated"] for g in groups))


def check_profile(detail, expected):
    require(detail["profile_label"] == expected, "unexpected profile label")
    tokens = expected.split("+")
    cfg = detail["settings"]
    switches = dict(compact="COMPACT_CHUNKS", wide="WIDE_DIRECTORY", scope="BATCH_SCOPE",
                    shared="SHARED_SNAPSHOT", ring="SQ_RING", credits="CREDIT_SHARDS")
    optional = dict(ordinal="WIDE_ORDINALS", overflow="BIND_OVERFLOW", slices="INSTALL_SLICES")
    widths = [i for i in (1, 2, 4) if f"inline{i}" in tokens]
    require(len(widths) <= 1 and cfg.get("CALLER_SQS", 0) == (widths[0] if widths else 0)
            and (not widths or not {"ring", "pull"}.intersection(tokens)), "invalid caller SQ profile")
    require(set(tokens) <= {"inline1", "inline2", "inline4"} | set(switches) | set(optional) | {"scratch"} | {"base", "legacy", "caller", "parallel", "native", "fused", "refill", "balance", "defer", "pull", "tail", "spin", "handshake", "join", "idle", "notify", "ticket", "mask", "stats"}
            and len(set(tokens)) == len(tokens), "unknown or duplicated feature")
    fused = int(bool(set(tokens) & {"fused", "parallel", "native"}))
    require(all(cfg[key] == fused for key in ("FUSED_ACQUIRE", "PAIR_SNAPSHOT", "PARENT_SLOTS"))
            and all(cfg[variable] == int(name in tokens) for name, variable in switches.items())
            and all(cfg.get(k, 0) == int(t in tokens) for t, k in optional.items())
            and cfg.get("SCRATCH_KIB", 0) == (512 if "scratch" in tokens else 0)
            and cfg["SINGLE_DIRECT"] == int("legacy" not in tokens)
            and (cfg.get("RING_PULL", 0) > 0) == ("pull" in tokens)
            and ("pull" not in tokens or "ring" in tokens)
            and cfg.get("SPARSE_TAIL", 0) == int("tail" in tokens)
            and ("tail" not in tokens or "compact" in tokens)
            and cfg.get("TEAM_JOIN", 0) == int("join" in tokens)
            and 0 <= cfg.get("POLL_IDLE_US", 0) <= 1000
            and (cfg.get("POLL_IDLE_US", 0) > 0) == ("idle" in tokens)
            and ("idle" not in tokens or cfg.get("POLL_SPIN") == 2)
            and cfg.get("SPARSE_MASK", 0) == int("mask" in tokens)
            and cfg.get("DIRECT_STATS", 0) == int("stats" in tokens)
            and cfg.get("LANE_TICKET", 0) == int("ticket" in tokens)
            and cfg.get("LANE_NOTIFY", 0) == int("notify" in tokens)
            and (not {"ticket", "notify"}.intersection(tokens) or "native" in tokens)
            and cfg.get("TEAM_HANDSHAKE", 0) == int("handshake" in tokens)
            and 0 <= cfg.get("LANE_SPIN_US", 0) <= 100
            and (cfg.get("LANE_SPIN_US", 0) > 0) == ("spin" in tokens)
            and ("spin" not in tokens or "native" in tokens)
            and cfg.get("REFILL", 0) == int("refill" in tokens)
            and cfg.get("LANE_BALANCE", 0) == int("balance" in tokens)
            and (cfg.get("RETIRE_DEPTH", 0) > 0) == ("defer" in tokens)
            and (not set(tokens) & {"balance", "defer", "refill"} or "native" in tokens)
            and cfg["OWNER_RETIRE"] == int("caller" not in tokens)
            and cfg["ASYNC_THREADS"] == (cfg["WAVE"] if "native" in tokens else 0)
            and (cfg["WAVE"] > 1) == bool(set(tokens) & {"native", "parallel"}),
            "profile label and effective configuration disagree")
    require(all(re.fullmatch(r"[0-9a-f]{64}", detail["builds"].get(key, ""))
                for key in ("pybind_sha256", "python_sdk_sha256")), "missing loaded SDK identity")


def proof(row, detail):
    cfg = detail["settings"]
    idx = detail["index_before"]
    require(row["executor"] == detail["executor"] and cfg["SINGLE_DIRECT"] in (0, 1)
            and cfg["OWNER_RETIRE"] in (0, 1) and 0 <= cfg["ASYNC_THREADS"] <= 8
            and cfg["SQ_RING"] in (0, 1), "missing SDK executor evidence")
    require(row["peak_inflight"] is not None and row["peak_inflight"] >= 1
            and row["release_cpu_us"] and row["release_cpu_us"] > 0
            and all(math.isfinite(row[k]) and row[k] > 0 for k in LIMITS), "no CPU or session evidence")
    require(idx and idx == detail["index_after"] and 0 < idx["storage_bytes"] == row["index_bytes"]
            and 0 < idx["chunks"] and 0 <= idx["dense_chunks"] + idx["two_run_chunks"] <= idx["chunks"]
            and all(idx[k] == cfg[k.upper()] for k in ("compact_chunks", "batch_scope", "shared_snapshot", "wide_directory")),
            "missing or unstable index accounting")
    if "CLIENT_RANGES" in cfg:
        require(idx.get("client_ranges") == cfg["CLIENT_RANGES"] * cfg["PHYSICAL_INDEX"],
                "wrong client interval policy")
    if cfg.get("SPARSE_TAIL"):
        require(idx.get("sparse_tail") == 1, "SDK did not enable sparse tail")
    if cfg["COMPACT_CHUNKS"]:
        require(idx["two_run_chunks"] > 0, "no split extent compressed")
    calls = row["calls_per_batch"] * row["windows"]
    require(row["async_retired"] == row["async_calls"] ==
            (calls if row["executor"] == "native" else 0), "missing or unfinished native jobs")
    require(0 <= row["sq_ring_batches"] <= calls and
            0 <= row["sq_ring_refills"] <= row["sq_ring_posts"] <= row["posts"] and
            bool(row["sq_ring_batches"]) == bool(row["sq_ring_posts"]) and
            (cfg["SQ_RING"] or not row["sq_ring_batches"]), "unexpected ring counter")
    inactive = []
    if cfg["COMPACT_CHUNKS"] and idx["dense_chunks"]:
        inactive.append("unexpected dense chunks in linear history")
    if cfg.get("REFILL") and (row["calls_per_batch"] <= cfg["WAVE"] or row["executor"] != "native"):
        inactive.append("no pending job beyond first wave")
    if cfg.get("RETIRE_DEPTH") and row["calls_per_batch"] < cfg["RETIRE_DEPTH"]:
        inactive.append("retirement depth never reached")
    if cfg.get("RING_PULL") and not row.get("pulls"):
        inactive.append("no dynamic SQ work claimed")
    if row["overlap_unproven"]:
        inactive.append("unproven session overlap")
    if cfg["SQ_RING"]:
        if row["sq_ring_batches"] != calls or row["sq_ring_posts"] != row["posts"]:
            inactive.append("SQ ring not exercised for every post")
        if row["wr"] > calls * cfg["WR_BUDGET"] and not row["sq_ring_refills"]:
            inactive.append("no SQ refill beyond initial credit budget")
    return inactive


def paired(rows, reverse):
    # Both legs of each adjacent pair have opposite order. Always report candidate / reference.
    a, b, c, d = rows
    if reverse:
        a, b, c, d = b, a, d, c
    return {k: [b[k] / a[k], c[k] / d[k]] for k in LIMITS}


def summary(trials):
    medians = {k: [median(group["pairs"][k]) for group in trials] for k in LIMITS}
    summary = {k: dict(low=min(values), median=median(values), high=max(values))
               for k, values in medians.items()}
    return dict(ratios=summary, within_limits=all(summary[k]["median"] <= v for k, v in LIMITS.items()))


def sdk(a):
    require(len(a.round) >= 3 and len(set(a.batch)) == len(a.batch) > 0, "need three or more complete rounds")
    profiles = getattr(a, "profiles", None)
    if profiles:
        require(len(set(profiles)) == 2, "two distinct profiles required")
    groups = [*a.round, a.holdout]
    require(len({p.resolve() for paths in groups for p in paths}) == 4 * len(groups), "reused leg")
    identities, seen_pids = {}, set()
    trials = {b: [] for b in a.batch}
    seen = {b: set() for b in a.batch}
    finish = 0
    for i, paths in enumerate(groups):
        holdout = i == len(a.round)
        reverse = not holdout and i % 2 == 1
        order = "BAAB" if reverse else "ABBA"
        legs = collect(paths, True)
        require(len(legs[0]) == len(a.batch) and {r["batch"] for r, _ in legs[0].values()} == set(a.batch),
                "missing or extra batch")
        for leg in legs:
            pids = {d["pid"] for _, d in leg.values()}
            starts = [r["started_ns"] for r, _ in leg.values()]
            stops = [r["stopped_ns"] for r, _ in leg.values()]
            require(len(pids) == 1 and not pids & seen_pids and min(starts) > finish,
                    "reused PID, simultaneous or unordered legs")
            seen_pids.update(pids)
            finish = max(stops)
        for key in legs[0]:
            rows, details = zip(*(leg[key] for leg in legs))
            controls = ("route_sha256", "rails", "JFC_SHARDS", "PIPELINE_CPUS", "POLL_CPUS", "affinity",
                        "window_bytes", "JETTIES", "CHAIN", "PIPELINE", "WR_BUDGET", "JFS_DEPTH", "SUBMITTERS",
                        "SQ_PIPELINE", "EVENTS", "PLAN_THREADS", "PHYSICAL_INDEX", "LINEAR_PLAN")
            require(len({tuple(sorted((k, v) for k, v in d["settings"].items() if k.startswith("PD_")))
                         for d in details}) == 1, "different producer setup")
            require(len({(d["settings"].get("CLIENT_RANGES"), d["settings"].get("PIPELINE_TEAMS"))
                         for d in details}) == 1, "client range or team budget mismatch")
            require(len({d["settings"].get("CALLER_CPU", -1) for d in details}) == 1,
                    "unmatched submitting CPU")
            require(all(d["settings"][k] == details[0]["settings"][k] for d in details for k in controls),
                    "unmatched transport, CPU placement or index policy")
            first = rows[0]
            b = first["batch"]
            shape = Shape(b, first["context"], first["seed"], first["windows"], first["chunk"])
            require(shape.context == a.context and shape.windows == a.windows, "wrong workload")
            signatures = window_signatures(shape)[1]
            if holdout:
                require(signatures.isdisjoint(seen[b]), "holdout overlaps training")
            else:
                seen[b].update(signatures)
            evidence, issues = [], []
            for arm, row, detail in zip(order, rows, details):
                if profiles:
                    check_profile(detail, profiles["AB".index(arm)])
                policy = row["policy_sha256"]
                require(identities.setdefault((b, arm), policy) == policy, "arm drift or wrong ABBA / BAAB order")
                issues.extend(f"{arm}: {reason}" for reason in proof(row, detail))
                evidence.append(dict(arm=arm, index=detail["index_before"],
                                     **{k: row[k] for k in row if k.startswith("caller_sq_")}, **{k: row[k] for k in (
                    "evidence_sha256", "policy_sha256", "executor", "async_calls", "async_retired",
                    "max_overlap", "peak_inflight", "pulls", "pull_pieces", "team_busy", "team_dedicated",
                    "sq_ring_batches", "sq_ring_posts", "sq_ring_refills",
                    "call_GBps", "read_release_GBps", "series_GBps", "series_cpu_us", "outside_read_cpu_us",
                    "admit_ns", "build_ns", "retire_ns", "admit_cpu_ns", "build_cpu_ns", "retire_cpu_ns",
                    "release_us", "release_cpu_us",
                    "read_release_cpu_us", *LIMITS)}))
            trials[b].append(dict(order=order, seed=shape.seed, trace=first["trace"], holdout=holdout,
                                  pairs=paired(rows, reverse), evidence=evidence, inactive=sorted(set(issues))))
    cases = {}
    for b, runs in trials.items():
        require(identities[b, "A"] != identities[b, "B"], "identical reference and candidate")
        training = summary(runs[:-1])
        final = summary(runs[-1:])
        keep = (training["within_limits"] and final["within_limits"] and not any(g["inactive"] for g in runs))
        cases[b] = dict(training=training, holdout=final, retain=keep, runs=runs)
    return dict(status="pass", profiles=profiles, context=a.context, windows=a.windows, limits=LIMITS,
                retain_all=all(c["retain"] for c in cases.values()), batches=cases)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser("probe")
    p.add_argument("--check", type=Path, required=True)
    p.add_argument("--scan", type=Path, required=True)
    p.add_argument("--arm", choices=sorted(set(bw20_sdk.ARMS) - {"base"}), required=True)
    s = commands.add_parser("sdk")
    s.add_argument("--profiles", nargs=2, metavar=("REFERENCE", "CANDIDATE"))
    s.add_argument("--round", action="append", nargs=4, type=Path, required=True)
    s.add_argument("--holdout", nargs=4, type=Path, required=True)
    s.add_argument("--context", type=int, choices=(16384, 131072), required=True)
    s.add_argument("--batch", type=int, nargs="+", choices=BATCHES, required=True)
    for sub in (p, s):
        sub.add_argument("--windows", type=int, default=128)
        sub.add_argument("--out", type=Path, required=True)
    a = parser.parse_args()
    try:
        result = (probe if a.command == "probe" else sdk)(a)
    except ERRORS as e:
        result = dict(status="gap", error=type(e).__name__)
        if isinstance(e, RuntimeError):
            result["detail"] = str(e)
    with a.out.open("x") as out:
        print(json.dumps(result, allow_nan=False, separators=(",", ":")), file=out)
    print(json.dumps({k: v for k, v in result.items() if k not in ("batches", "groups")}))
    return int(result["status"] != "pass")


if __name__ == "__main__":
    raise SystemExit(main())
