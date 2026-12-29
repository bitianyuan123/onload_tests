"""Recompute a BW6 pair on site. Emit one JSON line per trial, preserving both endpoints."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
from types import SimpleNamespace

from bw5_ladder import load_pair
from bw5_native import check


def selected(windows):
    slowest = max(range(len(windows)), key=lambda i: windows[i]["elapsed_ns"])
    picks = {0, len(windows)//2, len(windows)-1, slowest-1, slowest, slowest+1}
    return [windows[i] for i in sorted(picks) if 0 <= i < len(windows)]


def endpoint(path):
    original = (path/"summary.json").read_bytes()
    report = json.loads(original)
    evidence = dict(summary_sha256=sha256(original).hexdigest(), binary_sha256=report["binary_sha256"],
                    results=report["results"], issuer=report["issuer"], streams=[])
    if "process_model" in report:
        from bw14_multi import confirm
        evidence["execution"] = confirm(path,report)
    if "private_build" in report:
        evidence["private_build"] = report["private_build"]
    for i in range(report["flows"]):
        raw = (path/f"local-{i}.log").read_bytes()
        stream = dict(log_sha256=sha256(raw).hexdigest())
        if report["config"]["tool"] == "sparse" and report["issuer"]:
            windows = [json.loads(line.split(b" ",1)[1]) for line in raw.splitlines()
                       if line.startswith((b"SPARSE_WINDOW ", b"SPARSE_STREAM "))]
            stream["sample"] = selected(windows)
            stream["elapsed_ns"] = [w["elapsed_ns"] for w in windows]
        evidence["streams"].append(stream)
    return evidence


def coverage(raw, min_time, min_share):
    cfg = SimpleNamespace(**raw["config"])
    if cfg.tool != "sparse":
        return {"scope":"perftest", "sustained":False}
    agg = raw["aggregate"]
    facts = {
        "replay":bool(cfg.replay),
        "unprofiled":not (cfg.trace or cfg.provider_perf or cfg.perf != "off" or getattr(cfg, "queue_stats", False) or getattr(cfg, "progress", False)),
        "long_enough":agg["series_ns"] >= min_time * 1000000,
        "busy":agg["duty"] >= min_share,
        "flows":agg["all_active_series_fraction"] >= min_share,
        "lanes":agg["lane_overlap_fraction"] >= min_share,
    }
    rotating = getattr(cfg, "plan_banks", 1) > 1 and not getattr(cfg, "repeat_bank", False)
    plan = "rotating_plan" if rotating else "fixed_plan"
    if getattr(cfg, "stream", False):
        facts["all_issuers"] = agg["global_issuer_fraction"] >= min_share
        facts["all_sq"] = agg["global_lane_fraction"] >= min_share
        if getattr(cfg, "schedule", "base") in ("pull", "aiv"):
            # Pull intentionally drains each wave. Never label its samples as a continuously busy ring.
            return dict(scope="ordered_group_replay", sustained=all(facts.values()), checks=facts,
                        min_ms=min_time, min_share=min_share, ring_progress=agg["min_crossing_fraction"])
        facts["ring_progress"] = agg["min_crossing_fraction"] >= min_share
        return dict(scope="continuous_" + plan, sustained=all(facts.values()), checks=facts,
                    min_ms=min_time, min_share=min_share)
    return dict(scope=plan if cfg.replay else "per_window_checked",
                sustained=all(facts.values()), checks=facts, min_ms=min_time, min_share=min_share)


def collect(a, b, min_time, min_share):
    report = load_pair(a,b)
    check(report["config"]["trial"] > 0, "need a positive trial number")
    return dict(config=report["config"], shape_sha256=report["shape_sha256"],
                A=endpoint(a), B=endpoint(b), aggregate=report.get("aggregate"),
                coverage=coverage(report,min_time,min_share))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--a-root", required=True, type=Path)
    p.add_argument("--b-root", required=True, type=Path)
    p.add_argument("--trials", nargs="+", type=int, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--min-ms", type=int, default=500)
    p.add_argument("--min-share", type=float, default=.8)
    p.add_argument("--require-sustained", action="store_true")
    args = p.parse_args()
    check(0 < args.min_ms and 0 < args.min_share <= 1 and len(set(args.trials)) == len(args.trials) <= 5000,
          "bad thresholds or duplicate trial")
    failed = []
    with args.out.open("x") as out:
        for i in args.trials:
            try:
                row = collect(args.a_root/f"t{i}-A", args.b_root/f"t{i}-B", args.min_ms, args.min_share)
                check(i == row["config"]["trial"], "wrong trial directory")
                if args.require_sustained and not row["coverage"]["sustained"]:
                    failed.append(i)
            except (ValueError, OSError, KeyError, TypeError, IndexError, ZeroDivisionError) as err:
                failed.append(i)
                row = {"trial":i,"error":type(err).__name__}
                print(f"invalid trial {i}: {err}")
            print(json.dumps(row,separators=(",",":"),allow_nan=False),file=out,flush=True)
    check(not failed, f"incomplete evidence or insufficient load in {failed}")


if __name__ == "__main__":
    os.umask(0o077)
    main()
