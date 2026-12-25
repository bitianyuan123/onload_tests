"""Single-caller C4 replay. Change the number of active requests and misses within one grant session."""

import argparse
import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace
from time import perf_counter_ns

from compare_extents import quantiles
from probe_pd import delta, require
from shared_decode import check_step, measure, plan_step, prepare, retire, run_config

ARMS = ("legacy", "grouped", "deep", "auto")
SHAPES = ((1, 1), (4, 1), (4, 8), (4, 64), (1, 32), (4, 16))


def check(args, sample):
    n, rows = SHAPES[sample["step"] % len(SHAPES)]
    counts = sample["native"]
    require((n, rows) == (sample["requests"], sample["rows"]), "changed trace")
    check_step(SimpleNamespace(mode=args.mode, schedule="batch", requests=n, rows=rows, limit=1),
               sample, counts)
    require(sample["sdk_peak"] == 1 and sample["shards"] == 0, "unexpected host concurrency")
    require(sample["group_calls"] == int(args.arm != "legacy"), "grouped binding mismatch")
    require(sample["group_ranges"] == (2 * n * rows if args.arm != "legacy" else 0), "wrong group intervals")
    require(sample["cap"] == (4 if args.arm in ("auto", "deep") else 1)
            and sample["chain"] == 16, "incorrect policy on the READ initiator")
    histogram = [counts.get(f"auto_depth_{i}", 0) for i in range(1, 5)]
    require(counts.get("auto_batches", 0) == sum(histogram) == int(args.arm == "auto"),
            "wrong AUTO mode or peer count")
    require(counts.get("auto_pipelined", 0) == sum(histogram[1:]), "inconsistent pipeline counts")
    require(0 < sample["peak_chains"] <= sample["cap"] * sample["peak_rails"], "invalid chain peak")
    if args.arm == "auto" and rows == 1:
        require(histogram[0] == 1 and not counts.get("auto_striped"), "tiny request split")


def run(p, d, args, journal):
    sources = prepare(p, d, args, journal)
    require(d.native_read_stats()["held_keys"] == args.requests * args.pages // 64, "incomplete admission")
    output = hashlib.sha256()
    samples = []
    for step in range(-args.warmup, args.steps):
        n, rows = SHAPES[step % len(SHAPES)]
        start = perf_counter_ns()
        plans, expected = plan_step(SimpleNamespace(pages=args.pages, rows=rows), sources[:n], step + args.warmup)
        plan = [item for part in plans for item in part]
        setup_ns = perf_counter_ns() - start
        before, profile = d.native_read_stats(), d.profile_snapshot()
        sample, raw = measure(d, [plan], None)
        end = d.native_read_stats()
        sdk, counts = delta(profile, d.profile_snapshot()), delta(before, end)
        require(end["peak_inflight"] == end["concurrency_limit"] == 1 and end["inflight"] == 0,
                "expected one synchronous calling thread")
        require(raw == expected and not d.window_used, "wrong C4 bytes, order or outstanding lease")
        sample.update(step=step, requests=n, rows=rows, trace_setup_ns=setup_ns,
                      group_calls=sdk.get("read_native_group_calls", 0),
                      group_ranges=sdk.get("read_native_group_ranges", 0),
                      sdk_native_ns=sdk.get("read_native_ns", 0), cap=end.get("pipeline_cap"),
                      chain=end.get("chain_limit"), peak_chains=end.get("peak_chains", 0),
                      peak_rails=end.get("rails", 0), native={k: v for k, v in counts.items() if v})
        check(args, sample)
        if step >= 0:
            output.update(b"".join(raw))
            samples.append(sample)
    retire(p, d, sources)
    return dict(mode=args.mode, arm=args.arm, pages=args.pages, steps=args.steps, warmup=args.warmup,
                digest=output.hexdigest(), status="pass", samples=samples)


def summarize(records):
    require(set(records) == set(ARMS), "missing arm")
    reference = records["legacy"]
    summary = {}
    for arm, record in records.items():
        args = SimpleNamespace(**record)
        require(args.status == "pass" and args.arm == arm and args.steps == len(args.samples) >= len(SHAPES),
                "incomplete run")
        require(all(record[k] == reference[k] for k in ("mode", "steps", "warmup", "pages", "digest")),
                "unpaired trace")
        for step, item in enumerate(args.samples):
            require(step == item["step"], "incomplete trace")
            check(args, item)
        if arm == "auto":
            require(any(s["native"].get("auto_pipelined") for s in args.samples), "no adaptive pipeline")
        end = args.samples[-1]
        if arm in ("deep", "auto"):
            require(end["peak_chains"] > end["peak_rails"], "no multiple chains per rail observed")
        groups = {}
        for idx, (requests, rows) in enumerate(SHAPES):
            group = args.samples[idx::len(SHAPES)]
            metrics = {k: quantiles([s[k] for s in group])
                       for k in ("wall_ns", "cpu_ns", "sdk_native_ns", "release_ns")}
            counts = {k: sum(s["native"].get(k, 0) for s in group)
                      for k in ("read_ns", "post_ns", "wait_ns", "posts", "wrs", "completed", "rpc_calls",
                                "credit_stalls", "dst_sges", "completion_groups", "auto_striped",
                                "auto_depth_1", "auto_depth_2", "auto_depth_3", "auto_depth_4")}
            groups[f"{requests}x{rows}"] = dict(n=len(group), bytes_per_step=584 * requests * rows,
                                                **metrics, totals=counts)
        summary[arm] = dict(by_shape=groups, peak_chains=end["peak_chains"], peak_rails=end["peak_rails"])
    for arm, base in (("grouped", "legacy"), ("deep", "grouped"), ("auto", "grouped"), ("auto", "deep")):
        for key, group in summary[arm]["by_shape"].items():
            ref = summary[base]["by_shape"][key]
            group["minus_" + base] = {metric: {q: group[metric][q] - ref[metric][q] for q in ("p50", "p99")}
                                       for metric in ("wall_ns", "cpu_ns")}
    return summary


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="command", required=True)
    compare = sub.add_parser("compare")
    compare.add_argument("directory", type=Path)
    run_one = sub.add_parser("run")
    run_one.add_argument("--arm", choices=ARMS, required=True)
    run_one.add_argument("--mode", choices=("worker", "client"), required=True)
    run_one.add_argument("--trusted-client", action="store_true")
    run_one.add_argument("--cycles", type=int, default=32)
    run_one.add_argument("--config", type=Path, required=True)
    run_one.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()
    if args.command == "compare":
        data = {k: json.loads((args.directory / f"{k}.json").read_text()) for k in ARMS}
        print(json.dumps(summarize(data), separators=(",", ":")))
        return
    require((args.mode == "client") == args.trusted_client, "wrong trust mode")
    require(1 <= args.cycles <= 512, "invalid cycle count")
    require(int(os.getenv("DS_NATIVE_READ_CONCURRENCY", "1")) == 1
            and int(os.getenv("HISPARSE_NATIVE_READ_SHARD_BYTES", "0")) == 0, "disable Python sharding")
    args.requests, args.pages = 4, 128
    args.warmup, args.steps = 2 * len(SHAPES), args.cycles * len(SHAPES)
    result = run_config(args, run)
    print(args.mode, args.arm, result["digest"], len(result["samples"]))


if __name__ == "__main__":
    main()
