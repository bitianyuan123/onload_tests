"""Recompute indexed READ bandwidth over matched B089 bursts, keeping concurrent spans separate."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

from compare_extents import quantiles
from indexed_bandwidth import (HARNESS_TIMES, ISSUER, MAX_READ_CHAIN, MAX_WR_BUDGET, ROW, active_processes,
                               check_credits, check_issuer, oracle, plans, totals, workload)
from probe_pd import require


def check_oracle(sample, cfg, size):
    record, native = sample["oracle"], sample["native"]
    unique = record["unique_bytes"]
    useful = record["batch_unique_bytes"]
    extra = record["extra_bytes"]
    saved = record["saved_intervals"]
    require(all(type(v) is int and v >= 0 for v in record.values())
            and 0 < useful <= unique <= size and not (unique % ROW or useful % ROW or extra % ROW)
            and (cfg["pattern"] in ("hot", "mixed") or unique == useful == size)
            and native["bytes"] == unique + extra
            and native["intervals"] == record["intervals"] - saved > 0,
            "wrong oracle, transport bytes or interval count")
    pairs = extra // ROW - saved
    singles = saved - pairs
    require(0 <= pairs <= record["gap2"] and 0 <= singles <= record["gap1"]
            and (not pairs or cfg["gap"] == 2 * ROW) and (not saved or cfg["gap"] >= ROW)
            and extra * 100 <= unique * cfg["extra_pct"], "invalid extra READ coverage")
    times = sample["sdk_ns"]
    require(all(type(v) is int and v >= 0 for v in times.values()), "invalid SDK timings")
    require((times.get("read_index_build_ns", 0) > 0) == bool(cfg["plan_trace"]), "invalid plan timing mode")
    if cfg["plan_trace"]:
        require(times["read_index_sort_ns"] + times["read_index_merge_ns"] <= times["read_index_build_ns"]
                and times["read_index_lock_wait_ns"] <= times["read_index_snapshot_ns"], "invalid nested timing")


def replay_input(result):
    cfg = SimpleNamespace(**result["config"])
    processes = result.get("processes", 1)
    digest = hashlib.sha256()
    require(cfg.evidence_version == 2, "need indexed replay v2")
    if cfg.cycle_windows:
        digest.update(f"cycle={cfg.cycle_windows},windows={cfg.windows}".encode())
    bank = []
    for i, sample in enumerate(result["samples"]):
        if not cfg.cycle_windows or i < cfg.cycle_windows:
            jobs = plans(cfg, cfg.burst * i, digest, vectorized=False)
            expected = oracle([t for lane in jobs for t in lane])
            if cfg.cycle_windows:
                bank.append(expected)
        else:
            expected = bank[i % cfg.cycle_windows]
        require({k: v * processes for k, v in expected.items()} == sample["oracle"],
                "regenerated plan does not match reported evidence")
    require(digest.hexdigest() == result["trace_sha256"], "regenerated input differs from captured digest")


def route_signature(result):
    count = result.get("processes", 1)
    peaks = result["lifetime_peaks"]
    peaks = peaks if isinstance(peaks, list) else [peaks]
    n = peaks[0].get("rails", 0) if peaks else 0
    require(len(peaks) == count and 1 <= n <= 4 and all(p.get("rails") == n for p in peaks)
            and result["config"].get("exact_rails") in (None, n), "inconsistent issuer rail counts")
    splits = []
    for sample in result["samples"]:
        native = sample["native"]
        total = [native.get(f"rail_{i}_bytes", 0) for i in range(4)]
        ranks = [total] if count == 1 else sample.get("rank_bytes", [])
        require(len(ranks) == count and sum(total) == native["bytes"]
                and all(len(row) == 4 and min(row[:n]) > 0 and not any(row[n:]) for row in ranks)
                and [sum(c) for c in zip(*ranks)] == total, "missing or inconsistent per-process rail bytes")
        splits.append(ranks)
    return n, splits


def match_routes(results):
    require({x["config"]["mode"] for x in results} == {"worker", "client"}, "need Worker and Client runs")
    ref = None
    for x in results:
        cfg = x["config"]
        require(cfg.get("transport") == "read" and cfg.get("evidence_version") == 2,
                "route comparison needs audited reads")
        signature = (route_signature(x), x.get("processes", 1), x["trace_sha256"], x["client_settings"],
                     {k: v for k, v in cfg.items() if k != "mode"},
                     [(w["oracle"], w["native"]["wrs"], w["native"]["posts"], len(w["call_ns"])) for w in x["samples"]])
        if ref is None:
            ref = signature
        require(signature == ref, "different route workload, topology settings, WRs or post count")


def match_layouts(results):
    from shared_decode import C4_STRIDES
    layouts = set()
    ref = None
    for x in results:
        cfg = dict(x["config"])
        mode = cfg.pop("layout")
        cfg.pop("memory_floor", None)
        require(mode in C4_STRIDES and cfg.get("transport") == "read" and cfg.get("evidence_version") == 2
                and not cfg["gap"] and not cfg["extra_pct"] and cfg.get("verify_compact"),
                "compare tight or padded C4 with exact READ validation")
        layouts.add(mode)
        shape = (cfg, x["trace_sha256"], x["client_settings"], x.get("processes", 1), route_signature(x),
                 [len(w["call_ns"]) for w in x["samples"]])
        if ref is None:
            ref = shape
        require(shape == ref, "changed workload, routing, settings or call shape")
    require(len(layouts) >= 2, "need at least two different storage layouts")


def match_rails(results):
    counts, reference = set(), None
    for result in results:
        cfg = result["config"]
        n, splits = route_signature(result)
        require(cfg.get("exact_rails") == n and cfg.get("transport") == "read" and cfg.get("evidence_version") == 2,
                "rail comparison requires audited exact-rail READs")
        counts.add(n)
        settings = {k: v for k, v in result["client_settings"].items()
                    if k not in {"URMA_MIN_ACTIVE_PORTS", "URMA_PORT_EIDS", "URMA_BALANCE_LEVEL", "URMA_REQUIRE_BALANCE"}}
        signature = (result["trace_sha256"], result.get("processes", 1), settings,
                     {k: v for k, v in cfg.items() if k != "exact_rails"},
                     [(sample["oracle"], sample["native"]["wrs"], sample["call_step"], list(map(sum, ranks)))
                      for sample, ranks in zip(result["samples"], splits, strict=True)])
        if reference is None:
            reference = signature
        require(reference == signature, "different rail workload, WR count, issuer or scheduling")
    require(len(counts) >= 2, "need at least two logical rail counts")


def check_ack(result):
    cfg, settings = result["config"], result["client_settings"]
    peaks = result["lifetime_peaks"]
    peaks = peaks if isinstance(peaks, list) else [peaks]
    require(len(peaks) == result.get("processes", 1), "missing issuer snapshot")
    budget = settings.get("WR_BUDGET", 0)
    require(0 <= budget <= MAX_WR_BUDGET, "invalid WR budget")
    for state in peaks:
        check_issuer(state, budget, settings.get("SUBMITTERS", 1), settings.get("RAIL_PARALLEL", 0),
                     cfg.get("require_issuer_config", False))
        if any(k in state for k in ISSUER):
            require(state.get("chain_limit") == cfg["chain"] and state.get("pipeline_cap") == cfg["depth"],
                    "issuer chain or depth differs from captured configuration")
            require(not budget or 0 < state.get("peak_outstanding_wrs", 0) <= budget, "invalid WR budget evidence")


def check_write_ack(result):
    cfg = result["config"]
    depth = cfg["write_depth"]
    peaks = result["lifetime_peaks"]
    peaks = peaks if isinstance(peaks, list) else [peaks]
    require(1 <= depth <= 8 and len(peaks) == result.get("processes", 1), "bad WRITE depth or rank count")
    for state in peaks:
        require(state.get("chain_limit") == cfg["write_chain"] and state.get("pipeline_cap") == depth
                and 1 <= state.get("peak_depth", 0) <= depth, "wrong WRITE issuer configuration or peak")


def issuer_profile(t, independent=False):
    posts = t["posts"]
    waits = t.get("trace_credit_wait_calls", 0)
    blocked, rejected = t.get("trace_credit_wait_ns", 0), t.get("trace_credit_retry_ns", 0)
    # Parallel tasks report summed stalls, but post_ns covers the last finisher only.
    rest = None if independent else t["post_ns"] - blocked - rejected
    require(rest is None or rest >= 0, "credit phases exceed enclosing submission")
    return dict(wait_calls=waits, wait_ns_per_success=blocked/posts,
                retry_ns_per_success=rejected/posts, residual_post_ns_per_success=rest/posts if rest is not None else None,
                wait_ns_per_attempt=blocked/waits if waits else None,
                wait_cpu_ns_per_attempt=t.get("trace_credit_wait_cpu_ns", 0)/waits if waits else None,
                post_cpu_ns_per_success=t.get("trace_post_cpu_ns", 0)/posts,
                provider_call_ns_per_chain=(t.get("trace_post_call_ns", 0)/t["trace_chains"]
                                            if t.get("trace_chains") else None))


def summarize(result, reference, *, strict_pair=False):
    cfg = result["config"]
    samples = result["samples"]
    require(result["status"] == "pass" and len(samples) == cfg["windows"] > 0, "missing timed windows")
    key = ("requests", "rows", "pages", "pattern", "windows", "burst", "warmup", "traced")
    signature = (result["trace_sha256"], *(cfg[name] for name in key), result["client_settings"].get("PROFILE", 0),
                 cfg.get("plan_trace", 0), cfg.get("verify_compact", False))
    require(signature == reference.setdefault("trace", signature), "different logical traces or profile settings")
    processes = result.get("processes", 1)
    require(1 <= processes <= 16, "invalid process count")
    audited = cfg.get("evidence_version") == 2
    require(cfg.get("evidence_version", 1) in (1, 2), "unknown measurement version")
    if cfg.get("exact_rails"):
        route_signature(result)
    if strict_pair:
        require(audited, "strict pairing needs indexed replay v2")
        pair = (processes, cfg.get("inline", False), cfg.get("poll_cpus", []), cfg.get("process_cpus", []), *(cfg[k] for k in ("layout", "schedule", "plan_rows", "submitters", "cycle_windows",
                                             "seed", "plan_trace", "mode", "transport")))
        require(pair == reference.setdefault("pair", pair), "unpaired layout, timing, issuer, process or call shape")
    if audited:
        settings = result["client_settings"]
        if cfg.get("transport") == "read":
            check_ack(result)
        elif cfg.get("transport") == "write" and "write_depth" in cfg:
            check_write_ack(result)
        require(cfg["gap"] == settings.get("COALESCE_GAP", 0)
                and cfg["extra_pct"] == settings.get("MAX_EXTRA_PCT", 0)
                and cfg["plan_trace"] == settings.get("PLAN_TRACE", 0)
                and (cfg["gap"] == cfg["extra_pct"] == 0 or
                     (cfg["layout"] == "interleaved" and not settings.get("C4_PLANES")
                      and settings.get("COMPACT_PLAN", 1) and cfg["gap"] in (ROW, 2 * ROW)
                      and 1 <= cfg["extra_pct"] <= 50)), "invalid captured gap or timing settings")
    burst = processes * cfg["burst"]
    size = ROW * cfg["requests"] * cfg["rows"] * burst
    for sample in samples:
        native = sample["native"]
        require(sample["logical_bytes"] == size, "altered logical bytes")
        if audited:
            check_oracle(sample, cfg, size)
            check_credits(native, settings.get("FAIR_SHARE", 0), settings.get("EARLY_CREDIT", 0))
        else:
            require(0 < native["bytes"] <= size and (cfg["pattern"] in ("hot", "mixed") or native["bytes"] == size),
                    "altered byte counts")
        require(native["batches"] == len(sample["call_ns"]) and burst == len(sample["batch_ns"])
                and native["wrs"] == native["completed"] and native["wrs"] >= native["posts"] > 0
                and not native.get("binds") and not native.get("refreshes")
                and native.get("rpc_calls", 0) == (0 if cfg["mode"] == "client" else native["batches"]),
                "incomplete READ or unexpected RPC")
        writes = native.get("rpc_write_batches", 0)
        transport = cfg.get("transport", "read")
        if "chain" in cfg:
            require(1 <= cfg["chain"] <= MAX_READ_CHAIN and 1 <= cfg.get("write_chain", 1) <= 64,
                    "invalid READ or WRITE chain")
            limit = cfg["chain"] if not writes else cfg["write_chain"]
            if 0 < writes < native["batches"]:
                limit = max(cfg["chain"], cfg["write_chain"])
            require(native["wrs"] <= limit * native["posts"], "impossible WR chain length")
        require(0 <= writes <= native["batches"] and (not writes or cfg["mode"] == "worker")
                and (transport == "auto" or writes == (native["batches"] if transport == "write" else 0)),
                "transfer route changed")
        if "transport" in cfg:
            require(sum(native.get(f"rail_{i}_bytes", 0) for i in range(4)) == native["bytes"],
                    "missing per-rail evidence")
        intervals = {}
        for step, start, length in zip(sample["call_step"], sample["call_start_ns"], sample["call_ns"], strict=True):
            require(0 <= step < burst and 0 <= start < start + length <= sample["elapsed_ns"],
                    "invalid call boundaries")
            lo, hi = intervals.get(step, (start, start + length))
            intervals[step] = min(lo, start), max(hi, start + length)
        require(len(intervals) == burst and min(lo for lo, _ in intervals.values()) == 0
                and max(hi for _, hi in intervals.values()) == sample["elapsed_ns"]
                and all(sample["batch_ns"][step] == hi - lo for step, (lo, hi) in intervals.items()),
                "logical latency differs from the captured call windows")
        require(all(0 < x <= sample["elapsed_ns"] for x in sample["batch_ns"] + sample["call_ns"]),
                "invalid call or logical batch latency")
    computed = totals(samples)
    timing = {"series_ns", "series_GBps", "duty_cycle"}
    legacy = "cycle_windows" not in cfg and not timing.intersection(result)
    require(all(result.get(k) == v for k, v in computed.items() if not (legacy and k in timing)),
            "stored summary differs from measured windows")
    extra = {}
    if audited:
        payload = workload(samples, processes, cfg["burst"])
        require(payload == result["workload"], "stored payload or concurrency differs from call timeline")
        baseline_useful = reference.setdefault("useful", payload)
        extra.update(workload=payload, useful_rate_ratio=payload["useful_GBps"] / baseline_useful["useful_GBps"],
                     useful_series_ratio=payload["useful_series_GBps"] / baseline_useful["useful_series_GBps"])
        clock = result["clock"] if processes > 1 else [result["clock"]]
        require(len(clock) == processes, "missing process clock")
        wall = max(c["end_monotonic_ns"] for c in clock) - min(c["begin_monotonic_ns"] for c in clock)
        require(wall >= computed["series_ns"] and min(c["timed_series_cpu_ns"] for c in clock) >= 0,
                "invalid replay clock or CPU time")
        sdk_ns = Counter()
        for sample in samples:
            sdk_ns.update(sample["sdk_ns"])
        busy = sum(payload["sdk_process_ns"][1:])
        stages = {}
        for key in HARNESS_TIMES:
            if any(key in sample for sample in samples):
                values = [sample.get(key) for sample in samples]
                require(all(type(x) is int and x >= 0 for x in values), f"invalid or missing {key}")
                stages[key] = quantiles(values)
        for sample in samples:
            require(sample.get("verify_ns", 0) + sample.get("release_ns", 0) <= sample["verify_release_ns"],
                    "verify and release exceed enclosing duration")
        extra.update(sdk_union_ns=busy, sdk_union_useful_GBps=payload["batch_unique_bytes"] / busy,
                     sdk_union_fraction=busy / wall, per_window_summed_rank_ns=stages,
                     template_build_ns_by_rank=[c.get("template_build_ns") for c in clock],
                     admission=result.get("admission"), index=result.get("index"),
                     tail_samples={key: dict(n=n, p99_is_max_rank=n < 100, at_least_1000=n >= 1000)
                                   for key, n in (("window", len(samples)), ("batch", len(samples) * burst),
                                                  ("call", computed["totals"]["batches"]))},
                     all_process_series_fraction=payload["sdk_process_ns"][-1] / wall,
                     timed_series_ns=wall, timed_series_useful_GBps=payload["batch_unique_bytes"] / wall,
                     timed_series_cpu_cores=sum(c["timed_series_cpu_ns"] for c in clock) / wall,
                     summed_dispatch_ns=sum(s.get("dispatch_ns", 0) for s in samples),
                     summed_join_ns=sum(s.get("join_ns", 0) for s in samples),
                     summed_prepare_ns=sum(s["prepare_ns"] for s in samples),
                     summed_verify_release_ns=sum(s["verify_release_ns"] for s in samples),
                     summed_sdk_ns=dict(sdk_ns))
    counts = computed["totals"]
    posts = counts["posts"]
    calls = counts["batches"]
    fair = counts.get("fair_batches", 0)
    if audited and cfg["traced"] and "post_ns" in counts and not counts.get("rpc_write_batches"):
        extra["post_profile"] = issuer_profile(counts, settings.get("SUBMITTERS", 1) > 1)
    if audited and counts.get("rpc_write_batches"):
        extra["remote_write"] = dict(
            **{k:counts.get(k,0)/counts["rpc_write_batches"] for k in
               ("rpc_write_ns", "rpc_write_plan_ns", "rpc_write_spans")},
            mean_spans_per_wr=counts["rpc_write_spans"]/counts["wrs"] if counts["rpc_write_batches"] == calls else None)
    if audited:
        extra.update(sdk_calls=calls, sdk_calls_per_window=calls/cfg["windows"],
                     issuer_policy={k: counts.get(k, 0) for k in (
                         "issuer_batches", "issuer_waits", "issuer_wait_ns", "issuer_limit_sum",
                         "lazy_wake_groups", "lazy_waits", "burst_batches", "burst_reaps",
                         "metric_batch_calls", "metric_batch_samples", "template_posts", "template_reuses")},
                     credit_stalls_per_post=counts.get("credit_stalls", 0)/posts,
                     issuer_post_ns_per_success=counts.get("post_ns", 0)/posts,
                     client_queue_wait_ns_per_call=counts.get("queue_wait_ns", 0)/calls,
                     issuer_ns_per_call={k: counts[k]/calls for k in ("read_ns", "post_ns", "wait_ns")
                                         if k in counts},
                     sdk_ns_per_call={k: v/calls for k,v in sdk_ns.items()},
                     series_million_wrs_per_second=counts["wrs"]*1000/wall,
                     issuer_trace_ns_per_call={k: v/calls for k,v in counts.items()
                                               if k.startswith("trace_") and k.endswith("_ns")}
                                              if cfg["traced"] else None,
                     early_credit_posts=counts.get("early_credit_posts", 0))
        if fair:
            extra["fair_share"] = {k: counts.get(k, 0)/fair for k in
                                   ("fair_limited_batches", "fair_readers_sum", "fair_depth_sum", "fair_capacity_sum")}
    batches = cfg["windows"] * burst
    baseline = reference.setdefault("baseline", computed)
    return dict(**extra, config=cfg, series_GBps=computed.get("series_GBps"), duty_cycle=computed.get("duty_cycle"),
                payload_bytes=counts["bytes"], logical_batches=batches,
                cpu_ns_per_batch=computed["process_cpu_ns"] / batches,
                process_cpu_per_active_wall=computed["process_cpu_ns"] / computed["elapsed_ns"],
                processes=processes, common_windows=result.get("common_windows"),
                start_skew_ns=result.get("start_skew_ns"), client_settings=result["client_settings"], lifetime_peaks=result["lifetime_peaks"],
                GBps=computed["GBps"], logical_GBps=computed["logical_GBps"],
                logical_rate_ratio=computed["logical_GBps"] / baseline["logical_GBps"],
                batch_ns=computed["batch_ns"], call_ns=computed["call_ns"],
                p99_ratio=computed["batch_ns"]["p99"] / baseline["batch_ns"]["p99"],
                million_wrs_per_second=computed["million_wrs_per_second"],
                posts_per_parallel_dispatch=(counts.get("parallel_posts", 0) / counts["parallel_post_groups"]
                                             if counts.get("parallel_post_groups") else None),
                active_bytes_per_wr=counts["bytes"] / counts["wrs"],
                wrs_per_post=counts["wrs"] / counts["posts"],
                per_batch={k: counts.get(k, 0) / batches for k in
                           ("bytes", "wrs", "posts", "batches", "rpc_calls", "credit_stalls", "ready_reaps",
                            "selected_jetty_sum", "observed_jetty_sum", "effective_chain_sum", "multi_jetty_groups",
                            "parallel_post_groups", "parallel_posts", "parallel_overlap_groups",
                            "rpc_write_batches", "rpc_write_ns", "rpc_write_plan_ns", "rpc_write_spans")},
                summed_ns_per_wr={k: counts.get(k, 0) / counts["wrs"] for k in ("post_ns", "wait_ns", "read_ns")},
                logical_rails={k: v for k, v in counts.items() if k.startswith("rail_") and k.endswith("_bytes")},
                ports=computed["ports"], trace_overlap_batches=counts.get("trace_overlap_batches", 0))


def export_evidence(target, i, result, report):
    records = result["samples"]
    cfg = result["config"]
    require(cfg.get("evidence_version") == 2, "evidence export needs indexed replay v2")
    summary = dict(trial=i, trace=result["trace_sha256"], clock=result["clock"], **report)
    target.write(json.dumps(summary, separators=(",", ":")) + "\n")
    detailed = set(range(0, len(records), max(1, len(records) // 8)))
    detailed.update(sorted(range(len(records)), key=lambda k: max(records[k]["batch_ns"]), reverse=True)[:8])
    for k, sample in enumerate(records):
        data = {key: value for key, value in sample.items() if not key.startswith("call_")}
        data["sdk_process_ns"] = active_processes(sample, result.get("processes", 1), cfg["burst"])
        if k in detailed:
            data.update({key: val for key, val in sample.items() if key.startswith("call_")})
        target.write(json.dumps(dict(trial=i, window=k, **data), separators=(",", ":")) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+", type=Path)
    parser.add_argument("--layout-pair", action="store_true", help="only change C4 storage stride")
    parser.add_argument("--route-pair", action="store_true", help="only issuer changes, require both Client and Worker")
    parser.add_argument("--rail-pair", action="store_true", help="matched work across different logical rail counts")
    parser.add_argument("--strict-pair", action="store_true", help="require matched process, issuer and call shape")
    parser.add_argument("--replay-input", action="store_true", help="rebuild every row and window oracle offline")
    parser.add_argument("--evidence", type=Path, help="write bounded JSONL window evidence to a new local file")
    args = parser.parse_args()
    reference = {}
    require(not args.strict_pair or len(args.runs) >= 2, "strict pairing needs at least two runs")
    results = [json.loads(path.read_text()) for path in args.runs]
    require(args.route_pair + args.rail_pair + args.strict_pair + args.layout_pair <= 1, "use one pairing policy")
    if args.layout_pair:
        match_layouts(results)
    if args.route_pair:
        match_routes(results)
    if args.rail_pair:
        match_rails(results)
    reports = [summarize(result, reference, strict_pair=args.strict_pair) for result in results]
    if args.replay_input:
        for result in results:
            replay_input(result)
    if args.evidence:
        require(sum(1 + len(r["samples"]) for r in results) <= 5000, "split evidence export to stay below 5000 lines")
        with args.evidence.open("x") as f:
            for i, (result, report) in enumerate(zip(results, reports)):
                export_evidence(f, i, result, report)
    for i, report in enumerate(reports):
        print(json.dumps(dict(trial=i, **report), separators=(",", ":")))
