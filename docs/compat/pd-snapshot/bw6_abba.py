"""Validate time-ordered, same-route DataSystem ABBA blocks. Never pool different sample units."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
from statistics import median

from compare_bandwidth import match_layouts, replay_input, route_signature, summarize
from compare_extents import quantiles
from probe_pd import require


def active(result, factor, setting):
    t = result["totals"]
    if factor in ("JFC_SHARDS", "CQE_RUNS", "URMA_POLL_BATCH", "URMA_POLL_SPIN"):
        settings = result["client_settings"]
        require(result["config"]["mode"] == "client" and result["config"]["require_issuer_config"]
                and not int(settings.get("URMA_POLL_STATS", 0)) and not settings.get("QUEUE_STATS")
                and t.get("completed") == t["wrs"] and not t.get("rpc_calls"),
                "require uninstrumented direct READ and separate completion diagnostics")
    if factor in ("PIPELINE_PINNED", "PIPELINE_SPIN_US"):
        settings = result["client_settings"]
        require(result["config"]["mode"] == "client" and settings.get("SQ_PIPELINE") == 1
                and t.get("parallel_posts", 0) == t["posts"] and t.get("parallel_overlap_groups", 0) > 0
                and (factor != "PIPELINE_SPIN_US" or settings.get("PIPELINE_PINNED") == 1),
                "need active Client pipelines and separate proof of affinity")
    if factor == "ROW_PAIRS":
        require(result["config"]["requests"] == 1 and setting in (0, 1), "single-slot input required")
    if factor in ("SERIAL_MAX_PIECES", "SQ_WR_LIMIT"):
        cfg = result["config"]
        require(cfg["mode"] == "client" and cfg.get("require_issuer_config") and
                not result["client_settings"].get("QUEUE_STATS") and 0 <= setting <= 65536,
                "use uninstrumented Client with matching issuer configuration")
        if factor == "SERIAL_MAX_PIECES":
            require(result["client_settings"]["SUBMITTERS"] > 1 and
                    bool(t.get("parallel_posts")) == (setting == 0),
                    "compare active parallel posting to effective small-plan serialization")
        if factor == "SQ_WR_LIMIT":
            require(not setting or setting >= cfg["chain"], "isolate limit from chain shortening")
    if factor == "WR_TEMPLATE":
        count, reuse = t.get("template_posts",0), t.get("template_reuses",0)
        require((setting == 0 and count == reuse == 0) or
                (setting == 1 and count == t["posts"] and 0 < reuse <= count),
                "need fixed-width chains with measured WR template reuse")
    if factor == "ISSUER_LIMIT":
        n = t.get("issuer_batches", 0)
        require((not setting and not n) or (setting and n == t["batches"] and
                t["issuer_limit_sum"] == n * setting), "use issuer limit with eligible large batches only")
    if factor == "BATCH_METRICS":
        require(t.get("metric_batch_samples",0) == t["wrs"] * setting, "no coverage of WR histogram")
    if factor == "LAZY_WAKE":
        require(t.get("lazy_wake_groups",0) == t["posts"] * setting, "need all grouped posts")
    if factor == "REAP_BURST":
        require(t.get("burst_batches",0) == (setting > 1) * t["batches"], "reap setting not observed")
    if factor == "CHAIN":
        peaks = result["lifetime_peaks"]
        for peak in peaks if isinstance(peaks,list) else [peaks]:
            require(peak.get("chain_limit") == setting, "chain limit not confirmed by issuer")
    if factor in ("SQ_PIPELINE", "JETTIES", "SUBMITTERS"):
        require(result["config"].get("require_issuer_config") and not result["client_settings"].get("QUEUE_STATS"),
                "need verified operational settings without queue diagnostics")
        if factor == "SQ_PIPELINE":
            require(result["config"]["mode"] == "client" and setting in (0, 1),
                    "only prebound client uses the captured local scheduler")
            if setting:
                require(t.get("parallel_post_groups", 0) == t["batches"]
                        and t.get("parallel_posts", 0) == t["posts"] and t["posts"] > t["batches"]
                        and t.get("parallel_overlap_groups", 0) > 0,
                        "missing independent submitter activity")
        if factor == "JETTIES":
            require(t.get("observed_jetty_sum", 0) >= t["batches"]*setting, "not all SQs observed")
    if factor == "WR_BUDGET":
        peaks = result["lifetime_peaks"]
        for peak in peaks if isinstance(peaks,list) else [peaks]:
            require(0 < peak["peak_outstanding_wrs"] <= setting, "invalid maximum outstanding WRs")


def analyze(results, factor, floor):
    require(len(results) >= 8 and len(results)%4 == 0, "need at least two complete ABBA blocks")
    reference, values, groups, pairs = {}, {}, {"A":[], "B":[]}, []
    if factor == "LAYOUT":
        match_layouts(results)
    previous_end = -1
    for i, r in enumerate(results):
        arm = "ABBA"[i%4]
        cfg, settings = r["config"], dict(r["client_settings"])
        require(cfg.get("exact_rails") and not (cfg["traced"] or cfg["plan_trace"] or settings.get("PROFILE"))
                and cfg["transport"] == "read", "need uninstrumented READ with verified topology")
        fixed_cfg = dict(cfg)
        if factor == "ROW_PAIRS":
            fixed_cfg.pop("memory_floor", None)
        if factor == "LAYOUT":
            value = fixed_cfg.pop("layout")
            fixed_cfg.pop("memory_floor", None)
        else:
            value = fixed_cfg.pop("chain") if factor == "CHAIN" else settings.pop(factor)
        require(values.setdefault(arm, value) == value, "changed treatment within arm")
        active(r, factor, value)
        replay_input(r)
        summary = summarize(r,reference,strict_pair=factor != "LAYOUT")
        signature = (settings, fixed_cfg, route_signature(r), [(None if factor in ("CHAIN", "LAYOUT") else w["native"]["posts"],
                     None if factor == "LAYOUT" else w["native"]["wrs"],
                     w["call_step"]) for w in r["samples"]])
        require(reference.setdefault("same",signature) == signature, "changed workload, rails or other setting")
        clocks = r["clock"] if isinstance(r["clock"],list) else [r["clock"]]
        require(min(c["begin_monotonic_ns"] for c in clocks) > previous_end,
                "duplicate, concurrent or misordered run on D")
        previous_end = max(c["end_monotonic_ns"] for c in clocks)
        groups[arm].append((r,summary))
        if i%4 == 3:
            arms = [[s for _,s in groups[a][-2:]] for a in "AB"]
            def ratio(fn):
                left, right = (sum(map(fn, arm)) for arm in arms)
                return right/left
            pairs.append(dict(timed_ratio=ratio(lambda s:s["timed_series_useful_GBps"]),
                              busy_ratio=ratio(lambda s:s["workload"]["useful_GBps"]),
                              sdk_union_ratio=ratio(lambda s:s["sdk_union_useful_GBps"]),
                              sdk_p99_ratio=ratio(lambda s:s["call_ns"]["p99"]),
                              window_p99_ratio=ratio(lambda s:s["workload"]["window_ns"]["p99"])))
    require(values["A"] != values["B"], "no treatment difference")
    if factor == "CHAIN":
        for r, _ in groups[max(values, key=values.get)]:
            require(r["totals"]["wrs"] > r["totals"]["posts"] * min(values.values()),
                    "no evidence for longer chains than the smaller setting")
    if factor == "REAP_BURST":
        require(1 in values.values(), "need a 1 vs N comparison to check activation")
    if factor == "WR_BUDGET":
        require(min(values.values()) > 0, "use explicit positive budgets")
        for r, _ in groups[max(values,key=values.get)]:
            peaks = r["lifetime_peaks"]
            require(all(p["peak_outstanding_wrs"] > min(values.values())
                        for p in (peaks if isinstance(peaks,list) else [peaks])),
                    "larger budget never observed above smaller cap on every rank")
    data = {}
    for arm, runs in groups.items():
        samples = [w for r,_ in runs for w in r["samples"]]
        unit = {}
        for name, ns in (("sdk",[v for w in samples for v in w["call_ns"]]),
                         ("batch",[v for w in samples for v in w["batch_ns"]]),
                         ("window",[w["elapsed_ns"] for w in samples])):
            unit[name] = dict(count=len(ns),tail_sample_floor_met=len(ns)>=floor,**quantiles(ns))
        data[arm] = dict(latency_ns=unit, timed_GBps=[s["timed_series_useful_GBps"] for _,s in runs],
                         active_GBps=[s["workload"]["useful_GBps"] for _,s in runs],
                         sdk_union_GBps=[s["sdk_union_useful_GBps"] for _,s in runs],
                         wrs_per_post=[s["wrs_per_post"] for _,s in runs],
                         all_process_series_fraction=[s["all_process_series_fraction"] for _,s in runs],
                         issuer_policy=[s["issuer_policy"] for _,s in runs])
    return dict(factor=factor, settings=values, trace_sha256=results[0]["trace_sha256"], blocks=pairs,
                median_block_ratios={k:median(v[k] for v in pairs) for k in pairs[0]},
                tail_floor=floor, arms=data)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--factor", required=True, choices=["JFC_SHARDS","CQE_RUNS","URMA_POLL_BATCH","URMA_POLL_SPIN","PIPELINE_PINNED","PIPELINE_SPIN_US","ROW_PAIRS","LAYOUT","SERIAL_MAX_PIECES","SQ_WR_LIMIT","SQ_PIPELINE","JETTIES","SUBMITTERS","CHAIN","WR_TEMPLATE","ISSUER_LIMIT","BATCH_METRICS","LAZY_WAKE","REAP_BURST","WR_BUDGET"])
    p.add_argument("runs", nargs="+", type=Path)
    args = p.parse_args()
    result = analyze([json.loads(path.read_text()) for path in args.runs],args.factor,1000)
    result["input_sha256"] = [sha256(path.read_bytes()).hexdigest() for path in args.runs]
    print(json.dumps(result,separators=(",",":")))
