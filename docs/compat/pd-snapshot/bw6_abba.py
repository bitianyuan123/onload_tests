"""Validate time-ordered, same-route DataSystem ABBA blocks. Never pool different sample units."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
from statistics import median

from bw13_completion import BW16_FACTORS, add_poller, fields, issuer_policy, poll_geometry
from shared_decode import C4_STRIDES
from compare_bandwidth import match_layouts, replay_input, route_signature, summarize
from compare_extents import quantiles
from probe_pd import require


BW19_FACTORS = ("ROW_MASK", "BOUND_PLAN", "FUSED_PLAN")
VERIFIED = BW16_FACTORS + ("FAST_ROWS",) + BW19_FACTORS


def active(result, factor, setting):
    t = result["totals"]
    if factor in VERIFIED:
        cfg, settings = result["config"], result["client_settings"]
        require(all(k in settings for k in BW16_FACTORS) and settings["CHAIN_ROUTES"] in (0, 1)
                and settings["ROW_SORT"] in (0, 1) and 0 <= settings["WAIT_SPIN_US"] <= 1000
                and settings[factor] == setting, "need explicit BW16 settings")
        require(cfg.get("inline") and cfg["burst"] == cfg["submitters"] == result.get("processes", 1) == 1
                and cfg["events"] == 3 and settings.get("GROUP_WAIT") == 1
                and not (settings.get("SCOPE") or cfg.get("adaptive")) and cfg["warmup"] > 0
                and all(w["native"].get("event_mode_3_batches") == w["native"]["batches"] == 1
                        for w in result["samples"]), "need single-process grouped mode 3 without tracing or adaptation")
        if factor in BW19_FACTORS:
            require(not cfg.get("prepared") and cfg["layout"] == "interleaved" and not cfg.get("gap")
                    and all(settings.get(k) in ((0,1,2) if k=="FUSED_PLAN" else (0,1)) for k in BW19_FACTORS)
                    and not settings.get("C4_PLANES"), "need exact indexed interleaved C4 rows")
            if settings["BOUND_PLAN"]:
                require(cfg["limit"] == 1 and settings["COMPACT_PLAN"] == 1, "need exclusive compact bound lookup")
            if settings["ROW_MASK"]:
                require(settings.get("FAST_ROWS") == settings.get("DENSE_PLAN") == 1,
                        "mask requires dense fast rows")
        if factor == "FAST_ROWS":
            require(not cfg.get("prepared") and setting in (0,1) and cfg["layout"] in C4_STRIDES
                    and settings.get("COMPACT_PLAN") == 1, "need indexed compact C4 reads")
        if factor == "CHAIN_ROUTES":
            require(cfg["chain"] > 32 and t["wrs"] > t["posts"] * 32, "need chains crossing 32-WR route slots")
        if factor == "ROW_SORT":
            n = cfg["rows"] * cfg["requests"]
            require(not cfg.get("prepared") and cfg["layout"] in C4_STRIDES and 1024 <= n <= min(8192, cfg["plan_rows"])
                    and settings.get("RADIX_SORT") == settings.get("COMPACT_PLAN") == 1,
                    "need indexed compact C4 plans and active radix sort")
    if factor in VERIFIED + ("JFC_SHARDS", "CQE_RUNS", "URMA_POLL_BATCH", "URMA_POLL_SPIN"):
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


def timing_issuer(result, lines):
    cfg, settings = result["config"], result["client_settings"]
    shards = settings["JFC_SHARDS"]
    require(1 <= shards <= settings["JETTIES"] <= 8, "invalid issuer completion geometry")
    configs, sorts, fast, masks, fused, bound, skips = {}, [], [], [], [], [], []
    for line in lines:
        require(not any(tag in line for tag in ("[URMA_POLL_ERROR]", "[URMA_NATIVE_READ_QUEUE",
                                                 "[URMA_NATIVE_READ_SETTLE]", "[URMA_POLL_TOTAL]")),
                "use a clean timing run, separate from diagnostics")
        if "[URMA_POLL_CONFIG]" in line:
            add_poller(configs, line, shards)
        if "[URMA_NATIVE_BOUND_PLAN]" in line:
            bound.append(fields(line, "[URMA_NATIVE_BOUND_PLAN]"))
        if "[URMA_NATIVE_ROW_MASK]" in line:
            masks.append(fields(line, "[URMA_NATIVE_ROW_MASK]"))
        if "[URMA_NATIVE_READ_FUSED_SKIP]" in line:
            skips.append(fields(line, "[URMA_NATIVE_READ_FUSED_SKIP]"))
        if "[URMA_NATIVE_READ_FUSED_PLAN]" in line:
            fused.append(fields(line, "[URMA_NATIVE_READ_FUSED_PLAN]"))
        if "[URMA_NATIVE_FAST_ROWS]" in line:
            fast.append(fields(line, "[URMA_NATIVE_FAST_ROWS]"))
        if "[URMA_NATIVE_ROW_SORT]" in line:
            sorts.append(fields(line, "[URMA_NATIVE_ROW_SORT]"))
    geometry = poll_geometry(result, configs, shards)
    policy = issuer_policy(result, configs.values(), required=True)
    n = cfg["requests"] * cfg["rows"]
    automatic = settings.get("FUSED_PLAN",0)==2
    if automatic:
        require(0 < len(skips)+len(fused) and len(skips)<=1 and len(fused)<=1, "missing adaptive plan evidence")
        if skips:
            m = skips[0]
            require(m["pid"]==policy["issuer_pid"] and m["selected"] in (0,1) and m["c4"]==0
                    and 1<=m["rows"]<=n, "bad fallback evidence")
    else:
        require(not skips and len(fused)==settings.get("FUSED_PLAN",0), "wrong fused plan marker")
    require(len(masks) == settings.get("ROW_MASK",0),
            "missing or unexpected active BW19 implementation")
    require(len(bound) == settings.get("BOUND_PLAN",0), "missing or unexpected bound lookup")
    if bound:
        m = bound[0]
        require(m["pid"] == policy["issuer_pid"] and 1 <= m["keys"] <= m["ranges"] <= n,
                "wrong bound lookup evidence")
    if masks:
        m = masks[0]
        require(m["pid"] == policy["issuer_pid"] and m["stride"] == 584 and m["pieces"] == n
                and 1 <= m["keys"] <= 64 and 1 <= m["ranges"] <= n, "wrong row mask evidence")
    if fused:
        m = fused[0]
        require(m["pid"] == policy["issuer_pid"] and m["active"] == 1 and 1 <= m["rows"] <= n
                and m["rails"] == cfg["exact_rails"] and 1 <= m["checks"] <= m["rows"]
                and 1 <= m["rails"] <= m["pieces"] <= m["rows"], "wrong fused READ evidence")
    require(len(sorts) == (0 if masks else settings["ROW_SORT"]), "missing or unexpected first joined-row sort on D")
    require(len(fast) == settings.get("FAST_ROWS", 0), "missing or unexpected fast indexed rows on D")
    if fast:
        marker = fast[0]
        require(marker["pid"] == policy["issuer_pid"] and marker["indexed"] == 1 and marker["joined"] in (0,1)
                and 1 <= marker["keys"] <= marker["ranges"] <= 10000,
                "fast indexed rows were not active on D")
    if sorts:
        marker = sorts[0]
        require(marker["pid"] == policy["issuer_pid"] and marker["stride"] == C4_STRIDES.get(cfg["layout"])
                and marker["pieces"] == cfg["requests"] * cfg["rows"] and 1 <= marker["keys"] <= 4096,
                "wrong D process, row stride, request size or key count")
    return dict(**geometry, **policy, first_mask=masks[0] if masks else None, first_bound=bound[0] if bound else None,
                first_fused=fused[0] if fused else None, first_skip=skips[0] if skips else None, first_fast_rows=fast[0] if fast else None, first_row_sort=sorts[0] if sorts else None,
                poll_cpus=[configs[k]["cpu"] for k in sorted(configs)])


def analyze(results, factor, floor, issuer_logs=None):
    require((factor in VERIFIED and issuer_logs is not None and len(issuer_logs) == len(results))
            or (factor not in VERIFIED and issuer_logs is None),
            "for BW16 factors supply one D startup log per trial in the same order")
    evidence = []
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
        if factor in VERIFIED:
            require(factor in settings, "old capture lacks the BW16 treatment")
        if factor == "ROW_PAIRS":
            fixed_cfg.pop("memory_floor", None)
        if factor == "LAYOUT":
            value = fixed_cfg.pop("layout")
            fixed_cfg.pop("memory_floor", None)
        else:
            value = fixed_cfg.pop("chain") if factor == "CHAIN" else settings.pop(factor)
        require(values.setdefault(arm, value) == value, "changed treatment within arm")
        active(r, factor, value)
        if issuer_logs is not None:
            observed = timing_issuer(r, issuer_logs[i])
            require(reference.setdefault("cpu", observed["poll_cpus"]) == observed["poll_cpus"],
                    "poller placement changed between runs")
            evidence.append(observed)
        if factor in BW19_FACTORS:
            require(cfg.get("limit", 1) == 1 and all(w.get("process_cpu_ns",0)>0 for w in r["samples"]),
                    "need per-window CPU accounting and one READ per batch")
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
    if factor in BW19_FACTORS:
        require(values == {"A":0,"B":1} or (factor=="FUSED_PLAN" and values=={"A":0,"B":2}), "BW19 expects disabled/enabled in ABBA order")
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
    extra = {}
    if factor in BW19_FACTORS:
        extra["workload"] = {k:cfg[k] for k in ("requests","pages","rows","pattern","windows","cycle_windows",
                                               "seed","mode","layout","exact_rails","chain","depth")}
        for arm,runs in groups.items():
            data[arm]["D_cpu_ns_per_row"] = [sum(w["process_cpu_ns"] for w in r["samples"]) * 584 /
                                              sum(w["logical_bytes"] for w in r["samples"]) for r,_ in runs]
            data[arm]["duty"] = [r["elapsed_ns"] / (r["clock"]["end_monotonic_ns"]-r["clock"]["begin_monotonic_ns"])
                                 for r,_ in runs]
    return dict(**extra, factor=factor, settings=values, trace_sha256=results[0]["trace_sha256"], blocks=pairs,
                median_block_ratios={k:median(v[k] for v in pairs) for k in pairs[0]},
                tail_floor=floor, arms=data, **({"issuers": evidence} if evidence else {}))


def hashed_lines(path, digest):
    with path.open("rb") as stream:
        for line in stream:
            digest.update(line)
            yield line.decode(errors="replace")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--factor", required=True, choices=[*VERIFIED,"JFC_SHARDS","CQE_RUNS","URMA_POLL_BATCH","URMA_POLL_SPIN","PIPELINE_PINNED","PIPELINE_SPIN_US","ROW_PAIRS","LAYOUT","SERIAL_MAX_PIECES","SQ_WR_LIMIT","SQ_PIPELINE","JETTIES","SUBMITTERS","CHAIN","WR_TEMPLATE","ISSUER_LIMIT","BATCH_METRICS","LAZY_WAKE","REAP_BURST","WR_BUDGET"])
    p.add_argument("runs", nargs="+", type=Path)
    p.add_argument("--issuer-logs", nargs="+", type=Path, help="after RUNs, same order, one isolated D log per RUN")
    args = p.parse_args()
    logs = None
    if args.issuer_logs:
        require(len({path.resolve() for path in args.issuer_logs}) == len(args.issuer_logs), "reused issuer log")
        hashes = [sha256() for _ in args.issuer_logs]
        logs = [hashed_lines(path, digest) for path, digest in zip(args.issuer_logs, hashes)]
    runs, inputs = [], []
    for path in args.runs:
        payload = path.read_bytes()
        runs.append(json.loads(payload))
        inputs.append(sha256(payload).hexdigest())
    result = analyze(runs, args.factor, 1000, logs)
    if logs:
        result["issuer_log_sha256"] = [digest.hexdigest() for digest in hashes]
    result["input_sha256"] = inputs
    print(json.dumps(result,separators=(",",":")))
