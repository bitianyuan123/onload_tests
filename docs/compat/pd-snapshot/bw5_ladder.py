"""Validate one matched raw URMA / prebound Client / Worker series without adding peer rates."""
import argparse
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

from bw5_native import combined, check, validate


def load_pair(a, b):
    left, right = (json.loads((d/"summary.json").read_text()) for d in (a, b))
    check(left["side"] == "A" and right["side"] == "B" and left["issuer"] != right["issuer"],
          "expect A and B, opposite issuer roles")
    check(left["status"] == right["status"] == "local_complete"
          and left["shape_sha256"] == right["shape_sha256"] and left["config"] == right["config"]
          and left["flows"] == right["flows"], "mismatched endpoint evidence")
    check(hashlib.sha256(json.dumps(left["config"], sort_keys=True).encode()).hexdigest() == left["shape_sha256"],
          "shape digest mismatch")
    args = SimpleNamespace(**left["config"])
    check(left["issuer"] == (args.op == "read"), "unexpected data direction")
    check(left["flows"] == len(args.paths.split(",")), "missing flows")
    for folder, report in ((a, left), (b, right)):
        args.side = report["side"]
        check(("private_build" in report) == (getattr(args, "private_provider", False) and report["issuer"]),
              "missing or unexpected private build record")
        if "private_build" in report:
            identity = report["private_build"]
            check(set(identity) == {"core_sha256", "stock_provider_sha256", "provider_sha256", "patch_sha256"}
                  and all(len(v) == 64 and all(c in "0123456789abcdef" for c in v) for v in identity.values()),
                  "incomplete private provider identity")
        records = [validate(args, (folder/f"local-{i}.log").read_text(errors="replace"), report["issuer"])
                   for i in range(report["flows"])]
        check(report["results"] == [r for r, _ in records], "summary changed after capture")
        if args.tool == "sparse" and report["issuer"]:
            check(report["aggregate"] == combined(records), "overlap summary mismatch")
    if args.tool == "sparse":
        check(all(x["actual_priority"] == y["actual_priority"] for x, y in zip(left["results"], right["results"])),
              "priority mismatch across endpoints")
        if getattr(args, "ds_jfs", False):
            check(all(x.get("resources") == y.get("resources") for x, y in zip(left["results"], right["results"])),
                  "different perftest frontends or DS queue readbacks")
        check((left if left["issuer"] else right)["aggregate"]["all_active_fraction"] > 0, "no overlap")
    return left if left["issuer"] else right


def layer(raw, result):
    from compare_bandwidth import replay_input, route_signature, summarize

    cfg, probe = result["config"], raw["config"]
    check(probe["tool"] == "sparse" and probe["op"] == cfg["transport"] == "read"
          and not probe["split"] and probe["group"] == 1 and probe["pattern"] == "sorted"
          and cfg["layout"] == "interleaved" and cfg["pattern"] == "scatter"
          and not result["client_settings"].get("C4_PLANES", 0), "use sorted linear BW4 READ")
    check((probe["rows"], probe["requests"], probe["pages"]) in ((256, 4, 128), (8192, 1, 2048))
          and probe["rows"] == cfg["requests"] * cfg["rows"] and probe["requests"] == cfg["requests"]
          and probe["pages"] == cfg["pages"] and probe["bytes"] == 584, "wrong working set")
    check(probe["steps"] == cfg["windows"] and probe["burst"] == cfg["burst"]
          and probe["chain"] == cfg["chain"] and probe["gap"] == cfg["gap"]
          and (not probe["gap"] or cfg["extra_pct"] == 50)
          and (cfg["cycle_windows"] == int(probe["reuse"])
               or (not probe["reuse"] and cfg["cycle_windows"] == cfg["windows"])), "unmatched trace or chain")
    check(raw["flows"] == result.get("processes", 1), "raw flow and D process counts differ")
    check(not (probe.get("source_huge_mib") or probe.get("dest_huge_mib")), "match host memory backing first")
    check(not probe["replay"] and probe["perf"] == "off", "replay or instrumented raw series")
    check(route_signature(result)[0] == 1, "one path per raw process required, use --rail-pair for DS scaling")
    check(not (probe["trace"] or probe["provider_perf"] or cfg["traced"] or cfg["plan_trace"]
               or result["client_settings"].get("PROFILE")), "keep instrumentation out of the performance ladder")
    report = summarize(result, {})
    replay_input(result)
    agg = raw["aggregate"]
    counts = agg["totals"]
    check(counts["useful_bytes"] == report["workload"]["batch_unique_bytes"]
          and all(counts[k] == result["totals"][k] for k in ("bytes", "wrs"))
          and result["totals"]["batches"] == cfg["windows"] * cfg["burst"] * raw["flows"],
          "different bytes, WR count or split calls")
    histogram = report["workload"]["sdk_process_ns"]
    busy = sum(histogram[1:])
    return dict(mode=cfg["mode"], raw_route=probe["route"], ds_exact_rails=cfg.get("exact_rails"),
                ds_sdk_union_fraction=report["sdk_union_fraction"], ds_tail_samples=report["tail_samples"],
                raw_windows_per_flow=probe["steps"], raw_per_flow_p99_is_max_rank=probe["steps"] < 100,
                ds_per_window_summed_rank_ns=report["per_window_summed_rank_ns"], raw_posts=counts["posts"], ds_posts=result["totals"]["posts"],
                raw_live_depth=probe["depth"], raw_jettys=probe["jettys"],
                ds_jettys=result["client_settings"].get("JETTIES"), ds_per_call_wr_budget=result["client_settings"].get("WR_BUDGET"),
                ds_effective_chain_sum=result["totals"].get("effective_chain_sum"),
                raw_per_flow_window_p99_ns=agg["window_p99_ns"], ds_call_p99_ns=report["call_ns"]["p99"],
                ds_all_process_window_p99_ns=report["workload"]["window_ns"]["p99"],
                raw_all_active_fraction=agg["all_active_fraction"], ds_all_active_fraction=histogram[-1]/busy,
                ds_busy_MWR_s=counts["wrs"]*1000/busy, ds_busy_useful_GB_s=counts["useful_bytes"]/busy,
                raw_busy_useful_GB_s=agg["useful_GBps"],
                raw_busy_MWR_s=agg["million_wrs_per_second"], ds_active_MWR_s=report["million_wrs_per_second"],
                raw_verified_useful_GB_s=agg["verified_GBps"], ds_timed_useful_GB_s=report["timed_series_useful_GBps"],
                ds_stalls_per_post=report["credit_stalls_per_post"], ds_issuer_ns_per_call=report["issuer_ns_per_call"],
                ds_client_queue_wait_ns_per_call=report["client_queue_wait_ns_per_call"],
                ds_sdk_ns_per_call=report["sdk_ns_per_call"], ds_trace_ns_per_call=report["issuer_trace_ns_per_call"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--a", type=Path, required=True)
    parser.add_argument("--b", type=Path, required=True)
    parser.add_argument("--ds", type=Path, nargs="+")
    opts = parser.parse_args()
    raw = load_pair(opts.a, opts.b)
    print(json.dumps({"shape": raw["config"], "reference": raw.get("aggregate", raw["results"])}))
    if opts.ds:
        results = [json.loads(f.read_text()) for f in opts.ds]
        if len(results) > 1:
            from compare_bandwidth import match_routes

            match_routes(results)
        for result in results:
            print(json.dumps(layer(raw, result)))
