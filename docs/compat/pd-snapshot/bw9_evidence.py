"""Revalidate endpoint pairs, separate issuer wall time, active union and aligned batch tails."""
import argparse
import json
import os
from pathlib import Path

from bw5_native import check
from bw6_evidence import collect
from bw9_matrix import totals
from bw9_sync import aligned_windows, quantiles


def summarize(raw, folder):
    cfg, agg = raw["config"],raw["aggregate"]
    check(cfg["tool"] == "sparse", "stock perftest lacks paired byte verification")
    side = "A" if cfg["op"] == "read" else "B"
    issuer = raw[side]
    global_shape = totals(cfg)
    flows = issuer["results"]
    first = min(r["begin_monotonic_ns"] for r in flows)
    end = max(r["end_monotonic_ns"] for r in flows)
    wall = end-first
    payload = global_shape["bytes_per_epoch"]*cfg["steps"]
    check(wall == agg["series_ns"] and payload == agg["totals"]["useful_bytes"]
          and len(flows) == global_shape["contexts"] and payload/wall == agg["series_GBps"],
          "wrong accounting basis")
    t = agg["totals"]
    common = aligned_windows(folder,cfg,len(flows),cfg.get("bw9_sync",False))
    check(bool(common) == bool(cfg.get("bw9_sync")), "unplanned alignment")
    stream = cfg.get("stream",False)
    latency = common["batch_ns"] if common else None
    if not stream and len(flows) == 1:
        latency = quantiles(issuer["streams"][0]["elapsed_ns"])
    if latency:
        latency.update(n=cfg["steps"],p99_is_max_rank=cfg["steps"] < 100)
        if cfg["steps"] < 100:
            latency["p99"] = None
    series = dict(useful_bytes=payload,wall_ns=wall,GBps=payload/wall,Mrows_s=payload*1000/(wall*cfg["bytes"]),
                  Mwr_s=t["wrs"]*1000/wall, cpu_ns_row=t["issuer_cpu_ns"]*cfg["bytes"]/payload,
                  cpu_ns_wr=t["issuer_cpu_ns"]/t["wrs"],active_union_GBps=payload/agg["active_union_ns"],
                  verified_GBps=agg["verified_GBps"],sum_individual_GBps_diagnostic=sum(agg["per_stream_series_GBps"]),
                  cqes=sum(r["cqes"] for r in flows), duty=agg["duty"],
                  common_active_fraction=agg["all_active_series_fraction"])
    for field in ("empty_poll_fraction","lane_overlap_fraction","global_lane_fraction","global_issuer_fraction",
                  "min_crossing_fraction","slot_stalls","logical_chains","inferred_wrs","wrs_per_cr",
                  "submit_calls","timed_template_doorbells","wrs_per_doorbell"):
        if field in agg:
            series[field] = agg[field]
    series["cpu_scope"] = "issuer_dispatch_only"
    if all("send_jfc_owner" in r for r in flows):
        productive = t["polls"] - t["empty_polls"]
        check(productive > 0, "no productive send JFC poll")
        series.update(active_send_jfc=sum(len(set(r["send_jfc_owner"])) for r in flows),
                      cqes_per_poll=series["cqes"]/t["polls"],
                      cqes_per_nonempty_poll=series["cqes"]/productive,
                      polls_per_wr=t["polls"]/t["wrs"])
    if cfg.get("plan_banks", 1) > 1:
        series["address_stream"] = "repeat_bank" if cfg.get("repeat_bank") else "rotating_banks"
    if cfg.get("refill_posts"):
        series["refill_limit_hits"] = sum(r["refill_limit_hits"] for r in flows)
        series["peak_turn_posts"] = max(r["peak_turn_posts"] for r in flows)
    if cfg.get("pack_rows"):
        flow, = flows
        series.update(cpu_scope="issuer_including_pack", pack_rows=cfg["pack_rows"],
                      pack_ns=flow["pack_ns"], pack_cpu_ns=flow["pack_cpu_ns"], pack_bytes=flow["pack_bytes"],
                      transport_ns=flow["transport_ns"], transport_only_GBps=payload / flow["transport_ns"])
    if cfg.get("queue_stats"):
        lanes = [s for flow in flows for s in flow["sq_timing"]]
        lane_time = sum(s["active_ns"] for s in lanes)
        pending = sum(s["pending_wr_ns"] for s in lanes)
        series["sq"] = dict(mean_unretired_wr_wall=pending / wall,
                            mean_unretired_wr_per_active_sq=pending / lane_time,
                            budget_fill_wall=pending / (wall * global_shape["depth"]),
                            initial_post_fraction=sum(s["initial_post_ns"] for s in lanes) / lane_time,
                            starved_active_fraction=sum(s["starved_ns"] for s in lanes) / lane_time,
                            max_starved_ns=max(s["max_starved_ns"] for s in lanes),
                            max_group_skew_ns=max(s["max_group_skew_ns"] for s in lanes),
                            group_tails=sum(s["group_tails"] for s in lanes))
    cpu = issuer.get("execution",{}).get("joint_process_cpu_ns")
    if cpu is None and all("process_cpu_ns" in r for r in flows):
        cpu = sum(r["process_cpu_ns"] for r in flows)
    if cpu is not None:
        series.update(process_cpu_ns=cpu,process_cpu_ns_per_row=cpu*cfg["bytes"]/payload,
                      process_cpu_cores=cpu/wall)
    if common:
        common.pop("batch_ns")
    endpoints = {}
    for key in ("A","B"):
        ep = raw[key]
        items = []
        for result, source in zip(ep["results"],ep["streams"],strict=True):
            item = {k:result[k] for k in ("actual_priority","resources","memory","peak","lane_posts","lane_wrs","active_ports",
                    "enabled_ports","jfs_depth","jfc_depth","crossings","slot_stalls","cqes","submit_calls",
                    "shared_jfc","send_jfc_owner","lane_turns","polls","empty_polls","issuer_cpu_ns_list",
                    "completed","wrs","posts","useful_bytes","series_ns","all_lanes_ns","process_cpu_ns",
                    "progress","linear_cq","milestones","begin_monotonic_ns","end_monotonic_ns","wqe_stats","encode_ns","postflight_steps","postflight_verify_ns","lane_cqes","inferred_wrs","sq_timing","bank_validation_steps",
                    "peak_turn_posts","refill_limit_hits") if k in result}
            item["log_sha256"] = source["log_sha256"]
            if key == side:
                item.update(begin_ns=result["begin_monotonic_ns"]-first,end_ns=result["end_monotonic_ns"]-first,
                            sample=source["sample"])
            items.append(item)
        endpoints[key] = {k:ep[k] for k in ("summary_sha256","binary_sha256","private_build","execution") if k in ep}
        endpoints[key]["streams"] = items
    return dict(config=cfg,shape_sha256=raw["shape_sha256"],issuer=side,global_shape=global_shape,
                coverage=raw["coverage"],series=series,totals=t,batch_ns=latency,alignment=common,**endpoints)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for side in ("a","b"):
        p.add_argument("--"+side+"-root", required=True, type=Path)
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("--trials", required=True, type=int, nargs="+")
    p.add_argument("--require-sustained",action="store_true")
    p.add_argument("--min-ms",type=int,default=1000)
    p.add_argument("--min-share",type=float,default=.8)
    args=p.parse_args()
    check(0 < args.min_ms and 0 < args.min_share <= 1 and len(set(args.trials)) == len(args.trials) <= 5000,
          "bad threshold or trial list")
    failed=[]
    with args.out.open("x") as out:
        for trial in args.trials:
            a,b=args.a_root/f"t{trial}-A",args.b_root/f"t{trial}-B"
            try:
                raw=collect(a,b,args.min_ms,args.min_share)
                check(raw["config"]["trial"]==trial, "trial number mismatch")
                row=summarize(raw,a if raw["A"]["issuer"] else b)
                if args.require_sustained and not row["coverage"]["sustained"]:
                    failed.append(trial)
            except (ValueError, OSError, KeyError, TypeError, IndexError, ZeroDivisionError) as err:
                failed.append(trial)
                row=dict(trial=trial,error=type(err).__name__)
                print(f"invalid trial {trial}: {err}")
            print(json.dumps(row,allow_nan=False,separators=(",",":")),file=out,flush=True)
    check(not failed,f"invalid or insufficient load: {failed}")


if __name__ == "__main__":
    os.umask(0o077)
    main()
