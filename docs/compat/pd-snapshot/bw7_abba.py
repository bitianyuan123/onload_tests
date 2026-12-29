"""Compare one change on verified BW7 replay pairs. Run on the issuer host's monotonic time axis."""
import argparse
import json
import os
from pathlib import Path
from statistics import median

from bw5_native import check, thp_coverage
from bw6_evidence import collect

FACTORS = ("page_count","page_order","exclusive_read","linear_cq","ordered_each","sq_reuse","private_provider","jfr","jfs_sge","issuer_processes","shared_jfc","plan_banks","source_offset","repeat_bank","refill_posts","pack_rows","post_width","schedule","jettys","jfs","jfc","source_order","source_node","dest_node","stream","issuers","dispatch","source_stride","source_slots","source_huge_mib",
           "dest_huge_mib","source_thp","dest_thp","depth","chain","poll","lock_free","backoff","group","wqe_replay","order_group","cqe_group","notification","db_group")


def analyze(rows, factor):
    check(factor in FACTORS and len(rows) >= 8 and len(rows)%4 == 0, "need at least two ABBA blocks")
    fixed, settings, trials, pairs = {}, {}, [], []
    end = -1
    for i, row in enumerate(rows):
        cfg = dict(row["config"])
        check(cfg.get("memory") and cfg["replay"] and row["coverage"]["sustained"], "unqualified fixed plan")
        trial = cfg.pop("trial")
        check(trial not in trials, "repeated trial")
        trials.append(trial)
        arm = "ABBA"[i%4]
        node_side = {"source_node":"B","dest_node":"A"}.get(factor)
        if factor == "issuer_processes":
            check(cfg["op"] == "read" and len(cfg["paths"].split(",")) > 1, "need several issuer contexts")
            value = row["A"]["execution"]["process_model"]
        elif factor == "exclusive_read":
            check(cfg["op"]=="read" and cfg["stream"] and cfg.get("schedule","base")=="base"
                  and not cfg.get("progress") and not cfg.get("linear_cq"), "need a plain READ ring")
            value = cfg.pop("exclusive",False)
            for key,default in (("private_provider",False),("wqe_replay",False),("order_group",0),
                                ("cqe_group",0),("db_group",1)):
                check(cfg.pop(key,default)==default, "changed exclusive feature")
        elif factor in ("linear_cq","ordered_each"):
            check(cfg.get("exclusive") and not cfg.get("cqe_group") and not cfg.get("progress")
                  and not cfg.get("queue_stats") and cfg.get("schedule","base") == "base",
                  "need non-instrumented ring with every WR signaled")
            if factor == "linear_cq":
                check(cfg["order_group"], "need an ordered control")
                value = cfg.pop("linear_cq",False)
            else:
                value = cfg.pop("order_group")
        elif factor == "sq_reuse":
            check(cfg["op"] == "read" and cfg.get("exclusive") and cfg.get("wqe_replay")
                  and cfg.get("private_provider") and cfg.get("cqe_group") and not cfg.get("order_group"),
                  "SQ reuse comparison requires matched, tail-only pre-encoded READs")
            mode = cfg.pop("sq_reuse",None)
            check(mode in (None,"tail","static"), "unknown SQ reuse policy")
            value = {None:"encoded","tail":"resident","static":"static"}[mode]
        elif factor == "private_provider":
            check(cfg["op"] == "read" and cfg.get("exclusive") and not cfg.get("wqe_replay"),
                  "use non-template exclusive READ for the provider comparison")
            value = cfg.pop(factor)
        elif node_side:
            check(cfg.get("placement") == "bind", "NUMA controls require verified binding on both hosts")
            value = [r["memory"]["placement"]["observed_node"] for r in row[node_side]["results"]]
        elif factor in ("page_count","page_order"):
            check(cfg["op"] == "read" and cfg["pattern"] == "strided" and cfg["group"] == 1
                  and cfg["source_stride"] == 1024 and cfg.get("page_count"), "require fixed-width page plan")
            value = cfg.pop(factor)
        elif factor == "source_order":
            check(cfg["op"] == "read" and cfg["pattern"] == "strided" and cfg["source_seed"],
                  "compare the same seeded READ set")
            value = cfg.pop(factor, "input")
        elif factor in ("plan_banks","source_offset","repeat_bank","refill_posts"):
            check(cfg["op"] == "read", "expected sparse READ")
            value = cfg.pop(factor, 1 if factor == "plan_banks" else 0)
        elif factor == "shared_jfc":
            check(cfg.get("schedule") in ("pull", "aiv") and not cfg.get("queue_stats"), "need scheduled READ without timing")
            value = cfg.pop(factor, False)
        elif factor == "pack_rows":
            check(cfg["op"] == "write" and cfg["group"] == 1 and not cfg.get("stream"), "need batch WRITE, one SGE")
            value = cfg.pop("pack_rows", 0)
        elif factor == "post_width":
            check(cfg["order_group"] and not cfg["cqe_group"], "need ordered all-CQE control")
            value = cfg.pop("chain")
            cfg["checkpoint_wr"] = cfg.pop("order_group") * value
        elif factor == "schedule":
            value = cfg.pop("schedule", "base")
            check(cfg.get("exclusive"), "schedule comparison needs identical exclusive controls")
            check(not cfg.pop("queue_stats", False), "timing is diagnostic only")
        elif factor == "notification":
            order, tail = cfg.pop("order_group"), cfg.pop("cqe_group")
            check(bool(order) != bool(tail), "compare ordered all-signaled to ordered tail")
            cfg["ordered_chains"] = order or tail
            value = "tail" if tail else "each"
        else:
            value = cfg.pop(factor)
        check(settings.setdefault(arm,value) == value, "changed treatment")
        clocks = row["A" if cfg["op"] == "read" else "B"]["results"]
        check(min(r["begin_monotonic_ns"] for r in clocks) > end, "overlapping or out-of-order trials")
        end = max(r["end_monotonic_ns"] for r in clocks)
        actual = {}
        for side in ("A","B"):
            peer = row[side]
            caps = []
            for result in peer["results"]:
                mem = result["memory"]
                backing = (mem["kernel_kib"],mem["mmu_kib"],mem["hugetlb"],mem["vma_anon_huge_kib"] > 0)
                if "thp_coverage" in mem or factor in ("source_thp","dest_thp"):
                    actual_cover = thp_coverage(mem)
                    check(mem.get("thp_coverage") == actual_cover, "VMA coverage changed")
                    if factor in ("source_thp","dest_thp","source_huge_mib","dest_huge_mib","page_count","page_order"):
                        check(actual_cover in ("none","full","hugetlb"), "partial or unknown THP backing is diagnostic only")
                if factor in (("source_huge_mib", "source_thp") if side == "B" else ("dest_huge_mib", "dest_thp")):
                    check(fixed.setdefault(("registered",side),mem.get("buffer_bytes")) == mem.get("buffer_bytes"),
                          "registered bytes changed with page backing")
                    if factor.endswith("_thp"):
                        check(value in ("on","off") and mem["thp_policy"] == (2 if value=="on" else 1)
                              and mem["thp_coverage"] == ("full" if value=="on" else "none"),
                              "THP change not observed")
                    check(fixed.setdefault((arm,side),backing) == backing, "backing changed within arm")
                    backing = None
                queues = (result.get("jfs_depth"),result.get("jfc_depth"))
                if factor in ("jfs", "jfc") and peer["issuer"]:
                    index = int(factor == "jfc")
                    check(queues[index] == value, "provider rounded the requested queue depth")
                    queues = queues[1-index]
                locality = None
                if cfg.get("placement") in ("bind","first-touch"):
                    place = mem["placement"]
                    check(place["mode"] == cfg["placement"], "inconsistent placement")
                    if place["mode"] == "bind":
                        check(place["target_node"] == place["observed_node"] >= 0 and not place["query_errno"],
                              "unverified NUMA placement")
                    cpus = place["cpus"]
                    if factor == "issuers":
                        check(fixed.setdefault((arm,side,len(caps)),cpus) == cpus, "issuer CPUs changed within arm")
                        cpus = cpus[:1]
                    locality = (cpus, None if node_side == side else place["observed_node"], place["query_errno"])
                resources = dict(result.get("resources", {}))
                if "jfs_sge" in cfg or factor == "jfs_sge":
                    check(resources, "missing queue resource readback")
                if resources and factor in ("jfr","jfs_sge","jfs","jfc","lock_free"):
                    actual_key = "max_sge" if factor == "jfs_sge" else factor
                    check(resources.pop(actual_key) == value, "unconfirmed resource change")
                caps.append((resources,result["actual_priority"],result["active_ports"],result["enabled_ports"],backing,queues,locality))
            check(not cfg.get("private_provider") or side != "A" or peer.get("private_build"),
                  "private provider not identified")
            execution = peer.get("execution", {})
            model = None if side == "A" and factor == "issuer_processes" else execution.get("process_model")
            build = peer.get("private_build")
            if factor == "private_provider" and side == "A":
                check(bool(build) == value and fixed.setdefault(("provider",arm),build) == build,
                      "missing, changed or unexpected provider build")
                build = None
            actual[side] = (peer["binary_sha256"], caps, build, model,
                            execution.get("device_groups"), execution.get("local_contexts"))
        check(fixed.setdefault("capture",(cfg,actual)) == (cfg,actual), "different build, workload, or endpoint")
        agg = row["aggregate"]
        if i%4 == 0:
            samples = {"A":[],"B":[]}
        samples[arm].append(dict(trial=trial,GBps=agg["series_GBps"],cpu_ns_wr=agg["cpu_ns_per_wr"],
                                 wr_mps=agg["series_million_wrs_per_second"],duty=agg["duty"],
                                 lane_fraction=agg["lane_overlap_fraction"],crossings=agg.get("min_crossing_fraction")))
        if cfg.get("exclusive"):
            samples[arm][-1].update(cr=agg["observed_cr"],inferred=agg["inferred_wrs"],
                                    doorbells=agg.get("timed_template_doorbells"))
        if i%4 == 3:
            ratios = {key:sum(s[key] for s in samples["B"])/sum(s[key] for s in samples["A"])
                      for key in ("GBps","cpu_ns_wr","wr_mps")}
            pairs.append(dict(samples=samples,ratios=ratios))
    check(settings["A"] != settings["B"], "unchanged treatment")
    if factor in ("source_huge_mib","dest_huge_mib","source_thp","dest_thp"):
        side = "B" if factor.startswith("source_") else "A"
        check(fixed[("A",side)] != fixed[("B",side)], "unchanged page backing")
    return dict(factor=factor,settings=settings,blocks=pairs,
                median_B_over_A={k:median(item["ratios"][k] for item in pairs) for k in ratios})


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--a-root", required=True, type=Path)
    p.add_argument("--b-root", required=True, type=Path)
    p.add_argument("--factor", choices=FACTORS, required=True)
    p.add_argument("--trials", nargs="+", type=int, required=True)
    p.add_argument("--min-ms", type=int, default=500)
    p.add_argument("--min-share", type=float, default=.8)
    args = p.parse_args()
    os.umask(0o077)
    check(args.min_ms > 0 and 0 < args.min_share <= 1, "thresholds")
    data = [collect(args.a_root/f"t{i}-A",args.b_root/f"t{i}-B",args.min_ms,args.min_share) for i in args.trials]
    check([r["config"]["trial"] for r in data] == args.trials, "trial directory mismatch")
    print(json.dumps(analyze(data,args.factor),separators=(",",":"),allow_nan=False))
