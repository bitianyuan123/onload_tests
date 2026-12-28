"""Compare one change on verified BW7 replay pairs. Run on the issuer host's monotonic time axis."""
import argparse
import json
import os
from pathlib import Path
from statistics import median

from bw5_native import check
from bw6_evidence import collect

FACTORS = ("stream","issuers","dispatch","source_stride","source_slots","source_huge_mib",
           "dest_huge_mib","depth","chain","poll","lock_free","backoff","group")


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
                if factor == ("source_huge_mib" if side == "B" else "dest_huge_mib"):
                    check(fixed.setdefault((arm,side),backing) == backing, "backing changed within arm")
                    backing = None
                queues = (result.get("jfs_depth"),result.get("jfc_depth"))
                caps.append((result["actual_priority"],result["active_ports"],result["enabled_ports"],backing,queues))
            actual[side] = peer["binary_sha256"], caps
        check(fixed.setdefault("capture",(cfg,actual)) == (cfg,actual), "different build, workload, or endpoint")
        agg = row["aggregate"]
        if i%4 == 0:
            samples = {"A":[],"B":[]}
        samples[arm].append(dict(trial=trial,GBps=agg["series_GBps"],cpu_ns_wr=agg["cpu_ns_per_wr"],
                                 wr_mps=agg["series_million_wrs_per_second"],duty=agg["duty"],
                                 lane_fraction=agg["lane_overlap_fraction"],crossings=agg.get("min_crossing_fraction")))
        if i%4 == 3:
            ratios = {key:sum(s[key] for s in samples["B"])/sum(s[key] for s in samples["A"])
                      for key in ("GBps","cpu_ns_wr","wr_mps")}
            pairs.append(dict(samples=samples,ratios=ratios))
    check(settings["A"] != settings["B"], "unchanged treatment")
    if factor in ("source_huge_mib","dest_huge_mib"):
        side = "B" if factor == "source_huge_mib" else "A"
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
