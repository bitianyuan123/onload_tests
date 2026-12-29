"""Rebuild campaign results from both native logs, independent of field summaries."""
from collections import defaultdict
import json
from statistics import median

import bw6_evidence
import bw9_evidence
import bw14_memory
import bw18_pool
from bw5_native import check


def endpoint(ep, config, side, workers, base):
    ex = ep["execution"]
    check(ex["process_model"] == workers, "wrong process model")
    huge = config["source_huge_mib" if side == "B" else "dest_huge_mib"]
    placement = []
    for stream in ep["streams"]:
        m = stream["memory"]
        loc = m["placement"]
        check(m["buffer_bytes"] == 1 << 30 and loc["mode"] == "bind"
              and loc["target_node"] == loc["observed_node"] >= 0 and loc["query_errno"] == 0,
              "wrong registration or placement")
        check(loc["page_bytes"] == base and m["numa_stride"] == (huge << 20 or base)
              and m["numa_samples"] * m["numa_stride"] == m["buffer_bytes"], "incomplete NUMA sample")
        check(m["kernel_kib"] * 1024 == m["numa_stride"] and bool(m["hugetlb"]) == bool(huge)
              and not m["vma_anon_huge_kib"], "wrong VMA backing")
        if huge:
            check(m["hugetlb_kib"] * 1024 >= m["buffer_bytes"], "unpopulated HugeTLB mapping")
            if huge >= 512:
                check(m["aligned_1g" if huge == 1024 else "aligned_512m"] == 1, "unaligned large MR")
        else:
            check(not m["hugetlb_kib"] and m["thp_policy"] == 1, "base requires THP off")
        placement.append(dict(node=loc["observed_node"], cpus=loc["cpus"], page=m["kernel_kib"],
                              pages=m["plan_pages"], samples=m["numa_samples"],
                              aligned_1g=m["aligned_1g"],aligned_512m=m["aligned_512m"]))
    return dict(placement=placement, groups=ex["device_groups"], model=workers, binary=ep["binary_sha256"],
                summary=ep["summary_sha256"])


def counters(doc, summary):
    check(doc["result_sha256"] == summary, "collector belongs to another run")
    u = doc["counters"]["ummu"]
    check(u["status"] == "ok" and len(u["eligible"]) >= 3, "need >=3 valid UMMU windows on each endpoint")
    events = u["eligible_raw"]
    ids = {e.split("/")[0] for e in events}
    check(ids and all(len(events.get(f"{p}/{event}/", [])) == len(u["eligible"])
                      for p in ids for event in ("tbu_tlb_cache_hit_rate","tbu_ptw_latency")),
          "incomplete PMCG hit or PTW evidence")
    check(any(x is not None for x in u["median_pct"].values()), "all PMCG hit ratios are ambiguous")
    return dict(eligible=u["eligible"], median_pct=u["median_pct"], zero_ambiguous=u["zero_ambiguous"],
                raw=events, idle_raw=u["idle_raw"], cpu=doc["counters"]["cpu"], capture=doc["capture_sha256"])


def controls(rows, phase):
    seen = {}
    for r in rows:
        for s in "AB":
            ep = r[s]
            for k in ("groups","binary"):
                check(seen.setdefault((s,k),ep[k]) == ep[k], f"{s} changed {k}")
            for i,p in enumerate(ep["placement"]):
                for k in ("node","cpus"):
                    axis = {"source-far":("B","node"),"dest-far":("A","node"),"issuer-far":("A","cpus")}
                    if phase == "numa" and (s,k) == axis.get(r["place"]):
                        home = seen[s,i,k,0]
                        check(p[k] != home and (k != "cpus" or set(home).isdisjoint(p[k])),
                              "NUMA control did not move")
                        key = (s,i,k,1)
                    else:
                        key = (s,i,k,0)
                    if k == "cpus":
                        # Core order is a prefix when the issuer count changes.
                        for j,c in enumerate(p[k]):
                            check(seen.setdefault((*key,j),c) == c, "unplanned CPU drift")
                        if key not in seen or len(p[k]) > len(seen[key]):
                            seen[key] = p[k]
                    else:
                        check(seen.setdefault(key,p[k]) == p[k], "unplanned NUMA drift")
            if "pmu" in ep:
                ids = sorted(ep["pmu"]["raw"])
                check(seen.setdefault((s,"events"),ids) == ids, "PMCG set changed")


def trial(a, t):
    folders = [root/f"t{t.trial}-{s}" for root,s in zip((a.a_root,a.b_root),"AB")]
    raw = bw6_evidence.collect(*folders,3000,.8)
    check(raw["config"] == t.config(a.priority), "configuration differs from scheduled trial")
    result = bw9_evidence.summarize(raw,folders[0])
    cfg = result["config"]
    record = dict(trial=t.trial, arm=t.arm, place=t.placement, shape=result["shape_sha256"],
                  seed=cfg["source_seed"], coverage=result["coverage"], series=result["series"],
                  batch_ns=result["batch_ns"])
    for s in "AB":
        record[s] = endpoint(result[s],cfg,s,t.args(s).workers,4096 if a.site=="electric" else 65536)
    if t.phase == "cross19":
        record["streams"] = [dict(GBps=x["useful_bytes"]/x["series_ns"], begin_ns=x["begin_ns"],
                                  end_ns=x["end_ns"], polls_wr=x["polls"]/x["wrs"],
                                  empty_poll_fraction=x["empty_polls"]/x["polls"],
                                  CPU_ns_wr=sum(x["issuer_cpu_ns_list"])/x["wrs"])
                             for x in result["A"]["streams"]]
    if t.phase == "map":
        for d,s in zip(folders,"AB"):
            mapping = json.loads(d.with_suffix(".map.json").read_bytes())
            info = bw18_pool.mapping_info(mapping, 1<<30, record[s]["placement"][0], 1,
                                          "local" if s=="A" else "remote")
            record[s]["mapping"] = info
            check(info["leaf_verified"] or info["evidence"]=="shared_context_token",
                  f"{s} mapping evidence partial: "+info["evidence"])
        record["coverage"].update(sustained=False,scope="registration_trace")
    if cfg.get("progress"):
        check(a.skew_ms is not None, "supply measured cross-host clock uncertainty")
        captures = [json.loads(d.with_suffix(".cap").read_bytes()) for d in folders]
        paired = bw14_memory.pair(*captures,a.skew_ms)
        check(paired["shape_sha256"] == record["shape"] and paired["trial"] == t.trial,
              "PMCG run does not match raw trial")
        for s in "AB":
            record[s]["pmu"] = counters(paired["endpoints"][s],record[s]["summary"])
    return record


def summarize(rows, phase):
    summary = {}
    for arm in sorted({r["arm"] for r in rows}):
        group = [r for r in rows if r["arm"] == arm]
        gb = [r["series"]["GBps"] for r in group]
        summary[arm] = dict(n=len(gb), passed=sum(r["coverage"]["sustained"] for r in group),
                            median=median(gb), low=min(gb), high=max(gb),
                            cpu_ns_wr=median(r["series"]["cpu_ns_wr"] for r in group))
    out = dict(arms=summary)
    if phase == "confirm":
        by_seed = defaultdict(dict)
        for r in rows:
            by_seed[r["seed"]][r["arm"].split("-")[-1]] = r["series"]["GBps"]
        check(len(by_seed) == 3 and all(set(v)=={"chosen","credits","cpu"} for v in by_seed.values()),
              "missing holdout or challenger")
        ratios = {k:[v[k]/v["chosen"] for v in by_seed.values()] for k in ("credits","cpu")}
        gb = [v["chosen"] for v in by_seed.values()]
        qualified = all(r["coverage"]["sustained"] for r in rows)
        stable = max(gb) / min(gb) <= 1.10
        out.update(challenger_over_chosen=ratios, qualified=qualified, chosen_stable=stable,
                   local_plateau=qualified and stable and max(map(max,ratios.values())) <= 1.05)
    if phase in ("pages","numa","order","drift","churn") and len(rows)>1:
        check(len(rows)%4==0, "missing ABBA trial")
        out["abba"] = []
        for i in range(0,len(rows),4):
            x,y,z,w = rows[i:i+4]
            check(x["arm"] == w["arm"] != y["arm"] == z["arm"],"broken ABBA")
            out["abba"].append(dict(a=x["arm"],b=y["arm"], first=x["trial"],
                **{k:(y["series"][k]+z["series"][k])/(x["series"][k]+w["series"][k])
                   for k in ("GBps","cpu_ns_wr")}))
    return out


def campaign(a, trials):
    rows, errors = [], []
    report = dict(site=a.site, phase=a.phase, paths=a.paths, size=a.size, seed=a.seed, priority=a.priority,
                  first=a.first, pick=a.pick, expected=len(trials), rows=rows, errors=errors)
    for t in trials:
        try:
            rows.append(trial(a,t))
        except (OSError, ValueError, KeyError, TypeError, IndexError, ArithmeticError, RuntimeError) as exc:
            errors.append(dict(trial=t.trial,arm=t.arm,reason=type(exc).__name__ if isinstance(exc,OSError) else str(exc)[:160]))
    if rows and not errors:
        try:
            controls(rows,a.phase)
            report.update(summarize(rows,a.phase))
        except (ValueError,KeyError,TypeError,IndexError,ArithmeticError) as exc:
            errors.append(dict(reason=str(exc)[:160]))
    report["complete"] = bool(rows) and not errors
    return report
