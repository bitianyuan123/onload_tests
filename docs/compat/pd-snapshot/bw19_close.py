"""List missing BW19 treatments. Rebuild the raw plan and keep negative results visible."""
import argparse
import json
from pathlib import Path
import sys
from types import SimpleNamespace

from bw5_native import check
import bw19_rail as rail


def required(site):
    for size in ((584,656) if site=="optical" else (584,)):
        for phase in ("scan","observe","holdout"):
            yield f"raw/{size}/{phase}"
    if site=="optical":
        yield "raw/584/holdout-four"
        return
    for n in (4,80):
        yield f"grid/client/{n}"
    for mode in ("worker","client"):
        for shape in ("small","large"):
            for flag in (0,1):
                yield f"diag/{mode}/{shape}/{flag}"
    for factor in ("ROW_MASK","FUSED_PLAN","AUTO","BOUND_PLAN"):
        for shape in ("large","small" if factor=="ROW_MASK" else "capacity80"):
            yield f"pair/{factor}/{shape}"


def cross(site,d):
    check(site==d["site"] and d["complete"] and not d["errors"],"wrong site or incomplete raw campaign")
    a=SimpleNamespace(**(d|{"block":d["pick"]}))
    scheduled=list(rail.schedule(a))
    rows=d["rows"]
    check(len(scheduled)==len(rows)==d["expected"]>0,"wrong number of trials")
    for t,r in zip(scheduled,rows,strict=True):
        check(t.trial==r["trial"] and t.arm==r["arm"] and r["shape"]==t.describe(a.priority)["shape_sha256"]
              and len(r["streams"])==len(a.paths.split(",")),"wrong arm, shape or streams")
        check(r["seed"]==t.args().seed and r["series"]["GBps"]>0,"wrong source seed or rate")
    n=len(a.paths.split(","))
    check(n==1 or (site=="optical" and n==4 and a.size==584 and a.phase=="holdout"), "wrong endpoint count")
    if a.phase=="observe":
        check(not a.block and all("sq" in r["series"] for r in rows), "missing SQ integrals")
    else:
        check(a.phase in ("scan","holdout") and (not a.block or a.phase=="holdout"),"incomplete search")
        check(rail.assess(rows)==d["pairs"], "stale ABBA summary")
    return f"raw/{a.size}/{a.phase}"+("-four" if n==4 else "")


def review(site, reports):
    missing=set(required(site))
    seen=set()
    issues=[]
    pending=[]
    raw={}
    for label,d in reports:
        try:
            if "paths" in d:
                case=cross(site,d)
                hashes=[r[s]["summary"] for r in d["rows"] for s in "AB"]
                hashes += ["id-"+str(r["trial"]) for r in d["rows"]]
                if d["phase"]!="observe" and not all(v["qualified"] for v in d["pairs"].values()):
                    pending.append(label)
            elif "workload" in d:
                c=d["workload"]
                check(c["mode"]=="client" and c["pattern"]=="scatter" and c["layout"]=="interleaved"
                      and c["windows"]>=256 and c["cycle_windows"]==64 and c["exact_rails"]==1
                      and len(d["blocks"])>=2 and (d["settings"]=={"A":0,"B":1} or
                          (d["factor"]=="FUSED_PLAN" and d["settings"]=={"A":0,"B":2})), "invalid pair")
                check(all(arm["latency_ns"]["sdk"]["tail_sample_floor_met"] and min(arm["D_cpu_ns_per_row"])>0
                          for arm in d["arms"].values()),"insufficient tail or CPU evidence")
                shape={(4,64,128):"small",(1,8192,2048):"large",(80,64,4096):"capacity80"}[
                    c["requests"],c["rows"],c["pages"]]
                factor = "AUTO" if d["settings"]["B"]==2 else d["factor"]
                case=f"pair/{factor}/{shape}"
                hashes=d["input_sha256"]+d["issuer_log_sha256"]
                check(len(hashes)==2*len(d["issuers"])==8*len(d["blocks"]), "missing issuer evidence")
            elif "locality" in d:
                check(d["stage"]=="indexed" and d["rails"]==1 and d["pattern"]=="scatter"
                      and d["locality"]["fused_batches"]==d["windows"]*d["fused"]
                      and d["sdk_rpc_delta"]==int(d["mode"]=="worker")*d["windows"] and d["occupancy"]
                      and d["queue_GBps"]>0 and d["calls"]["n"]==d["windows"]>=64
                      and d["d_process"]["cpu_ns_per_useful_584B"]>0,"incomplete queue attribution")
                case=f"diag/{d['mode']}/{d['shape']}/{d['fused']}"
                hashes=d["input_sha256"]
                check(len(hashes)==2,"missing diagnostic inputs")
            else:
                from bw19_app import compare_grid
                check(compare_grid(d["runs"])["touched_addresses"]==d["touched_addresses"],"stale grid")
                first=d["runs"][0]
                case=f"grid/{first['mode']}/{first['history_pages']//128}"
                hashes=d["input_sha256"]
                check(len(hashes)==6,"missing capacity runs")
            check(case in missing, "unplanned or duplicate case")
            check(len(set(hashes))==len(hashes) and not seen.intersection(hashes),"reused evidence")
            missing.remove(case)
            seen.update(hashes)
            if case.startswith("raw/"):
                raw[case]=d
        except (KeyError,ValueError,TypeError,IndexError,ArithmeticError,RuntimeError) as exc:
            issues.append([label,str(exc)[:160]])
    for case,d in raw.items():
        scan=raw.get(f"raw/{d['size']}/scan")
        if scan and d["phase"]!="scan":
            if not case.endswith("-four") and (d["paths"], d["priority"])!=(scan["paths"],scan["priority"]):
                issues.append([case,"different endpoint or priority"])
            if case.endswith("-four"):
                if any(len(set(d["rows"][0][s]["groups"]))<2 for s in "AB"):
                    issues.append([case,"need distinct device contexts on both endpoints"])
            if d["phase"]=="holdout" and scan["seed"] in {r["seed"] for r in d["rows"]}:
                issues.append([case,"reused search seed"])
    return dict(missing=sorted(missing), rejected=issues, insufficient_sustain=pending,
                coverage_complete=not (missing or issues), sustained_evidence=not(missing or issues or pending),
                manual=["BW18.1 continuity","versions and placement","UMMU windows and physical attribution",
                        "faults and correctness","perf/SPE/scheduling","independent holdout and rollback"])


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("site",choices=("electric","optical"))
    p.add_argument("reports",nargs="*",type=Path)
    a=p.parse_args()
    result=review(a.site,[(f.name,json.loads(f.read_bytes())) for f in a.reports])
    print(json.dumps(result,indent=2))
    sys.exit(0 if result["sustained_evidence"] else 2)
