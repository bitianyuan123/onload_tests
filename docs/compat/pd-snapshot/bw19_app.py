"""Separate admitted capacity, touched extents and issuer-local source address changes."""
import argparse
import json
import re
from pathlib import Path
from statistics import mean

import bw14_scope
import bw18_sdk as sdk
from bw5_native import check

GRID = {4: ("small","small_deep"), 16: ("medium","deep16"),
        64: ("batch","deep64"), 80: ("shallow80","capacity80")}
SIZES = ("4k","64k","2m","512m","1g")


def address_runs(data, log):
    tag = "[URMA_NATIVE_READ_LOCALITY]"
    cfg = data["config"]
    entries = {}
    for line in log.splitlines():
        if tag not in line:
            continue
        payload = line.split(tag,1)[1].strip()
        check(re.fullmatch(r"[a-z][a-z0-9]*=\d+(?:\s+[a-z][a-z0-9]*=\d+)*",payload), "bad locality record")
        pairs = re.findall(r"([a-z][a-z0-9]*)=(\d+)",payload)
        row = {k:int(v) for k,v in pairs}
        check(len(row)==len(pairs) and row["batch"] not in entries, "duplicate locality record")
        runs,split = [[row[k+t] for t in SIZES] for k in ("runs","split")]
        check(row["fused"] in (0,1) and 1<=row["checks"]<=row["rows"]
              and (row["fused"] or row["checks"]==row["rows"]) and 1<=row["rails"]<=row["pieces"]
              and runs==sorted(runs,reverse=True) and runs[-1]>=row["rails"]
              and split==sorted(split,reverse=True) and 0<=split[-1]<=split[0]<=row["pieces"],
              "inconsistent source address counts")
        entries[row["batch"]]=row
    batches = sorted(entries)
    check(len(batches)==cfg["windows"]+cfg["warmup"] and batches and batches[-1]-batches[0]+1==len(batches),
          "need all issuer batches including warmup")
    queues = {int(k) for k in re.findall(r"\[URMA_NATIVE_READ_QUEUE\] batch=(\d+)\b",log)}
    check(set(batches)==queues,"queue and locality batches differ")
    timed = [entries[k] for k in batches[cfg["warmup"]:]]
    for r,s in zip(timed,data["samples"],strict=True):
        check(r["pieces"]==s["native"]["wrs"] and r["rows"]==s["native"]["intervals"]
              and r["rails"]==cfg["exact_rails"], "unmatched issuer locality or rail count")
    rows=sum(r["rows"] for r in timed)
    pieces=sum(r["pieces"] for r in timed)
    return dict(first_batch=timed[0]["batch"], last_batch=timed[-1]["batch"],
                fused_batches=sum(r["fused"] for r in timed),
                peer_checks_per_span=sum(r["checks"] for r in timed)/rows,
                runs_per_piece={k:sum(r["runs"+k] for r in timed)/pieces for k in SIZES},
                split_fraction={k:sum(r["split"+k] for r in timed)/pieces for k in SIZES})


def diagnostic(data, log, expected):
    summary = sdk.diagnose(data,log)
    loc = address_runs(data,log)
    check(all(loc[k]==summary["occupancy"][k] for k in ("first_batch","last_batch")), "wrong diagnostic scope")
    if expected==2:
        if summary["mode"]=="client":
            check(data["client_settings"].get("FUSED_PLAN")==2, "not in adaptive mode")
        if loc["fused_batches"]<summary["windows"]:
            check("[URMA_NATIVE_READ_FUSED_SKIP]" in log, "adaptive fallback not confirmed")
    else:
        check(loc["fused_batches"]==expected*summary["windows"], "missing, mixed or unexpected fused path")
    return dict(summary, locality=loc, fused=expected)


def measured(data):
    sdk.control(data)
    sdk.plain(data)
    sdk.lifecycle(data)
    info = sdk.identity(data)
    c = data["config"]
    check(info["layout"]=="interleaved" and info["stage"]=="indexed" and info["cycle"]==64
          and info["windows"]>=128 and c["rows"]==64 and not c["gap"], "wrong pressure workload")
    scope = bw14_scope.summarize_scope(data)
    out = sdk.metrics(data,scope)
    check(out["amplification"]==1 and out["wr"]==c["requests"]*64*c["windows"], "need exact 584B reads")
    counts = {k:mean(s["oracle"][k] for s in data["samples"]) for k in ("unique_pages","parent_keys")}
    info["profile"] = sdk.profile(dict(data,config=dict(c,pattern="scatter")))
    return dict(info,**out,**counts,history_pages=c["pages"]*c["requests"],
                outside=scope["outside_calls_us_per_window"], validation=scope["within_verify_release_us_per_window"],
                first=data["clock"]["begin_monotonic_ns"], end=data["clock"]["end_monotonic_ns"])


def compare_grid(rows):
    check(len(rows)==6, "need A B C C B A")
    baseline=rows[0]
    expected=[("scatter",128),("first128",4096),("scatter",4096)]
    seen={}
    for i,r in enumerate(rows):
        name = "ABCCBA"[i]
        pat,pages = expected[ord(name)-65]
        check(r["history_pages"]%pages==0, "inconsistent page count")
        requests = r["history_pages"]//pages
        check(requests in GRID and r["shape"]==GRID[requests][int(pages==4096)]
              and r["pattern"]==pat and r["unique_pages"]==64*requests and r["end"]>r["first"]
              and (not i or r["first"]>rows[i-1]["end"]), "wrong workload, reused or out-of-order run")
        check(all(r[k]==baseline[k] for k in ("mode","profile","seed","rails","windows","useful_B","wr","post")),
              "non-capacity controls changed")
        check(seen.setdefault(name,r["trace"])==r["trace"], "changed row trace")
    check(seen["A"]==seen["B"]!=seen["C"] and rows[0]["parent_keys"]==rows[1]["parent_keys"]<rows[2]["parent_keys"],
          "wrong active extent footprint")

    def delta(i,j):
        a,b=rows[i],rows[j]
        return dict(call_mean_us=b["calls"]["mean_us"]-a["calls"]["mean_us"],
                    cpu_ns_per_row=b["d_process"]["cpu_ns_per_useful_584B"]-a["d_process"]["cpu_ns_per_useful_584B"],
                    GBps_ratio=b["call_GBps"]/a["call_GBps"])
    return dict(admitted_capacity=[delta(0,1),delta(5,4)], touched_addresses=[delta(1,2),delta(4,3)],
                windows_per_run=baseline["windows"],tail_floor_met=baseline["windows"]>=1000, runs=rows)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    sub=p.add_subparsers(dest="action",required=True)
    g=sub.add_parser("grid")
    g.add_argument("results",nargs=6,type=Path)
    d=sub.add_parser("diag")
    d.add_argument("result",type=Path)
    d.add_argument("issuer",type=Path)
    d.add_argument("--fused",required=True,type=int,choices=(0,1,2))
    a=p.parse_args()
    paths=a.results if a.action=="grid" else [a.result,a.issuer]
    if a.action=="grid":
        result=compare_grid([measured(json.loads(path.read_bytes())) for path in paths])
    else:
        result=diagnostic(json.loads(a.result.read_bytes()),a.issuer.read_text(errors="replace"),a.fused)
    print(json.dumps(dict(result, input_sha256=[sdk.sha(path) for path in paths]),allow_nan=False,separators=(",",":")))


if __name__=="__main__":
    main()
