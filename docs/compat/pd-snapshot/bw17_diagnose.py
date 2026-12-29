"""Join independent host counters to the same READ trial. Retired byte bounds, never interpolated rates."""
import argparse
import json
import math
from pathlib import Path
from statistics import median

import bw14_memory as mem
import bw16_progress as progress
import bw17_vm as vm
from urma_topology import check


def limits(windows, skew_ms, remote):
    if not remote:
        return 0,0
    offsets = [w[k][1]-w[k][0] for w in windows for k in ("begin","end")]
    check(max(offsets)-min(offsets)<=10**6, "issuer wall clock jumped")
    pad=math.ceil(skew_ms*10**6)
    return min(offsets)-pad,max(offsets)+pad


def retirement(lanes, start, end, offsets, width):
    lo,hi=offsets
    low=high=0
    for lane in lanes:
        a,_=progress.bounds(lane,start-hi)
        _,b=progress.bounds(lane,start-lo)
        c,_=progress.bounds(lane,end-hi)
        _,d=progress.bounds(lane,end-lo)
        low+=max(0,c-b)
        high+=d-a
    check(0<=low<=high,"inconsistent completion bounds")
    return [round(n*width/(end-start),5) for n in (low,high)]


def sdk(calls,start,end,offsets):
    lo,hi=offsets
    values=sorted(y-x for x,y in calls if start-lo<=x<y<=end-hi)
    return dict(contained=len(values), p50_ns=median(values) if values else None,
                p99_ns=values[math.ceil(.99*len(values))-1] if len(values)>=100 else None)


def diagnose(a,b,skew_ms=None,evidence=None):
    pair=mem.pair(a,b,skew_ms)
    run=a["run"]
    windows=run["windows"]
    lanes=[]
    if evidence is not None:
        check(a["kind"]=="raw" and evidence["shape_sha256"]==run["shape"]
              and all(evidence[s]["summary_sha256"]==doc["result_sha256"] for s,doc in (("A",a),("B",b)))
              and evidence["config"]==dict(run["config"],trial=a["trial"]), "different progress trial")
        progress.analyze(evidence,8)
        for s,w in zip(evidence["A"]["streams"],windows,strict=True):
            check(s["begin_monotonic_ns"]==w["begin"][0] and s["end_monotonic_ns"]==w["end"][0],
                  "progress outside measurement window")
            lanes.extend(s["milestones"])
    report=dict(trial=a["trial"],kind=a["kind"],diagnostic=True,series_GBps=pair["series_GBps"],
                shape_sha256=run["shape"],skew_ms=skew_ms)
    for side,doc in (("A",a),("B",b)):
        remote=side=="B"
        ep=pair["endpoints"][side]
        origin=min(w["begin"][int(remote)] for w in windows)
        data=report[side]=dict(capture_sha256=ep["capture_sha256"],samples=[],status={},idle={})
        for name,s in ep["counters"].items():
            data["status"][name]=s["status"]
            data["idle"][name]=s["idle_raw"]
            if s["status"]!="ok":
                continue
            offsets=limits(windows,skew_ms,remote)
            for i in s["eligible"]:
                row=doc["counters"][name]["samples"][i]
                x,y=(row[k][int(remote)] for k in ("begin","end"))
                record=dict(kind=name,index=i,start_ns=x-origin,stop_ns=y-origin,
                            raw={k:v["raw"] for k,v in row["values"].items()},
                            counted_ns={k:v["run_ns"] for k,v in row["values"].items()},
                            zero_ambiguous=[k for k,v in row["values"].items()
                                            if name=="ummu" and not v["raw"] and not k.endswith("_num/")])
                if lanes:
                    record["retired_GBps_bounds"]=retirement(lanes,x,y,offsets,run["config"]["bytes"])
                elif "calls" in run:
                    record["sdk"]=sdk(run["calls"],x,y,offsets)
                data["samples"].append(record)
        if doc.get("vm"):
            samples=doc["vm"]
            check(len(samples)>=2 and samples[0]["mono_ns"]<=doc["begin"][0]
                  and samples[-1]["mono_ns"]>=doc["end"][0], "missing VM snapshots")
            data["vm_whole_command"]=vm.changes(samples[0],samples[-1])
            data["vm_initial_pools"]=samples[0]["pools"]
            data["vm_pool_transitions"]=[dict(mono_ns=row["mono_ns"],pools=row["pools"])
                    for prev,row in zip(samples,samples[1:]) if prev["pools"]!=row["pools"]]
            data["vm_max_sample_ns"]=max(s["cost_ns"] for s in samples)
            data["vm_timed"]=[]
            if remote and (skew_ms is None or any(
                    abs((s["wall_ns"]-samples[0]["wall_ns"])-(s["mono_ns"]-samples[0]["mono_ns"]))>10**6
                    for s in samples)):
                data["vm_clock_unverified"]=True
                continue
            pad=math.ceil(skew_ms*1e6) if remote else 0
            left=max(w["begin"][int(remote)] for w in windows)+pad
            right=min(w["end"][int(remote)] for w in windows)-pad
            for first,last in zip(samples,samples[1:]):
                key="wall_ns" if remote else "mono_ns"
                x,y=first[key],last[key]
                if left<=x<y<=right and x-first["cost_ns"]>=left and y+last["cost_ns"]<=right:
                    d=vm.changes(first,last)
                    d.update(start_ns=x-origin,stop_ns=y-origin)
                    data["vm_timed"].append(d)
    return report


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("a",type=Path)
    p.add_argument("b",type=Path)
    p.add_argument("--skew-ms",type=float)
    p.add_argument("--progress",type=Path,help="single-trial bw9_evidence JSONL with --progress")
    args=p.parse_args()
    print(json.dumps(diagnose(json.loads(args.a.read_bytes()),json.loads(args.b.read_bytes()),args.skew_ms,
                              json.loads(args.progress.read_bytes()) if args.progress else None),
                     allow_nan=False,separators=(",",":")))
