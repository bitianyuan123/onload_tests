"""Bound software retire rates on a common issuer clock. Never interpolate through stalls."""
import argparse
from bisect import bisect_left
import json
from pathlib import Path
from statistics import median

from bw5_native import check


def validate(result, queues, wrs, depth, issuers):
    lanes = result["milestones"]
    check(0 < issuers <= queues == len(lanes) and queues % issuers == wrs % queues == depth % queues == 0,
          "inconsistent progress geometry")
    counts = [0]*3
    for lane in lanes:
        check(2 <= len(lane) <= 129 and lane[0][1:] == [0]*6, "missing first progress point")
        previous = None
        for mark in lane:
            check(len(mark) == 7 and all(type(v) is int and v >= 0 for v in mark), "invalid progress point")
            ns, cpu, issued, done, posts, polls, empty = mark
            check(result["begin_monotonic_ns"] <= ns <= result["end_monotonic_ns"]
                  and done <= issued <= wrs//queues and issued-done <= depth//queues and empty <= polls,
                  "progress outside time or credit window")
            if previous:
                check(all(a <= b for a,b in zip(previous,mark)) and previous[0] < ns and previous[3] < done
                      and polls-previous[5] > empty-previous[6], "regressing progress")
            previous = mark
        check(done == issued == wrs//queues, "missing lane drain")
        for i,v in enumerate((posts,polls,empty)):
            counts[i] += v
    check(counts == [result[k] for k in ("submit_calls","polls","empty_polls")], "inconsistent progress counters")


def bounds(lane, at):
    k = bisect_left(lane, at, key=lambda point:point[0])
    if k == len(lane):
        return (lane[-1][3],)*2
    if not k or lane[k][0] == at:
        return (lane[k][3],)*2
    return lane[k-1][3], lane[k][3]


def windows(lanes, begin, end, n, size):
    cuts = [begin + (end-begin)*k//n for k in range(n+1)]
    check(end-begin >= n, "empty progress bins")
    out = []
    for start,stop in zip(cuts,cuts[1:]):
        lo = hi = 0
        for lane in lanes:
            a,b = bounds(lane,start)
            c,d = bounds(lane,stop)
            lo += max(0,c-b)
            hi += d-a
        out.append([size*x/(stop-start) for x in (lo,hi)])
    return out


def lane_stats(lane):
    rates, duty, empties, in_flight = [], [], [], []
    for a,b in zip(lane,lane[1:]):
        ns,cpu,posted,done,submits,polls,empty = [x-y for x,y in zip(b,a)]
        rates.append(1000*done/ns)
        duty.append(cpu/ns)
        empties.append(empty/polls)
        in_flight.append(b[2]-b[3])
    worst = rates.index(min(rates))
    return dict(parts=len(rates), median_Mwr_s=median(rates), worst_Mwr_s=rates[worst],
                worst_begin_ns=lane[worst][0]-lane[0][0], worst_end_ns=lane[worst+1][0]-lane[0][0],
                issuer_cpu_fraction=duty[worst], empty_fraction=empties[worst],
                pending_at_end=in_flight[worst])


def analyze(record, bins):
    cfg = record["config"]
    check(cfg.get("progress") and cfg["op"]=="read" and cfg["stream"] and not record["coverage"]["sustained"],
          "need a paired progress diagnostic")
    items = record["A"]["streams"]
    check(len(items)==len(cfg["paths"].split(",")), "missing context")
    origins = {r["begin_monotonic_ns"] - r["begin_ns"] for r in items}
    check(len(origins)==1, "different issuer clocks")
    base = origins.pop()
    wall = record["series"]["wall_ns"]
    check(max(r["end_ns"] for r in items)==wall and min(r["begin_ns"] for r in items)==0, "wrong time base")
    summary = []
    for r in items:
        check(r.get("progress") == 1 and r.get("linear_cq",0) == cfg.get("linear_cq",0), "wrong stream policy")
        check(r["end_monotonic_ns"]==base+r["end_ns"], "different issuer end")
        validate(r, cfg["jettys"], cfg["rows"]*cfg["burst"]*cfg["steps"], cfg["depth"], cfg["issuers"])
        lanes = r["milestones"]
        summary.append(dict(retired_GBps_bounds=windows(lanes,base,base+wall,bins,cfg["bytes"]),
                            lanes=[dict(start_ns=l[0][0]-base,**lane_stats(l)) for l in lanes]))
    return dict(trial=cfg["trial"],wall_ns=wall,bin_count=bins,diagnostic=True,contexts=summary)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input",type=Path,help="bw9_evidence.py JSONL")
    parser.add_argument("--bins",type=int,choices=(4,8,16),default=8)
    a = parser.parse_args()
    with a.input.open() as stream:
        for line in stream:
            print(json.dumps(analyze(json.loads(line),a.bins),allow_nan=False,separators=(",",":")))
