"""Recompute the BW17 electric text delivery. A digest alone is not a raw measurement."""
import argparse
import json
import math
from pathlib import Path
import re
from statistics import median

from bw16_archive import sections
from bw5_native import check


def ledger(rows, manifests):
    hashes = {"A": set(), "B": set()}
    for _, line in manifests:
        if line.startswith("#"):
            continue
        m = re.fullmatch(r"t(\d+)-([AB]) [0-9a-f]{64}", line.strip())
        check(m and m[1] not in hashes[m[2]], "malformed or repeated digest")
        hashes[m[2]].add(m[1])
    knee, single, trials = [], [], set()
    for n, line in rows:
        m = re.match(r"(\S+) (\d+) rc=0 GBps=([\d.]+) Mwr/s=([\d.]+) (.*)", line)
        check(m and m[2] not in trials, f"malformed, failed or repeated trial at {n}")
        trials.add(m[2])
        v, wr = float(m[3]), float(m[4])
        check(v > 0 and abs(v-.584*wr) < .0081, f"inconsistent 584 B rate at {n}")
        if m[1] != "knee":
            single.append(v)
            continue
        match = re.fullmatch(r"584 2027 8192 131072 --threads (\d+) --queues (\d+) --depth (\d+) --chain (\d+) 4 4096 2", m[5])
        check(match, f"unknown geometry at {n}")
        t, j, w, c = map(int, match.groups())
        check(t and j % t == 0 and c and w % (j*c) == 0, "incomplete chains")
        knee.append(dict(id=int(m[2]), threads=t, sq=j, budget=w, chain=c, chains_per_sq=w//(j*c),
                         GBps=v, Mwr_s=wr))
    check(single and knee, "missing ledger")
    both = hashes["A"] & hashes["B"]
    return dict(digests={s:len(ids) for s,ids in hashes.items()}, paired_ids=len(both),
                paired_in_ledger=len(trials & both), single_n=len(single), single_range=[min(single), max(single)],
                best_by_sq={j:max((q for q in knee if q["sq"]==j),key=lambda q:q["GBps"])
                            for j in sorted({q["sq"] for q in knee})}, knee=knee)


def factors(s):
    result = {}
    for f in ("row_sort", "fast_rows", "chain_routes", "wait_spin_us"):
        data = json.loads(s[f"ds-abba-{f}.txt"][0][1])
        arms = data["arms"]
        check(data["factor"] == f.upper() and len(data["blocks"]) == 2 and
              len(set(data["input_sha256"])) == 8, "incomplete treatment")
        ratios = {}
        for label, key in (("timed_GBps","timed_ratio"),("sdk_union_GBps","sdk_union_ratio")):
            a,b = (arms[arm][label] for arm in "AB")
            check(len(a)==len(b)==4, "incomplete block")
            pair = [sum(b[i:i+2])/sum(a[i:i+2]) for i in (0,2)]
            check(all(math.isclose(x, block[key]) for x,block in zip(pair,data["blocks"])), "ABBA mismatch")
            ratios[label] = [*pair, median(pair)]
        stats = [arms[k]["latency_ns"]["sdk"] for k in "AB"]
        result[f] = dict(**ratios, n=[r["count"] for r in stats],
                         pooled_p99_B_A=stats[1]["p99"]/stats[0]["p99"],
                         median_block_p99_B_A=median(b["sdk_p99_ratio"] for b in data["blocks"]))
    return result


def audit(path):
    s = sections(path)
    raw = ledger(s["bare-page-ledger.txt"],s["raw-record-hashes.txt"])
    arms = [line.split() for _,line in s["ds-srcpage-abba.txt"] if line.startswith(("base","huge"))]
    check([r[0] for r in arms] == ["base1","huge2","huge3","base4"], "missing pool arm")
    pool = {}
    for name, row in zip(("p50_us","p99_us","series_GBps","logical_GBps"),list(zip(*arms,strict=True))[1:],strict=True):
        a,b,c,d = map(float,row)
        pool[name] = dict(values=[a,b,c,d], paired_mean_change_pct=100*((b/a+c/d)/2-1))
    shapes = {}
    for name,n in (("one200",200),("batch200",3200),("wide",8192),("capacity80",5120)):
        m = re.fullmatch(r"p50=([\d.]+)us p99=([\d.]+)us series_GBps=([\d.]+) logical_GBps=([\d.]+)",
                         s[f"ds-shape-{name}.txt"][-1][1])
        check(m, "missing shape rate")
        p50,p99,series,logical = map(float,m.groups())
        check(0 < series <= logical and 0 < p50 <= p99, "bad shape rates")
        shapes[name] = dict(rows=n,p50=p50,p99=p99,series=series,logical=logical,
                            approximate_duty=series/logical, implied_gap_us=n*.584*(1/series-1/logical))
    counters = []
    for _,line in s["ummu-tlb.txt"]:
        m = re.search(r"side=([AB]): PMCG0 hit% .*?active\[n=(\d+) mean=([\d.]+).*?ptw_latency raw active\[n=(\d+) mean=([\d.]+)",line)
        if m:
            counters.append(dict(side=m[1], label=line.split("side=")[0].strip(), hit_n=int(m[2]),
                                 hit_pct=float(m[3]), latency_n=int(m[4]), latency_raw=float(m[5])))
    check(len(counters)==4, "incomplete PMCG0 summary")
    return dict(raw=raw, source_pool=pool, sdk_shapes=shapes, factors=factors(s), pmcg0=counters,
                empty=[k for k,v in s.items() if not v], source_huge_rejected=any("ERR" in line for _,line in s["bare-page-abba.txt"]),
                evidence="summary_only")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("archive", type=Path)
    print(json.dumps(audit(p.parse_args().archive), indent=2, allow_nan=False))
