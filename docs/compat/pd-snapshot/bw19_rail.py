"""Cross SQ credits with chain length (electric) or issuer count and ordering (optical)."""
import argparse
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import sys

from bw5_native import check
from bw18_audit import campaign
from bw18_field import Trial, prepare


def blocks(site):
    if site == "electric":
        for w in (512,1024,2048):
            yield f"W{w}", dict(threads=4,depth=w,source_huge_mib=2), (dict(chain=128),dict(chain=64))
    else:
        for w in (1024,1536,2048):
            for j in (4,8):
                for t in (2,4):
                    yield f"J{j}-W{w}-T{t}", dict(queues=j,threads=t,depth=w,source_thp="off"), (
                        dict(notify="plain"),dict(notify="each",group_wr=128))


def schedule(a):
    check(0 < a.first <= 2**32-100 and 0 < a.seed <= 2**32-4, "trial or seed outside range")
    n = len(a.paths.split(","))
    check(n in (1,2,4), "use one, two or four paths")
    common = dict(schedule="ring",mode="stream",size=a.size,queues=4,rows=4096*n,chain=128,
                  steps=131072,burst=2,slots=262144 if a.site=="electric" else 16384,
                  source_reg_mib=1024,dest_reg_mib=1024,dest_thp="off",placement="bind",notify="plain")
    cases = list(blocks(a.site))
    if a.block:
        cases = [v for v in cases if v[0]==a.block]
        check(cases, "unknown block")
    index = a.first
    for label, shape, pair in cases:
        for i,arm in enumerate("ABBA" if a.phase!="observe" else "AB"):
            spec = common | shape | pair[int(arm=="B")] | dict(seed=a.seed)
            if a.phase == "observe":
                spec.update(stats=True, steps=8192)
            elif a.phase == "holdout":
                spec["seed"] += 1 if i < 2 else 2
            argv = [a.paths,str(index)]
            for key,value in spec.items():
                argv.append("--"+key.replace("_","-"))
                if value is not True:
                    argv.append(str(value))
            yield Trial(index,"cross19",label+"-"+arm,argv)
            index += 1


def assess(rows):
    check(len(rows) and len(rows)%4==0, "partial ABBA")
    out = {}
    for i in range(0,len(rows),4):
        group = rows[i:i+4]
        key = group[0]["arm"][:-2]
        check(key not in out and all(r["arm"]==key+"-"+arm for r,arm in zip(group,"ABBA")), "wrong arm order")
        a,b,c,d = group
        check(a["seed"]==b["seed"] and c["seed"]==d["seed"], "different paired seed")
        rates = [r["series"]["GBps"] for r in group]
        cpu = [r["series"]["cpu_ns_wr"] for r in group]
        check(min(rates+cpu)>0, "empty series")
        ratios = [rates[1]/rates[0],rates[2]/rates[3]]
        passed = all(r["coverage"]["sustained"] for r in group)
        out[key] = dict(B_over_A=ratios, median_ratio=median(ratios),
                        CPU_B_over_A=[cpu[1]/cpu[0],cpu[2]/cpu[3]], qualified=passed,
                        consistent_win=passed and min(ratios)>1.05, consistent_loss=passed and max(ratios)<1/1.05)
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("site",choices=("electric","optical"))
    p.add_argument("paths")
    p.add_argument("first",type=int)
    p.add_argument("--priority",type=int,default=os.getenv("PRIORITY"),required="PRIORITY" not in os.environ)
    p.add_argument("--size",type=int,choices=(584,656),default=584)
    p.add_argument("--seed",type=int,default=2041)
    p.add_argument("--phase",choices=("scan","observe","holdout"),default="scan")
    p.add_argument("--block")
    p.add_argument("--trial",type=int)
    p.add_argument("--a-root",type=Path)
    p.add_argument("--b-root",type=Path)
    act=p.add_mutually_exclusive_group()
    for op in ("preview","run","audit"):
        act.add_argument("--"+op,action="store_true")
    a=p.parse_args()
    check(0 <= a.priority <= 15, "invalid priority")
    trials=list(schedule(a))
    if a.audit:
        check(a.a_root and a.b_root and not a.trial, "audit the complete group")
        a.pick = a.block
        report=campaign(a,trials)
        if report["complete"] and a.phase!="observe":
            report["pairs"]=assess(report["rows"])
        report["qualified"]=bool(report.get("pairs")) and all(r["qualified"] for r in report["pairs"].values())
        print(json.dumps(report,separators=(",",":"),allow_nan=False))
        return 0 if report["complete"] and (a.phase=="observe" or report["qualified"]) else 2
    batch=[t for t in trials if a.trial is None or a.trial==t.trial]
    check(batch and (not a.run or len(batch)==1), "run one listed trial on both hosts")
    for t in batch:
        if not a.run and not a.preview:
            print(json.dumps(t.describe(a.priority), separators=(",",":")))
            continue
        check(int(os.environ["PRIORITY"])==a.priority, "priority mismatch")
        plan,cmd=prepare(t,os.environ)
        if a.preview:
            print(json.dumps(plan))
        else:
            subprocess.run(cmd, check=True)
    return 0


if __name__=="__main__":
    os.umask(0o077)
    sys.exit(main())
