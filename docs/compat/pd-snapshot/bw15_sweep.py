"""Emit reproducible, one-at-a-time READ screening plans. No device access or implicit runs."""
import argparse
import json

import bw15_limit as limit
from bw5_native import check


def candidates(phase, n, size, engine):
    if phase == "reuse":
        check(engine is None, "reuse generates all three engines, omit --engine")
        for a,b in (("encoded","resident"),("resident","static"),("encoded","static")):
            for arm in (a,b,b,a)*2:
                yield a+"_"+b, dict(engine=arm, size=size, rows=8192*n, schedule="ring",
                                    notify="tail", threads=2, queues=4, depth=4096, group_wr=256)
        return
    base = dict(engine=engine or "system", size=size, rows=max(8192,4096*n))
    notifications = ("tail",) if engine in limit.RESIDENT else ("each","tail")
    if phase == "kvaf":
        check(n == 1, "compare KVAF geometry on one context first")
        for rows in (2048,4096,8192):
            for schedule, threads, queues in (("aiv",2,4),("aiv",4,4),("aiv",4,8),("pull",1,4)):
                for notify in notifications:
                    yield "batch", dict(base, mode="batch", rows=rows, schedule=schedule, threads=threads,
                                        queues=queues, notify=notify)
        return
    if phase == "schedule":
        for schedule, threads in (("aiv",2),("aiv",4),("pull",1)):
            for notify in notifications:
                case = dict(base,schedule=schedule,threads=threads,notify=notify)
                yield "pipeline", case
                if base["engine"]=="system" and threads < 4:
                    yield "shared_jfc", dict(case,shared_jfc=True)
        return
    base.update(schedule="ring", threads=2, queues=4, depth=4096, group_wr=256)
    for notify in notifications:
        b = dict(base, notify=notify)
        yield "control", b
        if phase == "pressure":
            for t in (1,4):
                yield "threads", dict(b,threads=t)
            for j in (2,8):
                yield "queues_fixed_budget", dict(b,queues=j)
            for j in (1,2,4,8):
                yield "one_thread_per_sq", dict(b,threads=j,queues=j,depth=512*j)
            for w in (1024,2048,8192,16384):
                yield "budget", dict(b,depth=w,rows=max(16384*n,base["rows"]),slots=65536)
            yield "budget_control", dict(b,rows=16384*n,slots=65536)
        elif phase == "submit":
            for length in (16,32,64,256):
                yield "chain", dict(b,chain=length)
            for g in (128,512,1024):
                yield "checkpoint", dict(b,group_wr=g)
            for db in (2,4,8):
                yield "db", dict(b,db_group=db)
            for p in (1,8,32):
                yield "poll", dict(b,poll=p)
        elif phase == "resources":
            for name, values in (("jfs",(1024,2048,4096)),("jfc",(8192,32768)),("jfs_sge",(2,6,13)),
                                 ("jfr",(64,1024)),("lock_free",(True,))):
                for value in values:
                    yield name, b | {name:value}


def plans(a):
    parse = limit.parser()
    n = len(a.paths.split(","))
    trial = a.first
    for axis,case in candidates(a.phase,n,a.size,a.engine):
        if case["engine"] in limit.RESIDENT:
            burst = 1 if case.get("mode")=="batch" else 4
            period = case["rows"] * burst // (n * case.get("queues",4))
            if 2 * case.get("jfs",8192) % period:
                continue
        check(0 < trial < 2**32, "trial ID")
        args = [a.paths,str(trial)]
        if a.steps is not None:
            args.extend(["--steps",str(a.steps)])
        for key,value in case.items():
            args.append("--"+key.replace("_","-"))
            if value is not True:
                args.append(str(value))
        geom = limit.geometry(parse.parse_args(args))
        yield dict(trial=trial,axis=axis,argv=args,geometry=geom)
        trial += 1


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("paths")
    p.add_argument("first",type=int)
    p.add_argument("phase",choices=("kvaf","schedule","pressure","submit","resources","reuse"))
    p.add_argument("--engine",choices=limit.ENGINES,help="default system, omit for the three-engine reuse phase")
    p.add_argument("--size",type=int,choices=(584,656),default=584)
    p.add_argument("--steps",type=int,help="short screening length per candidate")
    return p


if __name__ == "__main__":
    for entry in plans(parser().parse_args()):
        print(json.dumps(entry,separators=(",",":")))
