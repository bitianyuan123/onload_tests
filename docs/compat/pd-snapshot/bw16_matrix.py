"""Generate controlled BW12 contrasts on the BW15 ring. No network activity."""
import argparse
import json

from bw5_native import check
import bw15_limit as limit


def cases(args):
    n = len(args.paths.split(","))
    check(1 <= args.first < 2**32-100 and 2 <= args.steps <= (262144 if args.phase=="drift" else 65536), "trial or duration")
    base = dict(schedule="ring", size=args.size, seed=args.seed, rows=4096*n, slots=16384,
                threads=4, queues=4, depth=2048, chain=128, burst=2, steps=args.steps,
                notify="plain", workers="single")
    if args.reg_mib:
        base["source_reg_mib"] = args.reg_mib
    if args.phase == "shape":
        for q in (4,8):
            for depth in (1024,2048):
                shape = base | dict(queues=q,depth=depth)
                for order in (False,True):
                    yield "screen",shape | (dict(notify="each",group_wr=128) if order else {})
        return
    if args.phase == "knee":
        # Same footprint and per-context row sequence. For 192 WR/SQ use 64-WR posts.
        for q in (2,4,8):
            for depth in (512,1024,1536,2048,3072,4096):
                for chain in (64,128):
                    if depth % (q*chain) or depth > 8192:
                        continue
                    yield "knee",base | dict(threads=min(q,4),queues=q,depth=depth,rows=n*8192,
                                              slots=131072,chain=chain,burst=4)
        return
    if args.phase == "drift":
        for workers in (("single","split") if n>1 else ("single",)):
            for steps in dict.fromkeys((min(4096,args.steps),args.steps)):
                for progress in (False,True):
                    yield "drift",base | dict(threads=2,queues=2,depth=1024,rows=n*512,slots=32768,
                                               burst=4,workers=workers,steps=steps,progress=progress)
        return
    ring = base | dict(queues=8)
    ordered = ring | dict(notify="each",group_wr=128)
    arms = {
        "stock": ("exclusive_read",base | dict(stock_ring=True),base),
        "queues": ("jettys",base,ring),
        "order": ("ordered_each",ring,ordered),
        "depth": ("depth",ordered,ordered | dict(depth=1024)),
        "retire": ("linear_cq",ordered,ordered | dict(linear_cq=True)),
        "tail": ("notification",ordered,ordered | dict(notify="tail")),
    }
    factor, a, b = arms[args.phase]
    for treatment in (a,b,b,a)*2:
        yield factor,treatment


def plans(args):
    parse = limit.parser()
    for i,(factor,params) in enumerate(cases(args)):
        argv = [args.paths,str(args.first+i)]
        check(params["rows"]//len(args.paths.split(","))*params["steps"]*params["burst"] <= 2**30,
              "reduce --steps to keep each context within the probe limit")
        for key,value in params.items():
            if value is False:
                continue
            argv.append("--"+key.replace("_","-"))
            if value is not True:
                argv.append(str(value))
        shape = limit.geometry(parse.parse_args(argv))
        yield dict(trial=args.first+i,axis=factor,argv=argv,geometry=shape)


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("paths")
    p.add_argument("first",type=int)
    p.add_argument("phase",choices=["shape","knee","drift","stock","queues","order","depth","retire","tail"])
    p.add_argument("--size",type=int,choices=(584,656),default=584)
    p.add_argument("--steps",type=int,default=8192)
    p.add_argument("--seed",type=int,default=2027)
    p.add_argument("--reg-mib",type=int,choices=(0,512,1024,2048,4096),default=0)
    return p


if __name__ == "__main__":
    for entry in list(plans(parser().parse_args())):
        print(json.dumps(entry,separators=(",",":")))
