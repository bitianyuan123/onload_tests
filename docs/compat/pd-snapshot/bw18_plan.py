"""Print the station's checklist without touching devices or launching work."""
import argparse
import json
import os
from types import SimpleNamespace

import bw18_field as field
from bw5_native import check


def blocks(site):
    yield from [(100,"map","ONE",584), (200,"pages","ONE",584), (300,"pmu","ONE",584),
                (400,"churn","ONE",584), (500,"numa","ONE",584), (600,"scale","ONE",584),
                (700,"scale","CROSS",584), (800,"batch","ONE",584), (900,"saturation","BEST",584),
                (1000,"supply","BEST",584), (1100,"confirm","BEST",584)]
    if site=="optical":
        yield from [(1200,"reach","ONE",584), (1300,"scale","SAME",584), (1400,"scale","FOUR",584),
                    (1500,"drift","FOUR",584), (1600,"drift-pmu","FOUR",584),
                    (1700,"order","ONE",656), (1800,"bits","ONE",656), (1900,"order","ONE",584),
                    (2000,"bits","ONE",584), (2100,"batch","ONE",656), (2200,"saturation","ONE",656),
                    (2300,"supply","ONE",656), (2400,"confirm","ONE",656)]


def checklist(site, base, env, picks):
    routes = {k:env[k] for k in ("ONE","CROSS","SAME","FOUR") if k in env}
    routes["BEST"] = routes["FOUR" if site=="optical" else "CROSS"]
    for key,n in (("ONE",1),("CROSS",2),("SAME",2),("FOUR",4)):
        if site=="electric" and key in ("SAME","FOUR"):
            continue
        ids=routes[key].split(",")
        check(len(ids)==len(set(ids))==n and routes["ONE"] in ids, "wrong alias group "+key)
    if site=="optical":
        check(set(routes["FOUR"].split(",")) >= set((routes["SAME"]+","+routes["CROSS"]).split(","))
              and len(set((routes["SAME"]+","+routes["CROSS"]).split(",")))==3, "need different same/cross paths")
    for offset,phase,key,size in blocks(site):
        hold = phase in ("supply","confirm")
        pick=picks.get(size) if hold else None
        seed=9721 if hold else 2027
        first=base+offset
        cfg=SimpleNamespace(site=site,paths=routes[key],phase=phase,first=first,size=size,
                            seed=seed,pick=pick if pick is not None else 0)
        jobs=list(field.make(cfg))
        argv=[phase,cfg.paths,str(first),"--size",str(size),"--seed",str(seed)]
        if hold and pick is not None:
            argv.extend(["--pick",str(pick)])
        yield dict(phase=phase,paths=cfg.paths,size=size,first=first,count=len(jobs),last=jobs[-1].trial,
                   needs_pick=hold and pick is None, argv=None if hold and pick is None else argv)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("site",choices=("electric","optical"))
    p.add_argument("--base",type=int)
    for size in (584,656):
        p.add_argument(f"--pick-{size}",choices=range(10),type=int)
    a=p.parse_args()
    start=a.base or (210000 if a.site=="electric" else 220000)
    for entry in checklist(a.site,start,os.environ,{584:a.pick_584,656:a.pick_656}):
        print(json.dumps(entry,separators=(",",":")))
