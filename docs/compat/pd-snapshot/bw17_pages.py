"""Generate seeded page-working-set trials for bw15_limit.py. Never start a transfer."""
import argparse
import json

import bw15_limit as limit
import bw17_layout as layout
from bw5_native import check


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("paths")
    p.add_argument("first", type=int)
    p.add_argument("phase", choices=("sweep", "count", "bucket", "sorted", "source-huge", "dest-huge",
                                     "source-thp", "dest-thp"))
    p.add_argument("--page-kib", choices=(4,64), type=int, required=True)
    p.add_argument("--page-count", type=int, default=2048)
    p.add_argument("--unique-rows", type=int, default=4096)
    p.add_argument("--low", type=int, default=1024)
    p.add_argument("--high", type=int, default=2048)
    p.add_argument("--size", type=int, choices=(584,656), default=584)
    p.add_argument("--steps", type=int, default=32768)
    p.add_argument("--seed", type=int, default=2027)
    p.add_argument("--reg-mib", type=int)
    p.add_argument("--span-mib", type=int, help="power-of-two source address space, independent of registration")
    p.add_argument("--progress", action="store_true", help="diagnostic SQ milestones only")
    p.add_argument("--dest-reg-mib", type=int)
    p.add_argument("--placement", choices=("first-touch","bind"), default="first-touch")
    p.add_argument("--workers", choices=("single","split"), default="single")
    p.add_argument("--queues", type=int, choices=(1,2,4,8), default=4)
    p.add_argument("--threads", type=int, choices=(1,2,4,8))
    p.add_argument("--depth", type=int, default=2048)
    for side in ("source","dest"):
        p.add_argument(f"--{side}-huge-mib", type=int, choices=(2,32,512,1024))
        p.add_argument(f"--{side}-thp", choices=("off","on"))
    return p


def registration(mib, huge):
    minimum = max(512, huge or 0)
    mib = (2048 if huge == 1024 else minimum) if mib is None else mib
    check(minimum <= mib <= 16384 and (not huge or mib % huge == 0), "invalid registration for backing")
    return mib


def cases(a):
    check(0 < a.first <= 2**32-11 and 2 <= a.steps <= 65536, "trial or stream duration")
    n = len(a.paths.split(","))
    span = 4*a.page_kib if a.span_mib is None else a.span_mib
    check(span >= 4*a.page_kib and not span & (span-1), "span must hold 4096 source pages and be a power of two")
    base = dict(schedule="ring", notify="plain", mode="stream", workers=a.workers, placement=a.placement,
                rows=4096*n, burst=2, seed=a.seed, size=a.size, page_kib=a.page_kib, page_count=a.page_count,
                unique_rows=a.unique_rows, slots=1024*span, queues=a.queues, depth=a.depth, chain=128,
                steps=a.steps, threads=a.threads or min(a.queues,4),
                source_reg_mib=registration(a.reg_mib, a.source_huge_mib),
                dest_reg_mib=registration(a.dest_reg_mib, a.dest_huge_mib))
    for key in ("source_huge_mib","dest_huge_mib","source_thp","dest_thp"):
        if getattr(a,key) is not None:
            base[key] = getattr(a,key)
    if a.phase == "sweep":
        for unique,counts in ((1024,(256,512,768,896,1024)), (4096,(1024,1152,1280,1536,2048,4096))):
            for count in counts:
                yield "screen", base | dict(page_count=count, unique_rows=unique)
        return
    if a.phase == "count":
        check(a.low < a.high, "need two different page counts in ascending order")
        axis, low, high = "page_count", a.low, a.high
    elif a.phase in ("bucket","sorted"):
        check(a.page_count < a.unique_rows, "one row per page cannot test page grouping")
        axis, low, high = "page_order", "random", a.phase
    elif a.phase.endswith("-huge"):
        axis = a.phase.replace("-","_") + "_mib"
        check(axis in base, "select HugeTLB size on the tested side")
        low, high = None, base.pop(axis)
    else:
        axis = a.phase.replace("-","_")
        check(axis not in base, "selected THP comparison already supplies off/on")
        low, high = "off","on"
    for setting in (low,high,high,low)*2:
        yield axis, base if setting is None else base | {axis:setting}


def plans(args):
    p = limit.parser()
    for i,(factor,options) in enumerate(cases(args)):
        trial = args.first+i
        argv = [args.paths, str(trial)]
        for key,value in options.items():
            argv.extend(["--"+key.replace("_","-"),str(value)])
        if args.progress:
            argv.append("--progress")
        a = p.parse_args(argv)
        shape = limit.geometry(a)
        pos = layout.positions(a.slots, a.page_kib, a.page_count, a.unique_rows, a.page_order, a.seed)
        ranks = [x//a.page_kib for x in pos] * (4096//a.unique_rows)
        width = 4096//a.queues
        touched = [set(ranks[i:i+width]) for i in range(0,4096,width)]
        shape["planned_pages_per_sq"] = [len(pages) for pages in touched]
        shape["pages_common_to_all_sqs"] = len(set.intersection(*touched))
        yield dict(trial=trial, axis=factor, argv=argv, geometry=shape)


if __name__ == "__main__":
    for entry in list(plans(parser().parse_args())):
        print(json.dumps(entry,separators=(",",":")))
