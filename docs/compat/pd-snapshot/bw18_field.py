"""Reproducible READ workloads. Both endpoints regenerate the same argv, including the page controls."""
import argparse
from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import bw5_native as native
import bw9_matrix as matrix
import bw10_caps
import bw15_limit as limit
from bw5_native import check

HERE = Path(__file__).resolve().parent
PHASES = ("map", "pages", "pmu", "numa", "reach", "order", "bits", "drift", "drift-pmu", "batch", "scale", "churn", "saturation", "confirm", "supply")


@dataclass(frozen=True)
class Trial:
    trial: int
    phase: str
    arm: str
    argv: list
    placement: str = "home"

    def arguments(self, side):
        argv = self.argv.copy()
        if side == "B" and self.arm == "split-A":
            argv[argv.index("--workers")+1] = "single"
        return argv

    def args(self, side="A"):
        return limit.parser().parse_args(self.arguments(side))

    def native(self, env):
        argv = limit.options(self.args(env["SIDE"]), env)
        index = argv.index("--workers")
        return matrix.plan(argv[:index] + argv[index+2:])

    def config(self, priority):
        opts = self.native(dict(RAW="/tmp", PROBE="/tmp/probe", CFG_RAW="/tmp/paths",
                                PORT="20001", PRIORITY=str(priority), SIDE="A"))
        return native.signature(opts)

    def describe(self, priority):
        data = asdict(self)
        data["workers"] = {s:self.args(s).workers for s in "AB"}
        data["shape_sha256"] = hashlib.sha256(json.dumps(self.config(priority), sort_keys=True).encode()).hexdigest()
        data["geometry"] = limit.geometry(self.args())
        return data


def levels():
    return [(2,2,512), (2,2,1024), (2,2,2048), (2,2,4096),
            (4,2,2048), (4,4,2048), (8,4,2048), (8,4,4096)]


def sequence(site, phase, paths, seed, size, pick=None):
    count = len(paths.split(","))
    optical = site == "optical"
    page = 512 if optical else 1024
    common = dict(schedule="ring", notify="plain", mode="stream", size=size, placement="bind",
                  queues=2, threads=2, depth=1024, chain=128, seed=seed, burst=2, rows=4096*count,
                  slots=1 << 20, source_reg_mib=1024, dest_reg_mib=1024, steps=32768)
    shape = dict(page_kib=64 if optical else 4, page_count=2048, unique_rows=4096, page_order="random")
    def pages(source="off", dest="off"):
        return {side+("_huge_mib" if isinstance(v,int) else "_thp"):v
                for side,v in (("source",source),("dest",dest))}
    base = common | shape
    ordinary = pages()
    if phase == "map":
        check(count == 1, "fresh MR evidence needs one context")
        for arm,setting in (("base","off"),("both2",2),("bothLarge",page)):
            yield arm,base | pages(setting,setting),"home"
    elif phase == "churn":
        for name,setting in (("base","off"),("large",page)):
            same = common | pages(setting) | dict(plan_banks=64)
            for rotate in (False,True,True,False):
                yield name+("-rotate" if rotate else "-repeat"), same if rotate else same | dict(repeat_bank=True), "home"
    elif phase == "scale":
        # Same aggregate row count, issuer/SQ counts and credits on every topology.
        yield "fixed", common | ordinary | dict(rows=4096, threads=8//count, queues=8//count,
                                                 depth=4096//count, steps=131072, slots=65536//count), "home"
        yield "growing", common | ordinary | dict(slots=16384), "home"
    elif phase in ("saturation","confirm","supply"):
        shapes = [dict(queues=q,threads=t,depth=w) for q,t,w in levels()]
        for w in (1024,2048):
            shapes.append(dict(queues=8,threads=4,depth=w,notify="each",group_wr=128))
        if phase == "saturation":
            for i,params in enumerate(shapes):
                yield f"p{i}",common | ordinary | dict(slots=16384) | params,"home"
        else:
            check(pick is not None and 0 <= pick < len(shapes),"select one --pick from saturation")
            chosen = shapes[pick]
            more = chosen | dict(depth=chosen["depth"]*2)
            cpu = chosen | dict(threads=chosen["threads"]*2,queues=max(chosen["queues"],chosen["threads"]*2))
            variants = {"chosen":chosen,"credits":more,"cpu":cpu}
            for j in range(3 if phase=="confirm" else 1):
                order = list(variants)
                for key in order[j:]+order[:j]:
                    params = common | ordinary | dict(slots=16384,steps=65536,seed=seed+j) | variants[key]
                    if phase == "supply":
                        params.update(stats=True,steps=4096)
                    yield f"p{pick}-{key}",params,"home"
    elif phase in ("pages","pmu"):
        check(count == 1, "use one path for the first allocation and PMCG controls")
        arms = {"base":ordinary, "src2":pages(2), "srcLarge":pages(page),
                "dstLarge":pages("off",page), "bothLarge":pages(page,page)}
        if phase == "pmu":
            for name,policy in arms.items():
                yield name, base | policy | dict(progress=True), "home"
        else:
            for name in ("srcLarge","src2","dstLarge","bothLarge"):
                for key in ("base",name,name,"base"):
                    yield key, base | arms[key], "home"
    elif phase == "numa":
        check(count == 1, "one device per NUMA contrast")
        for place in ("source-far","dest-far","issuer-far"):
            for key in ("home",place,place,"home"):
                yield key, base | ordinary, key
    elif phase == "reach":
        points = (256,512,768,1024,1152,1536,2048,4096)
        layouts = [(n,4096) for n in points if optical or n>=1024]
        if not optical:
            layouts = [(n,1024) for n in points if n<=1024] + layouts
        for n,unique in layouts:
            for name,s in (("base","off"),("large",page)):
                yield f"{name}-{n}-r{unique}", base | pages(s) | dict(page_count=n,unique_rows=unique,progress=True), "home"
    elif phase in ("order","bits"):
        for q in ((4,8) if phase == "order" else (8,)):
            for credit in (1024,2048):
                params = common | ordinary | dict(queues=q,threads=4,depth=credit,slots=16384)
                for policy in (("plain","each","each","plain") if phase=="order" else range(8)):
                    arm = dict(notify=policy) if isinstance(policy,str) else dict(notify="each",order_bits=policy)
                    if arm["notify"]=="each":
                        arm["group_wr"]=128
                    yield f"J{q}-W{credit}-{policy}", params | arm, "home"
    elif phase in ("drift","drift-pmu"):
        arms = ("single","split-A","split-A","single","single","split","split","single")
        for worker in (arms if count>1 and phase=="drift" else ("single",)):
            params = common | ordinary | dict(workers="split" if worker=="split-A" else worker,rows=512*count,burst=4,slots=32768,steps=131072)
            if phase=="drift-pmu":
                params["progress"] = True
            yield worker,params,"home"
    elif phase=="batch":
        check(count == 1, "use one endpoint for per-batch quantiles")
        for rows in (2048,8192):
            for sched,j,t,w,c in (("aiv",4,2,1024,128),("aiv",8,4,2048,128),("pull",4,1,1024,32)):
                args = common | ordinary | dict(mode="batch",steps=1024,rows=rows,slots=65536,
                    notify="each",schedule=sched,depth=w,queues=j,threads=t,chain=c)
                del args["burst"]
                yield f"{sched}-{rows}-J{j}-T{t}",args,"home"


def make(a):
    check(0 < a.first <= (1<<32)-100, "invalid trial range")
    for i,(arm, settings, placement) in enumerate(sequence(a.site,a.phase,a.paths,a.seed,a.size,getattr(a,"pick",None))):
        argv = [a.paths,str(i+a.first)]
        for name,value in settings.items():
            argv.append("--"+name.replace("_","-"))
            if value is not True:
                argv.append(str(value))
        yield Trial(a.first+i,a.phase,arm,argv,placement)


def environment(t):
    env = dict(os.environ)
    if t.placement != "home":
        env["CFG_RAW"] = env["CFG_"+t.placement.replace("-","_").upper()]
    return env


def prepare(t, env):
    args = t.native(env)
    cfg = json.loads(args.config.read_text())
    native.prepare(args,cfg)
    command = [sys.executable,"-B",str(HERE/"bw15_limit.py"),*t.arguments(env["SIDE"])]
    plan = json.loads(subprocess.check_output(command,env=env))
    check(plan["shape_sha256"] == t.describe(env["PRIORITY"])["shape_sha256"],"preview changed shape")
    caps = bw10_caps.check_plan(plan,cfg)
    check(not any(d["exceeded"] for d in caps["endpoints"]), "insufficient device resources")
    command.append("--run")
    if t.args().progress:
        side = env["SIDE"]
        root = Path(env["RAW"])
        prefix = [sys.executable,"-B",str(HERE/"bw14_memory.py"),"capture","--kind","raw",
                  "--side",side,"--session",env["SESSION"],"--trial",str(t.trial),
                  "--pmus",env["PMCG18"],"--ummu-events","tbu_tlb_cache_hit_rate,tbu_ptw_latency",
                  "--cpus",env["CPUS18"],"--vm-ms","200",
                  "--result",str(args.out/"summary.json"),"--out",str(root/f"t{t.trial}-{side}.cap")]
        preview = json.loads(subprocess.check_output(prefix+["--"]+command,env=env))
        check(preview["pmcg_ids_verified"],"UMMU event IDs not verified")
        command = prefix + ["--run","--"] + command
    return plan, command


def arguments():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("site",choices=("electric","optical"))
    p.add_argument("phase",choices=PHASES)
    p.add_argument("paths")
    p.add_argument("first",type=int)
    p.add_argument("--size",type=int,choices=(584,656),default=584)
    p.add_argument("--seed",type=int,default=2027)
    p.add_argument("--priority",type=int,default=os.getenv("PRIORITY"))
    p.add_argument("--trial",type=int)
    p.add_argument("--pick",type=int,choices=range(10))
    action=p.add_mutually_exclusive_group()
    action.add_argument("--preview",action="store_true")
    action.add_argument("--run",action="store_true")
    action.add_argument("--audit",action="store_true")
    p.add_argument("--a-root",type=Path)
    p.add_argument("--b-root",type=Path)
    p.add_argument("--skew-ms",type=float)
    a=p.parse_args()
    check(a.priority is not None and 0<=a.priority<=15,"supply the verified priority")
    check((a.pick is not None) == (a.phase in ("confirm","supply")), "only confirm and supply require --pick")
    return a


def main(a):
    trials=list(make(a))
    if a.audit:
        from bw18_audit import campaign
        check(a.a_root and a.b_root and a.trial is None,"audit requires two raw roots and all trials")
        result=campaign(a,trials)
        print(json.dumps(result, separators=(",",":")))
        return 0 if result["complete"] else 2
    selected=[t for t in trials if a.trial is None or t.trial==a.trial]
    check(selected and (not a.run or len(selected)==1), "run one exact trial per invocation")
    for t in selected:
        if not a.preview and not a.run:
            print(json.dumps(t.describe(a.priority), separators=(",",":")))
            continue
        env=environment(t)
        check(int(env["PRIORITY"]) == a.priority, "priority mismatch")
        plan, cmd=prepare(t,env)
        if a.run:
            subprocess.run(cmd,env=env,check=True)
        else:
            print(json.dumps(plan,separators=(",",":")))
    return 0


if __name__ == "__main__":
    os.umask(0o077)
    sys.exit(main(arguments()))
