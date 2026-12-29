"""Read-only VM diagnostics by default. Explicit per-node HugeTLB reservation with a rollback record."""
import argparse
import json
import os
from pathlib import Path
import re
import time

from hugepage_probe import inventory
from urma_topology import check

SYS, PROC = Path("/sys"), Path("/proc")
NODE = "devices/system/node"
PREFIXES = ("thp_", "compact_", "htlb_", "numa_", "pgmigrate_", "allocstall", "pgscan_direct",
            "pgsteal_direct", "pgmajfault", "pswp", "oom_kill", "pgfault", "workingset_refault")


def read(p):
    try:
        return p.read_text().strip()
    except (OSError, UnicodeError):
        return None


def counters(p):
    out = {}
    for line in (read(p) or "").splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[1].isdigit() and parts[0].startswith(PREFIXES):
            out[parts[0]] = int(parts[1])
    return out


def memory(p):
    pairs = re.findall(r"(\w+):\s+(\d+) kB", read(p) or "")
    keys = {"MemTotal","MemFree","MemAvailable","AnonHugePages","ShmemHugePages","FileHugePages",
            "ShmemPmdMapped","FilePmdMapped","Hugetlb","PageTables","Mlocked","Unevictable"}
    return {k:int(n) for k,n in pairs if k in keys}


def nodes(root):
    return sorted(n for n in (root/NODE).glob("node[0-9]*") if re.fullmatch(r"node[0-9]+", n.name))


def buddy(proc):
    result = {}
    for line in (read(proc/"buddyinfo") or "").splitlines():
        zone=re.fullmatch(r"Node\s+(\d+),\s+zone\s+(\w+)\s+([0-9\s]+)",line)
        if zone:
            result.setdefault("node"+zone[1],{})[zone[2]]=list(map(int,zone[3].split()))
    return result


def snapshot(sys=SYS, proc=PROC):
    begin = time.monotonic_ns()
    vm = counters(proc/"vmstat")
    check(vm, "missing /proc/vmstat")
    per_node = {n.name:dict(kib=memory(n/"meminfo"), vm=counters(n/"vmstat") | counters(n/"numastat"))
                for n in nodes(sys)}
    info = inventory(sys)
    return dict(mono_ns=begin, wall_ns=time.time_ns(), kib=memory(proc/"meminfo"), vm=vm, nodes=per_node,
                pools=info, cost_ns=time.monotonic_ns()-begin)


def report(sys=SYS, proc=PROC):
    root = sys/"kernel/mm/transparent_hugepage"
    knobs = ["enabled","defrag","shmem_enabled","hpage_pmd_size","khugepaged/pages_collapsed",
             "khugepaged/full_scans","khugepaged/defrag"]
    knobs.extend(str(p.relative_to(root)) for p in sorted(root.glob("hugepages-*kB/enabled")))
    pmus = {}
    for p in sorted((sys/"bus/event_source/devices").glob("ummu_pmcg_*")):
        pmus[p.name] = dict(cpus=read(p/"cpumask"), events={f.name:read(f) for f in sorted((p/"events").glob("*"))})
    return dict(page_bytes=os.sysconf("SC_PAGE_SIZE"), thp={k:read(root/k) for k in knobs},
                pmus=pmus, buddy_free_blocks_by_order=buddy(proc), state=snapshot(sys,proc))


def changes(a,b):
    check(b["mono_ns"]>a["mono_ns"],"VM samples not in order")
    def diff(x,y):
        return {k:y[k]-v for k,v in x.items() if k in y and y[k]!=v}
    def pair(x,y):
        delta=diff(x["vm"], y["vm"])
        return dict(events=delta, kib_change=diff(x["kib"], y["kib"]), counter_reset=any(v<0 for v in delta.values()))
    return dict(start_ns=a["mono_ns"], stop_ns=b["mono_ns"], **pair(a,b),
                nodes={n:pair(x,b["nodes"][n]) for n,x in a["nodes"].items() if n in b["nodes"]},
                pool_change=b["pools"] if a["pools"]!=b["pools"] else None)


def page_path(sys,node,kib):
    check(type(node) is int and node >= 0 and type(kib) is int and kib >= 1024 and not kib&(kib-1),
          "invalid node or HugeTLB order")
    return sys/NODE/f"node{node}"/"hugepages"/f"hugepages-{kib}kB"


def page_state(sys,node,kib):
    zone=page_path(sys,node,kib)
    vals=[read(zone/f) for f in ("nr_hugepages","free_hugepages","surplus_hugepages")]
    vals.append(read(sys/"kernel/mm/hugepages"/zone.name/"resv_hugepages"))
    check(all(v and v.isdigit() for v in vals), "unsupported HugeTLB size, NUMA node or reservation interface")
    return dict(zip(("total","free","surplus","reserved"),map(int,vals)))


def plan(node, mib, free_mib, sys=SYS, proc=PROC):
    kib = mib*1024
    check(free_mib>0 and free_mib % mib == 0,"request a multiple of the page size")
    old=page_state(sys,node,kib)
    check(not old["surplus"] and old["total"]>=old["free"],"unstable HugeTLB pool")
    add=max(0, free_mib//mib + old["reserved"] - old["free"])
    local=memory(sys/NODE/f"node{node}"/"meminfo")
    budget=min(local["MemFree"],memory(proc/"meminfo")["MemAvailable"])
    check(not add or add*kib + max(2<<20,local["MemTotal"]//10) <= budget, "insufficient NUMA or system headroom")
    return dict(node=node,page_kib=kib,before=old,target=old["total"]+add,need=free_mib//mib,
                available_kib=budget,boot=read(proc/"sys/kernel/random/boot_id"))


THP = {"enabled":("madvise","never"),"shmem_enabled":("advise","never")}


def policy_path(sys, knob):
    check(knob in THP,"unsupported THP policy")
    return sys/"kernel/mm/transparent_hugepage"/knob


def policy(sys,knob,value):
    state=(read(policy_path(sys,knob)) or "").split()
    modes=[s.strip("[]") for s in state]
    selected,=[s[1:-1] for s in state if s.startswith("[") and s.endswith("]")]
    check(value in modes and value.isidentifier(),"THP policy unavailable")
    return selected


def save(path,record):
    with path.open("x") as log:
        log.write(json.dumps(record)+"\n")
        log.flush()
        os.fsync(log.fileno())


def set_thp(knob,target,path=None,sys=SYS,proc=PROC):
    check(knob in THP and target in THP[knob],"choose madvise for anon, advise for shmem, or never")
    old=policy(sys,knob,target)
    job=dict(boot=read(proc/"sys/kernel/random/boot_id"),knob=knob,before=old,target=target)
    if path:
        check(job["boot"] and policy(sys,knob,target)==old,"THP policy or boot identity unavailable")
        save(path,job)
        if target!=old:
            policy_path(sys,knob).write_text(target+"\n")
        check(policy(sys,knob,target)==target,"THP readback failed, inspect record")
    return job


def restore(record,sys=SYS,proc=PROC):
    check(record["boot"] and record["boot"]==read(proc/"sys/kernel/random/boot_id"),"different host or boot")
    if "knob" in record:
        knob,old=record["knob"],record["before"]
        now=policy(sys,knob,old)
        if old!=now:
            check(record["target"]==now,"changed THP control, refusing to overwrite")
            policy_path(sys,knob).write_text(old+"\n")
        check(policy(sys,knob,old)==old,"THP restore failed")
        return {knob:old}
    node,kib,old=record["node"],record["page_kib"],record["before"]
    cur=page_state(sys,node,kib)
    if cur["total"]==old["total"]:
        return cur
    added=cur["total"]-old["total"]
    check(added>0 and cur["total"]==record["target"] and not cur["surplus"]
          and cur["reserved"]==old["reserved"] and cur["free"]==old["free"]+added,
          "pool changed or in use, drain and inspect before restoring")
    (page_path(sys,node,kib)/"nr_hugepages").write_text(str(old["total"])+"\n")
    now=page_state(sys,node,kib)
    check(now==old,"restore incomplete, keep reservation log")
    return now


def reserve(record,path,sys=SYS,proc=PROC):
    node,kib=record["node"],record["page_kib"]
    old=record["before"]
    check(record["boot"] and old==page_state(sys,node,kib),"invalid or changed inventory")
    save(path,record)
    if record["target"]!=old["total"]:
        (page_path(sys,node,kib)/"nr_hugepages").write_text(str(record["target"])+"\n")
    cur=page_state(sys,node,kib)
    if old["total"]<cur["total"]<record["target"]:
        restore(record | dict(target=cur["total"]),sys,proc)
        raise ValueError("partial reservation rolled back, try smaller pages or pool")
    check(cur["total"]==record["target"] and cur["free"]>=record["need"]+cur["reserved"],
          "reservation unavailable, inspect pool and reservation log")
    return cur


def main():
    p=argparse.ArgumentParser(description=__doc__)
    sub=p.add_subparsers(dest="op", required=True)
    sub.add_parser("inventory")
    q=sub.add_parser("reserve")
    q.add_argument("--node",type=int,required=True)
    q.add_argument("--page-mib",type=int,choices=(2,32,512,1024),required=True)
    q.add_argument("--free-mib",type=int,required=True)
    q.add_argument("--apply",type=Path,metavar="NEW_RECORD")
    q=sub.add_parser("thp")
    q.add_argument("knob",choices=THP)
    q.add_argument("target",choices=("never","madvise","advise"))
    q.add_argument("--apply",type=Path,metavar="NEW_RECORD")
    sub.add_parser("restore").add_argument("record",type=Path)
    args=p.parse_args()
    if args.op=="inventory":
        out=report()
    elif args.op=="thp":
        out=set_thp(args.knob,args.target,args.apply)
    elif args.op=="reserve":
        out=plan(args.node,args.page_mib,args.free_mib)
        if args.apply:
            out["observed"]=reserve(out,args.apply)
    else:
        out=restore(json.loads(args.record.read_text()))
    print(json.dumps(out,sort_keys=True))


if __name__=="__main__":
    os.umask(0o077)
    main()
