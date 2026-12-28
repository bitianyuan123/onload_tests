"""Reproduce the sanitized evidence table from the specific electric BW8 delivery."""
import argparse
from collections import Counter
import csv
import hashlib
import math
from pathlib import Path
import re
from statistics import median

ROW = re.compile(r"^(\d+)-\s+([\w,]+)\s+(\w+)\s+P=(\d+) J=(\d+) T=(\d+) D=(\d+) rows=(\d+) st=(\d+) b=(\d+) "
                 r"\|\s+([\d.]+) GB/s\s+([\d.]+) MWr/s act=\s*([\d.]+)s cpu=\s*([\d.]+)ns/WR .*ver=(\w+).*\[(.*?)\]$")
WIDTH = {**dict.fromkeys([*range(9013,9022),9434,9435],1048576),9411:64,9421:1168,9422:2320,9423:4096}


def parse(lines):
    section, seen = "", set()
    for line_no, line in enumerate(lines,1):
        if line.startswith("=== ./"):
            section = line[6:-4]
        if section not in ("native-matrix.tsv","native-matrix-B-write.tsv") or not re.match(r"^\d+-",line):
            continue
        if line.endswith("NO RESULT"):
            continue
        match = ROW.fullmatch(line)
        if not match:
            raise ValueError(f"unparsed trial at {line_no}")
        num, paths, route, p, j, t, d, rows, st, b, rate, mwr, act, cpu, ver, rates = match.groups()
        trial,p,j,t,d,rows,st,b=map(int,(num,p,j,t,d,rows,st,b))
        write=9045 <= trial <= 9059
        if trial in seen or write != ("-B-write" in section) or ver!="True":
            raise ValueError(f"ambiguous issuer at {line_no}")
        seen.add(trial)
        width=WIDTH.get(trial,584)
        group=(1,2,4,8,13)[(trial-9045)%5] if write else 1
        wr_per_batch=math.ceil(rows/group)
        payload=width*rows*st*b*p
        parts=list(map(float,rates.split()))
        if len(parts)!=(p if p>1 else 0) or p!=len(paths.split(",")):
            raise ValueError(f"missing flow at {line_no}")
        bound=p*(min(parts)+.005) if parts else None
        yield dict(line=line_no,trial=trial,op="WRITE" if write else "READ",aliases=paths,route=route,
                   processes=p,total_SQ=p*j,total_threads=p*t,total_depth=p*d,rows_each=rows,steps=st,
                   burst=b,width_inferred=width,group_inferred=group,total_scheduled_bytes=payload,
                   reported_GBps=rate,reported_MWR_s=mwr,act_s=act,cpu_ns_wr=cpu,
                   cpu_ns_row_est=round(float(cpu)*wr_per_batch/rows,3),flow_GBps=rates,
                   wall_ceiling_if_equal_bytes=round(bound,4) if parts else "",
                   exceeds_ceiling=int(float(rate)-.005 > bound+1e-9) if parts else "",
                   sum_matches=int(abs(sum(parts)-float(rate)) <= .005*(p+1)+1e-9) if parts else "")


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("archive",type=Path)
    ap.add_argument("--out",type=Path)
    args=ap.parse_args()
    raw=args.archive.read_bytes()
    lines=raw.decode().splitlines()
    results=list(parse(lines))
    if not results or len(results)!=len(set(r["trial"] for r in results)):
        raise ValueError("missing or duplicate trials")
    if args.out:
        with args.out.open("x",newline="") as file:
            out=csv.DictWriter(file,list(results[0]),lineterminator="\n")
            out.writeheader()
            out.writerows(results)
    print("archive",hashlib.sha256(raw).hexdigest(),len(lines),"lines")
    print("sparse",len(results),Counter(r["op"] for r in results))
    multi=[r for r in results if r["processes"]>1]
    print("multi",len(multi),"matches sum",sum(r["sum_matches"] for r in multi),
          "violations",sum(r["exceeds_ceiling"] for r in multi))
    for k in (9016,9025,9067,9070,9440):
        item=next(r for r in results if r["trial"]==k)
        print(k,item["reported_GBps"],item["flow_GBps"],item["wall_ceiling_if_equal_bytes"])
    for side in ("A","B"):
        pairs=re.findall(r"^([a-f0-9]{64})\s+"+("electric" if side=="A" else side)+r"-raw/t(\d+)-"+side+r"/summary.json$", "\n".join(lines),re.M)
        print(side,len(pairs),"empty",sum(x==hashlib.sha256(b"").hexdigest() for x,_ in pairs),
              "missing sparse",sorted({r["trial"] for r in results}-{int(v) for _,v in pairs}))
    hashes=re.findall(r"^([a-f0-9]{64})  run/", "\n".join(lines),re.M)
    print("DS hashes",len(hashes),"empty",hashes.count(hashlib.sha256(b"").hexdigest()))
    sets=[list(map(float,x.split(", "))) for x in re.findall(r"^B-\w+ \[([\d., ]+)\] cv","\n".join(lines),re.M)]
    cross,local=map(median,sets)
    print("NUMA cross/local",cross,local,local/cross)
    print("anchors",sum(bool(re.match(r"^t\d+-A dev=",s)) for s in lines),
          "DS pass rows including superseded",sum(bool(re.search(" (worker|client) .* pass$",s)) for s in lines))


if __name__ == "__main__":
    main()
