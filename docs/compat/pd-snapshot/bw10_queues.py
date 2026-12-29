"""Reduce one issuer's diagnostic log. Include all batches in a deliberately isolated run."""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import re

from bw5_native import check
from bw9_sync import quantiles

FIELDS = set("batch pipeline rail jetty posts wrs window_ns held_wr_ns cqe_lo_wr_ns cqe_hi_wr_ns "
             "gap_ns max_gap_ns gaps head_ns tail_ns".split())


def parse(lines, n, wrs, posts, queues, pipeline):
    by_batch = defaultdict(dict)
    for line in lines:
        check("[URMA_NATIVE_READ_QUEUE_INCOMPLETE]" not in line, "incomplete trace")
        if "[URMA_NATIVE_READ_QUEUE]" not in line:
            continue
        pairs = re.findall(r"(\w+)=(\d+)(?=\s|$)",line.partition("[URMA_NATIVE_READ_QUEUE]")[2])
        row = {k:int(v) for k,v in pairs}
        check(len(row) == len(pairs) and 0 <= row.pop("shard", 0) < 8 and set(row) == FIELDS,
              "malformed SQ counters")
        lanes = by_batch[row["batch"]]
        key = row["rail"],row["jetty"]
        check(key not in lanes and row["pipeline"] == pipeline, "repeated SQ or fallback")
        check(0 < row["posts"] <= row["wrs"] and row["window_ns"] > 0, "empty SQ")
        cap = row["window_ns"] * row["wrs"]
        check(row["cqe_lo_wr_ns"] <= row["cqe_hi_wr_ns"] <= cap and row["held_wr_ns"] <= cap,
              "impossible queue integral")
        check(row["max_gap_ns"] <= row["gap_ns"] and row["gaps"] < row["posts"]
              and row["head_ns"]+row["tail_ns"]+row["gap_ns"] <= row["window_ns"],
              "impossible SQ occupancy")
        lanes[key] = row
    check(n > 0 and len(by_batch)==n and max(by_batch)-min(by_batch)==n-1, "missing, mixed or extra batches")
    samples = []
    for seq, lanes in sorted(by_batch.items()):
        rows = list(lanes.values())
        check(len(rows)==queues and len({r["window_ns"] for r in rows})==1, "incorrect active SQ count or clock")
        def total(key):
            return sum(r[key] for r in rows)
        check(total("wrs")==wrs and total("posts")==posts, "unexpected batch geometry")
        ns = rows[0]["window_ns"]
        samples.append(dict(batch=seq,window_ns=ns,held_wr_ns=total("held_wr_ns"),
                            cqe_lo_wr_ns=total("cqe_lo_wr_ns"),cqe_hi_wr_ns=total("cqe_hi_wr_ns"),
                            gap_ns=total("gap_ns"),max_gap_ns=max(r["max_gap_ns"] for r in rows),
                            head_ns=max(r["head_ns"] for r in rows),tail_ns=max(r["tail_ns"] for r in rows)))
    wall = sum(s["window_ns"] for s in samples)
    def mean(key):
        return sum(s[key] for s in samples) / wall
    return dict(batches=n, first_batch=min(by_batch), pipeline=pipeline, queues=queues,
                wrs=wrs*n,posts=posts*n,summed_batch_ns=wall,mean_held_wr=mean("held_wr_ns"),
                cqe_observation_wr_bounds=[mean("cqe_lo_wr_ns"),mean("cqe_hi_wr_ns")],
                gap_fraction=mean("gap_ns")/queues, window_ns=quantiles([s["window_ns"] for s in samples]),
                max_gap_ns=max(s["max_gap_ns"] for s in samples),
                worst_gaps=sorted(samples,key=lambda s:-s["max_gap_ns"])[:5])


if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("log",type=Path)
    for item in ("batches","wrs","posts","queues","pipeline"):
        p.add_argument("--"+item,required=True,type=int)
    args=p.parse_args()
    check(args.pipeline in (0,1), "unknown pipeline")
    digest=hashlib.sha256()
    def lines():
        with args.log.open("rb") as f:
            for line in f:
                digest.update(line)
                yield line.decode(errors="replace")
    result=parse(lines(),args.batches,args.wrs,args.posts,args.queues,args.pipeline)
    print(json.dumps(result|dict(source_sha256=digest.hexdigest()),allow_nan=False))
