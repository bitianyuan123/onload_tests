"""Validate UMMU registration histograms or model address reuse in a single-context BW17 plan."""
import argparse
from collections import OrderedDict
import json
from pathlib import Path
import re

import bw15_limit
import bw17_layout
from urma_topology import check


def mappings(text):
    check(text.count(":BW17_MAP_READY:") == text.count(":BW17_MAP_END:") == 1 and
          text.index(":BW17_MAP_READY:") < text.index(":BW17_MAP_END:"), "incomplete mapping capture")
    check(not re.search(r"(?i)\b(lost|dropped|errors?|warning|invalid)\b", text), "mapping capture failed or lost events")
    totals = {}
    hist = {"mapped_bytes":{}, "calls":{}, "successful":{}}
    for line in text.splitlines():
        if not line.startswith("@"):
            continue
        m = re.fullmatch(r"@(\w+)(?:\[(\d+)\])?:\s*(\d+)", line.strip())
        check(m is not None, "unexpected BPF output")
        name, key, value = m.groups()
        if name in hist:
            check(key and int(key) not in hist[name], "bad map bucket")
            hist[name][int(key)] = int(value)
        else:
            check(name in ("registrations","finished") and key is None and name not in totals, "unrecognized map")
            totals[name] = int(value)
    check(0 < totals.get("registrations",0) == totals.get("finished"), "unpaired registration")
    sizes = hist["mapped_bytes"]
    check(sizes and sizes.keys()==hist["calls"].keys() and hist["calls"] == hist["successful"],
          "missing UMMU maps, mismatched returns or another registration path")
    for size,n in sizes.items():
        check(size in (4096,16384,65536,2<<20,32<<20,512<<20,1<<30,16<<30) and n % size == 0
              and n//size >= hist["calls"][size] > 0, "inconsistent mapping sizes")
    return dict(registrations=totals["finished"], calls=hist["calls"], mapped_bytes=sizes,
                mapped_units={k:n//k for k,n in sizes.items()}, scope="successful_map_operations_not_distinct_pages")


def warm_misses(seq, capacity):
    lru = OrderedDict()
    misses = 0
    for lap in range(2):
        for page in seq:
            if page in lru:
                lru.move_to_end(page)
            else:
                misses += lap
                if len(lru)==capacity:
                    lru.popitem(last=False)
                lru[page]=None
    return misses


def model(argv):
    a = bw15_limit.parser().parse_args(argv)
    bw15_limit.geometry(a)
    check(a.page_kib and a.rows//len(a.paths.split(",")) == 4096 and a.schedule=="ring" and
          a.burst==2 and a.mode=="stream", "expected bw17_pages.py input")
    pos=bw17_layout.positions(a.slots,a.page_kib,a.page_count,a.unique_rows,a.page_order,a.seed)
    plan=bw17_layout.expected(a.slots,a.page_kib,a.page_count,a.unique_rows,a.page_order,a.seed)
    pos=pos*(4096//len(pos))
    width=4096//a.queues
    out={}
    for kib in (4,64,2048,32768,524288,1048576):
        ref=[x//kib for x in pos]
        lanes=[ref[i:i+width] for i in range(0,len(pos),width)]
        out[kib]=dict(distinct=len(set(ref)), per_sq=[len(set(s)) for s in lanes],
                      serial_lru_misses={n:warm_misses(ref,n) for n in (512,1024,2048)},
                      private_sq_lru_misses={n:sum(warm_misses(s,n) for s in lanes) for n in (512,1024,2048)})
    return dict(trial=a.trial,plan=plan,assumption="aligned_source_synthetic_lru_not_pmu",references=4096,
                by_page_kib=out)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode", choices=("model","maps"))
    p.add_argument("input",type=Path)
    args=p.parse_args()
    if args.mode=="maps":
        print(json.dumps(mappings(args.input.read_text())))
    else:
        with args.input.open() as work:
            for line in work:
                print(json.dumps(model(json.loads(line)["argv"]),separators=(",",":")))
