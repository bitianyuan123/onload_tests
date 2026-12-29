"""Audit a dedicated issuer's DS READ policy log. Never export source addresses."""
import argparse
from collections import Counter
import json
from pathlib import Path
import re

from bw5_native import check


def audit(lines, limit, serial_max, trace=False):
    totals = Counter()
    counts = Counter()
    peak = 0
    for line in lines:
        _, found, record = line.partition("[URMA_NATIVE_READ_SQ_LIMIT]")
        if not found:
            continue
        data = dict((key, int(value)) for key, value in re.findall(r"(\w+)=(\d+)\b", record))
        check(data["limit"] == limit and data["serial_max"] == serial_max, "issuer policy mismatch")
        width, pieces = data["width"], data["pieces"]
        check(0 < width <= (limit or 128) and 0 < data["peak"] <= (limit or 65536)
              and pieces > 0 and data["serial"] in (0, 1)
              and (not data["serial"] or pieces <= serial_max), "invalid chain, credits or serial choice")
        if trace:
            check(0 <= data["aligned1024"] <= data["aligned64"] <= data["row_wrs"] <= pieces
                  and 0 <= data["cross64k"] <= data["row_wrs"], "inconsistent alignment")
            for k in ("row_wrs", "aligned64", "aligned1024", "cross64k"):
                totals[k] += data[k]
        peak = max(peak, data["peak"])
        key = (pieces, width, data["depth"], data["lanes"], data["serial"])
        counts[key] += 1
    check(counts, "missing issuer evidence")
    return dict(limit=limit, serial_max=serial_max, sampled_records=sum(counts.values()), peak_held_wr=peak,
                traced_alignment=dict(totals), shapes=[dict(pieces=p, width=w, depth=d, lanes=q,
                serial=s, records=n) for (p,w,d,q,s),n in sorted(counts.items())])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--limit", type=int, required=True)
    parser.add_argument("--serial-max", type=int, required=True)
    parser.add_argument("--trace", action="store_true")
    args = parser.parse_args()
    with args.log.open(errors="replace") as fp:
        print(json.dumps(audit(fp, args.limit, args.serial_max, args.trace), sort_keys=True))
