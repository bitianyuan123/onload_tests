"""Bound per-SQ posted-to-observed WR occupancy. Require a complete one-PID trace."""
import argparse
import json
import re
from collections import Counter, defaultdict
from pathlib import Path


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


MARK = re.compile(r"\[URMA_NATIVE_READ_(ROUTES|QUEUE|FLIGHT|FLIGHT_INCOMPLETE)\]\s+(.*)")
PAIR = re.compile(r"\b(\w+)=([0-9]+)\b")


def scan(lines):
    routes, queues, flights = {}, {}, {}
    for line in lines:
        match = MARK.search(line)
        if not match:
            continue
        kind, text = match.groups()
        check(kind != "FLIGHT_INCOMPLETE", "missing CQ observation")
        params = PAIR.findall(text)
        row = {k: int(v) for k, v in params}
        check(len(row) == len(params), "duplicate field")
        key = row["batch"]
        records = routes
        if kind != "ROUTES":
            key = key, row["rail"], row["jetty"]
            records = queues if kind == "QUEUE" else flights
        check(key not in records, "duplicate record or multiple issuer PIDs")
        records[key] = row
    check(routes and flights and queues.keys() == flights.keys(), "missing queues or flight rows")
    check(set(k[0] for k in flights) == set(routes) == set(range(len(routes))),
          "truncated batch series or mixed issuers")
    return routes, queues, flights


def analyze(lines, *, warmup, batches, ring=None, expected=None):
    routes, queues, flights = scan(lines)
    check(batches > 0 and warmup >= 0 and len(routes) == batches + warmup, "wrong READ count")
    totals = defaultdict(Counter)
    by_sq = defaultdict(Counter)
    for key, f in flights.items():
        batch, rail, sq = key
        q = queues[key]
        check(all(q[k] == f[k] for k in ("posts", "wrs", "window_ns", "cqe_lo_wr_ns", "cqe_hi_wr_ns")),
              "flight and queue disagree")
        w, wr = f["window_ns"], f["wrs"]
        check(0 < f["posts"] <= wr and w > 0 and f["ring"] in (0, 1), "bad queue counts")
        check(not f["ring"] or q["pipeline"] == 1, "ring without pipeline")
        check(0 <= f["peak_lo_wr"] <= f["peak_hi_wr"] <= wr and
              0 <= f["empty_lo_ns"] <= f["empty_hi_ns"] <= w and
              0 <= f["cqe_lo_wr_ns"] <= f["cqe_hi_wr_ns"], "impossible flight bounds")
        for side, opposite in (("lo", "hi"), ("hi", "lo")):
            busy = w - f["empty_" + opposite + "_ns"]
            check(busy <= f["cqe_" + side + "_wr_ns"] <= busy * f["peak_" + side + "_wr"],
                  "WR integral outside busy-time bound")
        tally = totals[batch]
        check(not tally or tally["window_ns"] == w, "inconsistent batch clock")
        tally["window_ns"] = w
        tally.update(wrs=wr, posts=f["posts"])
        if batch < warmup:
            continue
        if ring is not None:
            check(f["ring"] == ring, "requested ring mode not exercised on every measured SQ")
        t = by_sq[rail, sq]
        t.update(posts=f["posts"], wrs=wr, sampled=1, ring_posts=f["ring"] * f["posts"], window_ns=w)
        for side in ("lo", "hi"):
            name = "peak_" + side + "_wr"
            t[name] = max(t[name], f[name])
            for name in ("cqe_" + side + "_wr_ns", "empty_" + side + "_ns"):
                t[name] += f[name]
    for i, r in routes.items():
        check(all(totals[i][k] == r[k] for k in ("wrs", "posts")), "partial per-SQ trace")
    sums = {k: sum(totals[i][k] for i in range(warmup, len(routes))) for k in ("wrs", "posts")}
    if expected is not None:
        check(sums == expected, "different SDK WR/post totals")
    rows = []
    for (rail, sq), t in sorted(by_sq.items()):
        report = dict(rail=rail, jetty=sq, **t)
        for side in ("lo", "hi"):
            report["mean_" + side + "_wr"] = t["cqe_" + side + "_wr_ns"] / t["window_ns"]
            report["empty_" + side + "_fraction"] = t["empty_" + side + "_ns"] / t["window_ns"]
        rows.append(report)
    return dict(batches=batches, skipped=warmup, **sums, queues=rows, scope="per-batch active SQ only")


def from_sdk(doc):
    check(doc["schema"] == "bw20-linear-656" and not doc["diag_seconds"]
          and doc["settings"]["QUEUE_STATS"] and doc["settings"]["TRACE"],
          "use a single shape, no repeated diagnostic loop")
    from bw20_linear import Shape, WARMUP, audit
    shape = Shape(**doc["shape"])
    audit(doc, shape)
    check(len(doc["samples"]) == shape.windows, "missing samples")
    return dict(warmup=WARMUP * len(shape.slices), batches=shape.windows * len(shape.slices),
                expected={k: sum(s["native"][k] for s in doc["samples"]) for k in ("wrs", "posts")})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--sdk", type=Path)
    group.add_argument("--batches", type=int)
    parser.add_argument("--warmup", type=int, default=0)
    parser.add_argument("--ring", type=int, choices=(0, 1))
    parser.add_argument("--out", type=Path, required=True)
    a = parser.parse_args()
    cfg = from_sdk(json.loads(a.sdk.read_bytes())) if a.sdk else dict(warmup=a.warmup, batches=a.batches)
    with a.log.open(errors="replace") as log:
        result = analyze(log, ring=a.ring, **cfg)
    with a.out.open("x") as out:
        json.dump(result, out, allow_nan=False, indent=2)


if __name__ == "__main__":
    main()
