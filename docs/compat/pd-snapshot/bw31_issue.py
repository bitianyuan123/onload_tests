"""Merge simultaneous Client READs by physical Jetty, relative to CQ observation in one process."""

import argparse
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

import bw24_flight
from bw24_flight import check


PREFIX = "[URMA_NATIVE_READ_CHAIN_EDGE] "
EDGE = re.compile(
    r"batch=(\d+) seq=(\d+) rail=(\d+) jetty=(\d+) shard=(\d+) start=(\d+) "
    r"finish=(\d+) returned=(\d+) wrs=(\d+) groups=((?:\d+/\d+,)+)$"
)


def sweep(changes):
    live = 0
    prev = None
    busy = area = peak = 0
    for now, delta in sorted(changes.items()):
        if live:
            peak = max(peak, live)
            busy += now - prev
            area += (now - prev) * live
        live += delta
        check(live >= 0, "unmatched completion")
        prev = now
    check(live == 0, "unmatched submit")
    return dict(peak=peak, busy_ns=busy, area_ns=area)


def bounds(pair, window):
    low, high = (sweep(side) for side in pair)
    for metric in ("busy_ns", "area_ns", "peak"):
        check(low[metric] <= high[metric], "invalid bounds")
    check(high["busy_ns"] <= window, "flight outside READ intervals")
    return dict(
        mean_wr=[side["area_ns"] / window for side in (low, high)],
        empty_fraction=[1 - side["busy_ns"] / window for side in (high, low)],
        peak_wr=[side["peak"] for side in (low, high)],
    )


def analyze(stream, *, warmup, batches, expected=None, active_sqs=None):
    legacy = []
    seen = set()
    per_read_sq = defaultdict(Counter)
    per_batch = {}
    events = defaultdict(lambda: (Counter(), Counter()))
    shards = {}
    for line in stream:
        if PREFIX not in line:
            if bw24_flight.MARK.search(line):
                legacy.append(line)
            continue
        parsed = EDGE.fullmatch(line.split(PREFIX, 1)[1].strip())
        check(parsed, "truncated chain record")
        batch, seq, rail, jetty, shard, start, end, returned, wrs = map(int, parsed.groups()[:-1])
        check((batch, seq) not in seen, "duplicate chain")
        seen.add((batch, seq))
        check(0 < start <= end <= returned and 0 < wrs <= 128, "invalid WR times or count")
        begin, stop = per_batch.get(batch, (start, returned))
        per_batch[batch] = min(start, begin), max(returned, stop)
        key = rail, jetty
        check(shards.setdefault(key, shard) == shard, "JFC shard changed")
        tally = per_read_sq[batch, rail, jetty]
        tally.update(posts=1, wrs=wrs)
        remaining = wrs
        for group in parsed.groups()[-1].rstrip(",").split(","):
            at, n = map(int, group.split("/"))
            check(0 < n <= remaining and start <= at <= returned, "impossible CQ observation")
            remaining -= n
            tally.update(cqe_lo_wr_ns=n * max(0, at - end), cqe_hi_wr_ns=n * (at - start))
            if batch >= warmup:
                for side, t in zip(events[key], (end, start)):
                    if at > t:
                        side[t] += n
                        side[at] -= n
        check(not remaining, "incomplete CQ observations")
    ref = bw24_flight.analyze(legacy, warmup=warmup, batches=batches, expected=expected)
    routes, queues, flights = bw24_flight.scan(legacy)
    check(per_read_sq.keys() == flights.keys(), "unmatched SQ traces")
    if active_sqs is not None:
        check(len(events) == active_sqs, "inactive, replaced or extra Jetty")
    for key, totals in per_read_sq.items():
        earliest, last = per_batch[key[0]]
        check(last - earliest == flights[key]["window_ns"], "READ interval changed")
        if "shard" in queues[key]:
            check(queues[key]["shard"] == shards[key[1:]], "inconsistent JFC shard")
        check(all(flights[key][k] == n for k, n in totals.items()), "chain and SQ totals disagree")
    windows = Counter()
    for i, route in routes.items():
        check(all((i, j) in seen for j in range(route["posts"])), "missing sequence number")
        left, right = per_batch[i]
        if i >= warmup:
            windows[left] += 1
            windows[right] -= 1
    span = sweep(windows)
    duration = span["busy_ns"]
    check(duration > 0, "no measured interval")
    combined = Counter(), Counter()
    queues = []
    for (rail, jetty), pair in sorted(events.items()):
        for all_sq, sq in zip(combined, pair):
            all_sq.update(sq)
        queues.append(dict(rail=rail, jetty=jetty, shard=shards[rail, jetty], **bounds(pair, duration)))
    return dict(
        scope="one issuer PID, union of first post to last wait per READ, completion at CQ observation",
        batches=batches, skipped=warmup, posts=ref["posts"], wrs=ref["wrs"], active_ns=duration,
        elapsed_ns=max(windows) - min(windows), mean_active_reads=span["area_ns"] / duration,
        peak_active_reads=span["peak"], all_sqs=bounds(combined, duration), queues=queues,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--sdk", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    sdk = json.loads(args.sdk.read_bytes())
    settings = sdk["settings"]
    check(settings.get("FLIGHT_EDGES") == 1, "SDK manifest did not enable flight edges")
    with args.log.open(errors="replace") as stream:
        report = analyze(stream, active_sqs=settings["JETTIES"] * settings["rails"], **bw24_flight.from_sdk(sdk))
    with args.out.open("x") as out:
        json.dump(report, out, allow_nan=False, indent=2)
