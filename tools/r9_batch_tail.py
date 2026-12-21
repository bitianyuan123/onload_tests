"""Reconstruct distinct full-batch token intervals by KV page boundary, without exporting the trace."""

import argparse
from collections import Counter
import json
import math
from pathlib import Path
from statistics import median


def _summary(ns):
    ordered = sorted(ns)
    result = {"samples": len(ns)}
    if ns:
        result["p50_ms"] = median(ordered) / 1e6
    if len(ns) >= 1000:
        index = (len(ns) - 1) * .99
        left = math.floor(index)
        result["p99_ms"] = (ordered[left] + (ordered[left + 1] - ordered[left]) * (index - left)) / 1e6
    return result


def _tail(gaps, count):
    if not count:
        return None
    cutoff = sorted(duration for duration, _ in gaps)[-count]
    above = [b for duration, b in gaps if duration > cutoff]
    tied = [b for duration, b in gaps if duration == cutoff]
    remaining = count - len(above)
    return dict(samples=count, boundary_min=sum(above) + max(0, remaining - tied.count(False)),
                boundary_max=sum(above) + min(remaining, sum(tied)))


def analyze(run):
    work, replay = run["workload"], run["replay"]
    steady = replay["steady_decode"]
    spans, warm = steady["intervals"], steady["warmup_steps"]
    batch, page = run["batch_size"], run["shape"]["page_rows"]
    if run["status"] != "OK" or not run["decode_writeback"] or run["verify"]:
        raise ValueError("expected a successful, timed, growing-history replay")
    if spans["rotated"]["samples"] or spans["admit_or_release"]["samples"]:
        raise ValueError("rotated or changing batches require a per-batch trace")
    times = Counter()
    ids = set()
    for row in replay["per_request"]:
        ticks = [round(t * 1e6) for t in row["token_ms"]]
        if row["request_id"] in ids or len(ticks) != work["steps"] or any(b <= a for a, b in zip(ticks, ticks[1:])):
            raise ValueError("incomplete or duplicate token times")
        ids.add(row["request_id"])
        for i in range(warm + 1, len(ticks)):
            times[ticks[i - 1], ticks[i], i + 1] += 1
    if len(ids) != work["requests"] or not times or set(times.values()) != {batch}:
        raise ValueError("expected synchronized full batches")
    gaps = [(end - start, (work["context_rows"] + step) % page == 0) for start, end, step in times]
    recorded = spans["same_batch"]
    if (recorded["samples"] != len(gaps) or recorded["tokens"] != batch * len(gaps)
            or recorded["elapsed_ns"] != sum(t for t, _ in gaps)):
        raise ValueError("distinct batch intervals disagree with the replay clock")
    boundary = [t for t, b in gaps if b]
    phase = {True: _summary(boundary), False: _summary([t for t, b in gaps if not b])}
    histogram = replay.get("miss_histogram_by_step")
    if histogram is not None:
        if len(histogram) != work["steps"]:
            raise ValueError("missing shadow miss counts")
        grouped = {True: Counter(), False: Counter()}
        for i in range(warm + 1, len(histogram)):
            grouped[(work["context_rows"] + i + 1) % page == 0].update(histogram[i])
        for b, counts in grouped.items():
            if sum(counts.values()) != phase[b]["samples"] * batch * work["layers"]:
                raise ValueError("shadow miss counts differ from the schedule")
            if counts:
                phase[b]["shadow_misses_per_request_layer"] = sum(int(k) * v for k, v in counts.items()) / sum(counts.values())
    return dict(arm=run["residency_arm"], seed=work["seed"], diagnostic=run["layer_trace_enabled"],
                page_rows=page, batch_size=batch, intervals=_summary([t for t, _ in gaps]),
                boundary=phase[True], ordinary=phase[False],
                slowest_one_percent=_tail(gaps, math.ceil(len(gaps) / 100)),
                slowest_boundary_count=_tail(gaps, len(boundary)))


def _runs(path):
    if path.suffix == ".json":
        yield json.loads(path.read_bytes())
        return
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            item = json.loads(line)
            row = item.get("result", item)
            if "replay" in row and not row["verify"]:
                yield row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="+", type=Path)
    for i, path in enumerate(parser.parse_args().inputs, 1):
        found = False
        for j, run in enumerate(_runs(path), 1):
            print(json.dumps(dict(input_index=i, run_index=j, **analyze(run)), allow_nan=False))
            found = True
        if not found:
            raise ValueError(f"no timed replays in input {i}")


if __name__ == "__main__":
    main()
