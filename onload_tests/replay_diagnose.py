"""Link slow token intervals to their own layer work and to competing decode batches."""
import argparse
import heapq
import json
from pathlib import Path
import sys


def diagnose(report, events, metric="itl", limit=5):
    if not isinstance(report, dict) or ("run" in report and report.get("returncode", 0) != 0):
        raise ValueError("expected a replay result or capture object")
    run = report.get("run", report)
    if (not isinstance(run, dict) or not run.get("run_id")
            or not run.get("layer_trace_enabled") or run.get("status") != "OK"):
        raise ValueError("use a successful replay and its diagnostic layer trace")
    if limit < 1 or metric not in ("itl", "ttft"):
        raise ValueError("expected a positive limit and either itl or ttft")
    replay = run["replay"]
    origin = replay["run_start_ns"]
    layers = run["workload"]["layers"]
    by_request = {r["request_id"]: r for r in replay["per_request"]}
    progress = dict.fromkeys(by_request, 0)

    def intervals():
        for row in run["replay"]["per_request"]:
            ends = row["token_ms"]
            pairs = [(row["arrival_ms"], ends[0])] if metric == "ttft" else zip(ends, ends[1:])
            for step, (start, end) in enumerate(pairs, start=int(metric == "itl")):
                yield end - start, row["request_id"], step, round(start * 1e6), round(end * 1e6)

    tails = [
        dict(request_id=rid, step=step, latency_ms=duration, start_ns=start, end_ns=end,
             own_batch_ns=0, other_batch_ns=0, slowest_own_layer=None, own_layer_phases_ns={},
             phases_complete=True, transfer_deltas={})
        for duration, rid, step, start, end in heapq.nlargest(limit, intervals())
    ]
    opened, previous_end, completed = None, 0, 0
    for record in events:
        if (not isinstance(record, dict) or record.get("run_id") != run["run_id"]
                or record.get("clock") != "monotonic_ns"):
            raise ValueError("layer trace belongs to a different replay or clock")
        if origin != record["run_start_ns"]:
            raise ValueError("layer trace time origin differs from replay")
        start = record["start_ns"] - origin
        key = (record["layer"], start, [(r["request_id"], r["step"]) for r in record["requests"]])
        if record["event"] == "layer_start":
            if opened is not None or start < previous_end:
                raise ValueError("overlapping or incomplete layer trace")
            opened = key
            continue
        if record["event"] != "layer_end" or record.get("status") != "ok" or opened != key:
            raise ValueError("missing, failed or mismatched layer event")
        end = record["end_ns"] - origin
        if end < start:
            raise ValueError("invalid layer interval")
        phases = {k: record.get(k) for k in ("planning_ns", "onload_ns", "attention_ns", "verification_ns")}
        if report.get("decode_writeback"):
            phases["writeback_ns"] = record["writeback_ns"]
        timed = [n for n in phases.values() if n is not None]
        if any(type(n) is not int or n < 0 for n in timed) or sum(timed) > end - start:
            raise ValueError("invalid layer phase durations for wall interval")
        counters = record.get("transfer_deltas") or {}
        if not isinstance(counters, dict) or any(type(n) is not int or n < 0 for n in counters.values()):
            raise ValueError("invalid transfer counter delta")
        previous_end, opened, completed = end, None, completed + 1
        selections = {(r["request_id"], r["step"]): r for r in record["requests"]}
        if not selections or len({r["request_id"] for r in record["requests"]}) != len(record["requests"]):
            raise ValueError("empty or duplicate request selection in layer trace")
        for rid, step in selections:
            if rid not in progress or (step, record["layer"]) != divmod(progress[rid], layers):
                raise ValueError("out-of-order or unknown request in layer trace")
            row = by_request[rid]
            tokens = row["token_ms"]
            if step >= len(tokens):
                raise ValueError("trace contains a step after the final token")
            lower_ms = tokens[step - 1] if step else row["arrival_ms"]
            if start < round(lower_ms * 1e6) or end > round(tokens[step] * 1e6):
                raise ValueError("layer work falls outside its request token interval")
            progress[rid] += 1
        for tail in tails:
            overlap = min(end, tail["end_ns"]) - max(start, tail["start_ns"])
            if overlap <= 0:
                continue
            selection = selections.get((tail["request_id"], tail["step"]))
            if selection is None:
                tail["other_batch_ns"] += overlap
                continue
            tail["own_batch_ns"] += overlap
            for phase, value in phases.items():
                if value is None:
                    tail["phases_complete"] = False
                else:
                    totals = tail["own_layer_phases_ns"]
                    totals[phase] = totals.get(phase, 0) + value
            for name, value in counters.items():
                totals = tail["transfer_deltas"]
                totals[name] = totals.get(name, 0) + value
            slow = tail["slowest_own_layer"]
            if slow is None or slow["interval_overlap_ns"] < overlap:
                keys = (*phases, "issued_shards", "selected_onload_bytes", "transfer_deltas")
                tail["slowest_own_layer"] = dict(layer=record["layer"], batch_size=len(selections),
                                                 request_miss_rows=selection["miss_rows"],
                                                 interval_overlap_ns=overlap,
                                                 **{k: record.get(k) for k in keys})
    expected = sum(replay["batches_by_size"].values()) * layers
    if (opened is not None or completed != expected
            or any(n != len(by_request[rid]["token_ms"]) * layers for rid, n in progress.items())):
        raise ValueError("trace does not cover all completed layers")
    for tail in tails:
        duration = tail.pop("end_ns") - tail.pop("start_ns")
        tail["outside_layers_ns"] = duration - tail["own_batch_ns"] - tail["other_batch_ns"]
        residual = tail["own_batch_ns"] - sum(tail["own_layer_phases_ns"].values())
        if residual < 0:
            raise ValueError("layer phases exceed their traced wall interval")
        tail["other_own_layer_ns"] = residual if tail.pop("phases_complete") else None
    return {"metric": metric, "completed_layers": completed, "tails": tails}


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--result", type=Path, required=True, help="replay JSON or capture JSON")
    p.add_argument("--trace", type=Path, required=True)
    p.add_argument("--metric", choices=("itl", "ttft"), default="itl")
    p.add_argument("--limit", type=int, default=5)
    args = p.parse_args(argv)
    try:
        with args.trace.open() as records:
            result = diagnose(json.loads(args.result.read_text()), (json.loads(line) for line in records),
                              args.metric, args.limit)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(str(exc), file=sys.stderr)
        return 2
    print(json.dumps(result, allow_nan=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
