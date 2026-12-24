"""Profile private append replays. Only the sibling fields within each foreground breakdown add up."""

import argparse
from collections import Counter
import heapq
import json
from pathlib import Path
import re

from .replay_diagnose import diagnose
from .replay_workload import _quantiles
from .step_policy import check

PHASES = ("planning_ns", "onload_ns", "attention_ns", "writeback_ns", "verification_ns")
FOREGROUND = ("pack_ns", "d2h_submit_ns", "d2h_wait_ns", "write_wall_ns")
TRANSPORT = ("plan_ns", "post_ns", "cq_wait_ns", "cq_process_ns", "visible_ns")
SEAL = ("seal_queue_ns", "seal_exchange_ns", "owner_commit_ns", "seal_wait_ns",
        "seal_calls", "sealed_bytes", "backpressure_events")
COUNTS = ("batches", "parallel_batches", "writes", "written_bytes", "posts", "wrs", "sges", "completions",
          "native_single_calls", "native_single_hits", "native_single_polls", "d2h_calls")
IN_LAYER = (*FOREGROUND, *TRANSPORT, *COUNTS, "write_cpu_ns", "write_ns", "write_queue_ns")
LIFETIME = ("reserve_ns", "drain_ns", "reservations", "releases", "control_calls", "verified_bytes")
READ = ("cq_wait_ns", "visible_ns", "bytes", "wrs", "posts")


def _counters(raw, keys):
    check(isinstance(raw, dict) and all(type(raw.get(k, 0)) is int and raw.get(k, 0) >= 0 for k in keys),
          "invalid append counters")
    return Counter({k: raw.get(k, 0) for k in keys})


def _batch(rows, stride, rails, workers):
    first, last = rows[0], rows[-1]
    cohort = [(r["request_id"], r["step"]) for r in first["requests"]]
    sample = Counter(wall_ns=last["end_ns"] - first["start_ns"], requests=len(cohort))
    for row in rows:
        check([(q["request_id"], q["step"]) for q in row["requests"]] == cohort, "changed batch cohort")
        a, b = row["delta_interval_ns"]
        check(row["start_ns"] <= a <= b <= row["end_ns"] and b - a <= row["writeback_ns"],
              "invalid append interval")
        delta = row.get("append_delta")
        check(isinstance(delta, dict) and all(type(v) is int and v >= 0 for v in delta.values())
              and not delta.get("step_rpcs") and not delta.get("quarantined"), "invalid per-layer append evidence")
        counts = _counters(delta, (*IN_LAYER, *SEAL, *LIFETIME, *rails))
        final = row is last
        check(counts["writes"] == (len(cohort) if final else 0) and counts["batches"] == int(final)
              and counts["parallel_batches"] == int(final and workers > 1 and len(cohort) > 1)
              and counts["written_bytes"] == counts["writes"] * stride
              and counts["writes"] <= counts["posts"] <= counts["wrs"] == counts["completions"] <= counts["sges"]
              and sum(counts[k] for k in rails) == counts["written_bytes"], "incomplete batch WRITE")
        check(sum(counts[k] for k in FOREGROUND) <= b - a
              and counts["write_ns"] <= workers * counts["write_wall_ns"]
              and sum(counts[k] for k in TRANSPORT) <= counts["write_ns"], "overlapping foreground counters")
        sample.update(counts)
        sample.update({k: row[k] for k in PHASES})
        for prefix in ("pull_gpu_", "pull_staged_"):
            for key in READ:
                sample["read_" + key] += row["transfer_deltas"].get(prefix + key, 0)
    sample["other_ns"] = sample["wall_ns"] - sum(sample[k] for k in PHASES)
    sample["other_writeback_ns"] = sample["writeback_ns"] - sum(sample[k] for k in FOREGROUND)
    sample["other_transport_ns"] = sample["write_ns"] - sum(sample[k] for k in TRANSPORT)
    return sample, [step for _, step in cohort]


def _summary(totals, times):
    def section(keys, extra):
        return {k: totals[k] for k in (*keys, extra)}
    quantiles = {}
    for key, values in times.items():
        if values:
            quantiles[key] = {k: v for k, v in _quantiles(values).items() if k != "p99" or len(values) >= 1000}
    phases, writeback, write = (section(PHASES, "other_ns"), section(FOREGROUND, "other_writeback_ns"),
                                section(TRANSPORT, "other_transport_ns"))
    leaves = {k: v for group in (phases, writeback) for k, v in group.items() if k != "writeback_ns"}
    wall = totals["wall_ns"]
    check(sum(leaves.values()) == wall, "inconsistent exclusive phase clocks")
    shares = {k.removesuffix("_ns"): 100 * v / wall for k, v in sorted(leaves.items(), key=lambda x: -x[1])
              if v and wall}
    return dict(batches=totals["batches"], request_steps=totals["requests"], wall_ns=wall,
                exclusive_wall_pct=shares, quantiles_ns=quantiles, phases=phases, writeback=writeback, write=write,
                observed_seal={k: totals[k] for k in SEAL}, write_thread_cpu_ns=totals["write_cpu_ns"],
                write_service_ns=totals["write_ns"], write_queue_ns=totals["write_queue_ns"],
                transport={k: v for k, v in totals.items() if k in COUNTS or k.startswith(("read_", "rail_"))})


def profile(run, trace):
    meta = run["data"]["append"]
    replay = run["replay"]
    origin = replay["run_start_ns"]
    warm = run["host_cache_policy"]["warmup_steps"]
    layers = run["workload"]["layers"]
    workers = meta.get("workers", 1)
    check(type(workers) is int and workers in (1, 2, 4, 8), "invalid append worker count")
    check(run.get("decode_writeback") and meta["mode"] in ("private", "owner")
          and type(meta["hardware"]) is bool and not meta["step_rpcs"] and not meta["quarantined"],
          "expected successful append run")
    rails = [key for key in meta if re.fullmatch(r"rail_[0-9]+_bytes", key)]
    check(rails and meta["writes"] > 0 and meta["written_bytes"] > 0
          and not meta["written_bytes"] % meta["writes"], "invalid append size or rail accounting")
    stride = meta["written_bytes"] // meta["writes"]
    pending, slow = [], []
    totals = {kind: Counter() for kind in ("steady", "warmup", "mixed")}
    times = {kind: {k: [] for k in ("wall_ns", "writeback_ns", "write_wall_ns", "write_ns", "write_queue_ns",
                                    "cq_wait_ns", "d2h_wait_ns", "seal_wait_ns")} for kind in totals}

    def checked():
        for row in trace:
            yield row
            if row["event"] != "layer_end":
                continue
            check(row["layer"] == len(pending), "invalid layer order")
            pending.append(row)
            if len(pending) < layers:
                continue
            sample, steps = _batch(pending, stride, rails, workers)
            kind = "steady" if min(steps) >= warm else "warmup" if max(steps) < warm else "mixed"
            totals[kind].update(sample)
            for k in times[kind]:
                times[kind][k].append(sample[k])
            if kind == "steady":
                offset = pending[0]["start_ns"] - origin
                heapq.heappush(slow, (sample["wall_ns"], totals[kind]["batches"],
                                      dict(offset_ns=offset, first_step=min(steps), last_step=max(steps), **sample)))
                if len(slow) > 12:
                    heapq.heappop(slow)
            pending.clear()

    diagnose(run, checked(), limit=1)
    full = sum(totals.values(), Counter())
    check(not pending and totals["steady"]["batches"] == replay["steady_decode"]["batches"] > 0
          and full["writeback_ns"] == run["data"]["decode_writeback_ns"], "steady or writeback totals differ")
    expected = _counters(meta, (*IN_LAYER, *SEAL, *LIFETIME, *rails))
    check(all(expected[k] == full[k] for k in (*IN_LAYER, *rails)), "trace and append totals differ")
    residual = {k: expected[k] - full[k] for k in (*SEAL, *LIFETIME)}
    check(min(residual.values()) >= 0, "invalid seal lifecycle totals")
    return dict(diagnostic_only=True, workers=workers, mode=meta["mode"], hardware=meta["hardware"],
                steady_batches=totals["steady"]["batches"], outside_layers=residual,
                slowest=[r[2] for r in sorted(slow, reverse=True)],
                interpretation=[
                    "wall spans first layer start through last layer end. writeback replaces phases.writeback_ns.",
                    "Only write_wall_ns is foreground WRITE time. write splits cumulative worker service across requests.",
                    "Worker service, queue, thread CPU, READ and asynchronous seal clocks overlap foreground time.",
                    "Seal metrics accrue on reap, possibly in a later batch. Owner commit is inside the exchange.",
                    "Outside-layer counters include admission and final drain. Mixed batches include warming requests.",
                ], **{kind: _summary(counts, times[kind]) for kind, counts in totals.items()})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--result", type=Path, required=True)
    parser.add_argument("--trace", type=Path, required=True)
    a = parser.parse_args()
    with a.trace.open() as stream:
        print(json.dumps(profile(json.loads(a.result.read_bytes()), map(json.loads, stream)),
                         allow_nan=False, sort_keys=True))


if __name__ == "__main__":
    main()
