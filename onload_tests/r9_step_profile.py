"""Analyze joined request steps, separating foreground wait from overlapping worker work."""

import argparse
from collections import Counter
import heapq
import json
from pathlib import Path

from .replay_diagnose import diagnose
from .step_policy import check


def _batch(rows, origin, width, workers=1):
    first, last = rows[0], rows[-1]
    start, end = first["start_ns"], last["end_ns"]
    check(all(r["requests"] and [(q["request_id"], q["step"]) for q in r["requests"]] ==
              [(q["request_id"], q["step"]) for q in first["requests"]] for r in rows), "changed cohort")
    groups = last["delta_groups"]
    check(len(groups) == (len(rows) + width - 1) // width, "missing write group")
    sample = Counter(wall_ns=end-start, groups=len(groups), requests=len(first["requests"]))
    for row in rows:
        sample.update({k: row[k] for k in ("planning_ns", "onload_ns", "attention_ns", "writeback_ns",
                                           "verification_ns")})
        delta = row["step_delta"]
        sample.update(wait_ns=delta.get("wait_ns", 0), enqueue_ns=delta.get("enqueue_ns", 0),
                      step_prepare_ns=delta.get("step_prepare_ns", 0), worker_cpu_ns=delta.get("worker_cpu_ns", 0))
        for prefix in ("pull_gpu_", "pull_staged_"):
            for k in ("bytes", "wrs", "posts", "cq_wait_ns", "reuse_ns", "visible_ns"):
                sample["read_" + k] += row["transfer_deltas"].get(prefix + k, 0)
    sample["write_other_ns"] = (sample["writeback_ns"] - sample["wait_ns"] - sample["enqueue_ns"]
                                - sample["step_prepare_ns"])
    check(sample["write_other_ns"] >= 0, "overlapping foreground clocks")
    previous = start
    intervals = []
    for index, g in enumerate(groups):
        times = [g[k + "_ns"] for k in ("issued", "worker", "copied", "leased", "start", "commit", "prepared")]
        check(g["group"] == index and start <= times[0] <= times[-1] <= end and (workers > 1 or previous <= times[1])
              and times == sorted(times), "unordered worker timestamps")
        previous = times[-1]
        intervals.extend(((times[1], 1), (times[-1], -1)))
        sample.update(objects=g["objects"], payload_bytes=g["payload_bytes"],
                      queue_ns=times[1]-times[0], d2h_wait_ns=times[2]-times[1],
                      lease_ns=times[3]-times[2], commit_ns=times[5]-times[4],
                      prepare_ns=times[6]-times[5])
        sample["commit_while_onload_ns"] += sum(max(0, min(row["onload_end_ns"], times[5]) -
                                                     max(row["onload_start_ns"], times[4])) for row in rows)
        for key in ("write_data_set_ns", "write_confirm_ns", "write_intent_set_ns", "write_intent_verify_ns",
                    "write_metadata_prepare_ns", "write_checksum_ns", "write_queue_ns"):
            sample[key] += g["sdk"].get(key, 0)
    active, last_t = 0, start
    for t, change in sorted(intervals):
        if active > 1:
            sample["parallel_worker_ns"] += t - last_t
        active += change
        check(active <= workers, "too many active delta workers")
        last_t = t
    return dict(start_offset_ns=start-origin, first_step=first["requests"][0]["step"], **sample)


def profile(run, trace):
    meta = run["data"]["step_delta"]
    warm = run["host_cache_policy"]["warmup_steps"]
    layers = run["workload"]["layers"]
    origin = run["replay"]["run_start_ns"]
    slow, over, sums, pending = [], Counter(), Counter(), []
    count = 0

    def checked():
        nonlocal count
        for row in trace:
            yield row
            if row["event"] != "layer_end":
                continue
            check(row["layer"] == len(pending), "invalid batch order")
            pending.append(row)
            if len(pending) == layers:
                sample = _batch(pending, origin, meta["layers"], meta.get("workers", 1))
                for k in ("groups", "objects", "payload_bytes", "requests"):
                    over[k] += sample[k]
                if all(q["step"] >= warm for q in row["requests"]):
                    count += 1
                    sums.update({k: v for k, v in sample.items() if k not in ("first_step", "start_offset_ns")})
                    heapq.heappush(slow, (sample["wall_ns"], count, sample))
                    if len(slow) > 12:
                        heapq.heappop(slow)
                pending.clear()

    diagnose(run, checked(), limit=1)
    check(not pending and count and over == Counter(groups=meta["groups"], objects=meta["objects"],
          payload_bytes=meta["bytes"], requests=meta["ack_steps"]), "trial delta totals differ")
    return dict(diagnostic_only=True, steady_batches=count, totals=sums, slowest=[x[2] for x in sorted(slow, reverse=True)])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--result", type=Path, required=True)
    parser.add_argument("--trace", type=Path, required=True)
    a = parser.parse_args()
    with a.trace.open() as stream:
        print(json.dumps(profile(json.loads(a.result.read_bytes()), map(json.loads, stream)), sort_keys=True))


if __name__ == "__main__":
    main()
