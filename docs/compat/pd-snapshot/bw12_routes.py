"""Verify all queue records for a dedicated single-caller DS diagnostic run."""
import argparse
from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path
import re

from bw5_native import check
from bw9_sync import quantiles
from bw10_queues import parse as check_queues


def audit(result, lines, pinned, full_sq=True):
    cfg = result["config"]
    s = result["client_settings"]
    r, q, t = cfg["exact_rails"], s["JETTIES"], s["SUBMITTERS"]
    check(result["status"] == "pass" and result.get("processes", 1) == 1 and cfg["inline"]
          and cfg["traced"] and cfg["transport"] == "read" and cfg["require_issuer_config"]
          and cfg["burst"] == cfg["submitters"] == 1 and s["QUEUE_STATS"] == s["SQ_PIPELINE"] == 1,
          "expected a dedicated single-caller READ trace")
    check(cfg["mode"] in ("client", "worker") and 1 <= r <= 4 and 2 <= t <= min(8,r*q)
          and t >= r and s["RAIL_PARALLEL"] == int(r > 1), "bad route configuration")
    if cfg["mode"] == "client":
        check(s["PIPELINE_PINNED"] == pinned, "wrong client execution mode")
    routes, queues = {}, defaultdict(list)
    for line in lines:
        check("[URMA_NATIVE_READ_QUEUE_INCOMPLETE]" not in line, "incomplete CQE observations")
        if "[URMA_NATIVE_READ_ROUTES]" in line:
            raw = line.partition("[URMA_NATIVE_READ_ROUTES]")[2].split()
            fields = dict(pair.split("=", 1) for pair in raw)
            check(len(fields) == len(raw), "duplicate route fields")
            order = fields.pop("routes")
            fields = {k:int(v) for k,v in fields.items()}
            key = fields["batch"]
            check(key not in routes and fields["contexts"] == r and fields["posters"] == t
                  and fields["pinned"] == fields["dedicated"] == int(pinned)
                  and order == ",".join(str(i%r) for i in range(t)), "missing ranks or scheduler fallback")
            check(0 < fields["peak_posters"] <= t and 0 < fields["peak_wr"] <= s["WR_BUDGET"],
                  "invalid pipeline peak")
            routes[key] = fields
        if "[URMA_NATIVE_READ_QUEUE]" in line:
            row = {k:int(v) for k,v in re.findall(r"(\w+)=(\d+)", line.partition("[URMA_NATIVE_READ_QUEUE]")[2])}
            queues[row["batch"]].append((row,line))
    n = cfg["windows"] + cfg["warmup"]
    check(n > 0 and len(routes) == n and set(queues) == set(routes) and max(routes)-min(routes) == n-1
          and len(result["samples"]) == cfg["windows"], "missing, mixed or extra batches")
    joint, active, skew, held, peaks, gaps = [], [], [], [], [], []
    totals = [0] * r
    counts = []
    for pos, key in enumerate(sorted(routes)):
        known = routes[key]
        entries = queues[key]
        rows = [a for a,_ in entries]
        per = [[x for x in rows if x["rail"] == i] for i in range(r)]
        check(all(0 < len(lanes) <= q and (not full_sq or len(lanes) == q) for lanes in per)
              and sum(map(len, per)) == len(rows), "missing or extraneous rail/SQ")
        report = check_queues([line for _,line in entries], 1, known["wrs"], known["posts"], len(rows), 1)
        if pos < cfg["warmup"]:
            continue
        sample = result["samples"][pos - cfg["warmup"]]
        data = sample["native"]
        check(len(sample["call_ns"]) == data["batches"] == 1 and data["completed"] == data["wrs"] == known["wrs"]
              and data["posts"] == known["posts"] and not any(data.get(x,0) for x in ("binds","refreshes","rpc_write_batches"))
              and data.get("rpc_calls",0) == int(cfg["mode"]=="worker"), "non-matching SDK trace or extra control")
        by_rail = [data.get(f"rail_{i}_bytes",0) for i in range(4)]
        check(min(by_rail[:r]) > 0 and not any(by_rail[r:]) and sum(by_rail) == data["bytes"],
              "invalid per-rail payload")
        for i in range(r):
            totals[i] += by_rail[i]
        counts.append(len(rows))
        peaks.append(known["peak_posters"])
        held.append(report["mean_held_wr"])
        gaps.append(report["gap_fraction"])
        wall = rows[0]["window_ns"]
        # Intersect rank envelopes, then subtract the sum of their possible gaps for a lower bound.
        common = max(0, wall-max(x["head_ns"] for x in rows)-max(x["tail_ns"] for x in rows))
        joint.append(common/wall)
        active.append(max(0, common-sum(x["gap_ns"] for x in rows))/wall)
        skew.append(max(x["head_ns"] for x in rows))
    check(peaks and max(peaks) >= 2, "no measured post overlap")
    return dict(windows=len(peaks), contexts=r, native_ranks=t, pinned=bool(pinned), mode=cfg["mode"],
                active_sq=quantiles(counts), bytes_by_context=totals, peak_posters=quantiles(peaks),
                overlapping_post_batches=sum(v>1 for v in peaks), mean_held_wr=quantiles(held),
                gap_fraction=quantiles(gaps), start_skew_ns=quantiles(skew),
                all_sq_envelope_fraction=quantiles(joint), all_sq_software_lower_bound=quantiles(active))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("result", type=Path)
    p.add_argument("log", type=Path)
    p.add_argument("--pinned", action="store_true")
    p.add_argument("--allow-fewer-sq", action="store_true")
    args = p.parse_args()
    digest = sha256()

    def read():
        with args.log.open("rb") as src:
            for line in src:
                digest.update(line)
                yield line.decode(errors="replace")
    payload = args.result.read_bytes()
    summary = audit(json.loads(payload), read(), args.pinned, not args.allow_fewer_sq)
    print(json.dumps(summary | dict(log_sha256=digest.hexdigest(), result_sha256=sha256(payload).hexdigest()),
                     allow_nan=False))
