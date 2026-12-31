"""Reconcile independent direct and concurrent Client traces. Occupancy is per READ x SQ."""

import argparse
import json
from pathlib import Path

import bw24_flight
from bw23_review import digest
from bw28_notify import lane_audit
from probe_pd import require


def analyze(root):
    records, identities, executors = [], set(), set()
    for trial in sorted(p for p in root.iterdir() if p.is_dir() and p.name.isdigit()):
        label = (trial / "profile.txt").read_text().strip()
        (doc_path,) = trial.glob("*.json")
        data = json.loads(doc_path.read_bytes())
        cfg = data["settings"]
        require(label == data["profile_label"], "flight profile changed")
        params = bw24_flight.from_sdk(data)
        with (trial / "issuer.log").open(errors="replace") as fp:
            trace = bw24_flight.analyze(fp, **params, ring=cfg["SQ_RING"])
        queues = trace["queues"]
        require(len(queues) == cfg["JETTIES"] * cfg["rails"], "inactive rail or SQ")
        ids = sorted((q["rail"], q["jetty"]) for q in queues)
        keys = (
            "route_sha256",
            "CHAIN",
            "JFS_DEPTH",
            "JETTIES",
            "WR_BUDGET",
            "PIPELINE",
            "JFC_SHARDS",
            "SUBMITTERS",
            "PIPELINE_CPUS",
            "POLL_CPUS",
            "affinity",
            "rails",
        )
        identities.add(
            digest(
                [data["trace"], data["shape"], data["builds"], ids, trace["wrs"], {k: cfg[k] for k in keys}]
            )
        )
        executor = data["executor"]
        executors.add(executor)
        duration = sum(q["window_ns"] for q in queues)

        def bounds(field):
            return [sum(q[field.format(k)] for q in queues) / duration for k in ("lo", "hi")]

        records.append(
            dict(
                profile=label,
                executor=executor,
                ledger=digest(data),
                mean_wr=bounds("cqe_{}_wr_ns"),
                empty_fraction=bounds("empty_{}_ns"),
                peak_upper=max(q["peak_hi_wr"] for q in queues),
                sampled_read_sq_ns=duration,
                trace=trace,
                lane=lane_audit(data, cfg["LANE_NOTIFY"], cfg["LANE_TICKET"])
                if executor == "native" and cfg["OWNER_RETIRE"]
                else None,
            )
        )
    require(len(identities) == 1 and {"direct", "native"} <= executors, "incomplete or unmatched controls")
    return dict(scope="per-READ active SQ windows, overlapping time is counted separately", records=records)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    print(json.dumps(analyze(parser.parse_args().root), allow_nan=False))
