"""Validate per-rank B089 HSP4 creation evidence before comparing identical workloads."""

import argparse
import json
from pathlib import Path

from compare_extents import quantiles, summarize
from probe_pd import PAGE, require

VARIANTS = {"legacy": (False, False), "created": (True, False), "identity": (True, True)}
WORKLOAD = ("mode", "policy", "commit_bind", "pattern", "steps", "concurrency", "pages",
            "extent_pages", "index_format", "parallel_publish", "budget_mib")


def check(record, variant, reference):
    row = summarize(record, reference)
    fast, identity = VARIANTS[variant]
    require(record["index_format"] == "hsp4" and
            (record["confirm_created"], record["decode_identity"]) == (fast, identity),
            "unexpected format or write switches")
    steps = record["steps"] // 64
    for p, d in zip(record["publish"], record["decode"]):
        for stage, counters, n, size in (
            ("P", p["profile"], p["objects"], record["pages"] * PAGE),
            ("D", d["profile"], steps, steps * PAGE),
        ):
            require(counters.get("write_data_set_keys") == n, f"{stage}: missing writes")
            opaque = stage == "D" and identity
            require(counters.get("write_decode_identity_keys", 0) == (n if opaque else 0)
                    and counters.get("write_checksum_bytes", 0) == (0 if opaque else size),
                    f"{stage}: unexpected payload hash coverage")
            if fast:
                for kind in ("intent", "data", "receipt"):
                    require(counters.get(f"write_{kind}_created_keys") == n,
                            f"{stage}: missing fresh {kind} confirmation")
                require(not any(counters.get("write_" + k) for k in
                                ("intent_verify_calls", "receipt_verify_calls", "confirm_calls")),
                        f"{stage}: unexpected readback")
            readback = not fast and (stage == "P" or not record["commit_bind"])
            require(counters.get("write_confirm_bytes", 0) == (size if readback else 0),
                    f"{stage}: unexpected confirmation bytes")
        if record["commit_bind"]:
            native = d["native"]
            require(native.get("commit_bind_installed") == steps and
                    native.get("commit_bind_created_bytes", 0) == (steps * PAGE if fast else 0) and
                    native.get("commit_bind_verified_bytes", 0) == (0 if fast else steps * PAGE),
                    "unconfirmed commit grant or unexpected Worker hashing")
    seals = [s for d in record["decode"] for s in d["samples"] if s["seal_ns"]]
    require(len(seals) == steps * record["concurrency"], "missing seal boundary")
    row.update(variant=variant, seals=len(seals), seal_cpu_ns=quantiles([s["seal_cpu_ns"] for s in seals]))
    for key in ("write_checksum_bytes", "write_decode_identity_keys", "write_data_created_keys",
                "write_confirm_bytes", "write_intent_verify_calls", "write_receipt_verify_calls"):
        row["decode_" + key] = sum(d["profile"].get(key, 0) for d in record["decode"])
    return row


def compare(records):
    require(set(records) == set(VARIANTS), "need legacy, created and identity")
    reference, rows = {}, {}
    baseline = records["legacy"]
    for name, record in records.items():
        require(all(record[k] == baseline[k] for k in WORKLOAD), "unpaired workloads")
        rows[name] = check(record, name, reference)
    for left, right in (("legacy", "created"), ("created", "identity")):
        require(rows[left]["index_bytes"] == rows[right]["index_bytes"], "index size changed")
        rows[right]["minus_" + left] = {
            field: {q: rows[right][field][q] - rows[left][field][q] for q in ("p50", "p95", "p99")}
            for field in ("write_cpu_ns", "write_ns", "publish_ns", "handoff_ns", "seal_cpu_ns",
                          "seal_ns", "read_steady_ns", "read_seal_ns", "close_ns")
        }
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("trial")
    args = parser.parse_args()
    runs = {name: json.loads((args.directory / f"{args.trial}-{name}.json").read_text()) for name in VARIANTS}
    print(json.dumps({"trial": args.trial, "variants": compare(runs)}, separators=(",", ":")))
