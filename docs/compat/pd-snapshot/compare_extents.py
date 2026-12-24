"""Check paired workload digests and print one JSON line per real B089 trial."""

import argparse
import json
from collections import defaultdict
from math import ceil
from pathlib import Path

from extent_decode import check_index
from probe_pd import PAGE, require


def quantiles(values):
    values = sorted(values)
    return {f"p{q}": values[ceil(len(values) * q / 100) - 1] for q in (50, 95, 99)}


def summarize(record, reference):
    require(record["status"] == "pass", "incomplete run")
    count, steps = record["concurrency"], record["steps"]
    n = record["pages"]
    expected = ceil(n / record["extent_pages"])
    require(count == len(record["publish"]) == len(record["decode"]), "missing request")
    key = (n, steps, count, record["pattern"])
    fmt = record.get("index_format")
    samples = []
    for rank, (p, d) in enumerate(zip(record["publish"], record["decode"])):
        require(
            d["rank"] == rank
            and p["objects"] == expected
            and len(d["samples"]) == steps,
            "invalid dimensions",
        )
        require(
            d["digest"] == reference.setdefault((key, rank), d["digest"]),
            "paired digest mismatch",
        )
        if fmt:
            require(
                fmt
                == p["index_format"]
                == check_index(p["profile"], n, record["extent_pages"], fmt)
                and p["index_bytes"] == p["profile"]["pd_index_bytes"],
                "index encoding or size mismatch",
            )
        if record["policy"] == "all":
            require(d["prepared"] == expected, "incomplete prebind")
        for i, row in enumerate(d["samples"], 1):
            rows = 2 + int(record["pattern"] == "mixed") + int(i % 64 == 0)
            require(
                row["step"] == i
                and row["native"]["bytes"] == rows * 584
                and row["native"]["wrs"] == row["native"]["completed"],
                "incorrect byte or completion count",
            )
        samples.extend(d["samples"])
    out = {
        k: record[k]
        for k in (
            "mode",
            "policy",
            "commit_bind",
            "pattern",
            "concurrency",
            "steps",
            "pages",
            "extent_pages",
            "live_bytes",
            "cohort_ns",
        )
    }
    out.update(
        confirm_created=record.get("confirm_created"),
        decode_identity=record.get("decode_identity"),
        seal_source=record.get("seal_source"),
        objects_per_request=expected,
        per_request_kv_bytes=n * PAGE,
        samples=len(samples),
    )
    for name in ("lookup_ns", "read_wall_ns", "release_ns", "seal_ns"):
        out[name] = quantiles(
            [s[name] for s in samples if name != "seal_ns" or s[name]]
        )
    seals = [s for s in samples if s["seal_ns"]]
    if all("seal_cpu_ns" in s for s in seals):
        out["seal_cpu_ns"] = quantiles([s["seal_cpu_ns"] for s in seals])
        for key in ("commit_bind_created_bytes", "commit_bind_verified_bytes", "commit_bind_installed"):
            out[key] = sum(s.get("publication", {}).get(key, 0) for s in seals)
    out["read_steady_ns"] = quantiles(
        [s["read_wall_ns"] for s in samples if not s["seal_ns"]]
    )
    out["read_seal_ns"] = quantiles(
        [s["read_wall_ns"] for s in samples if s["seal_ns"]]
    )
    for field in (
        "binds",
        "rpc_calls",
        "wrs",
        "completed",
        "bytes",
        "refreshes",
        "rotations",
    ):
        out[field] = sum(s["native"].get(field, 0) for s in samples)
    out["keys"] = sum(s["keys"] for s in samples)
    out["native_read_ns"] = quantiles([s["native"].get("read_ns", 0) for s in samples])
    out["retire_ns"] = quantiles(record["retire_ns"])
    for name in ("write_ns", "publish_ns", "index_bytes"):
        out[name] = quantiles([p[name] for p in record["publish"]])
    for name in (
        "claim_ns",
        "adopt_ns",
        "prepare_ns",
        "reserve_ns",
        "ack_ns",
        "close_ns",
        "rss_peak_kib",
    ):
        out[name] = quantiles([d[name] for d in record["decode"]])
    if fmt:
        out.update(
            index_format=fmt,
            parallel_publish=record["parallel_publish"],
            budget_mib=record.get("budget_mib", 0)
            if record["policy"] == "prefetch"
            else 0,
            handoff_cohort_ns=record["handoff_cohort_ns"],
            purge_ns=quantiles(record["purge_ns"]),
        )
        if record["parallel_publish"]:
            out["publish_cohort_ns"] = record["publish_cohort_ns"]
        for side, keys in (
            (
                "publish",
                (
                    "generate_ns",
                    "write_cpu_ns",
                    "publish_cpu_ns",
                    "publish_request_ns",
                    "owner_close_ns",
                ),
            ),
            ("decode", ("handoff_ns", "handoff_cpu_ns")),
        ):
            rows = record[side]
            for name in keys:
                out[name] = quantiles([r[name] for r in rows])
            snapshots = [r["memory"] for r in rows]
            for when in snapshots[0]:
                for field in ("VmRSS_kib", "RssAnon_kib"):
                    if all(field in m[when] and field in m["start"] for m in snapshots):
                        out[f"{side}_{when}_{field}"] = quantiles(
                            [m[when][field] for m in snapshots]
                        )
                        if when != "start":
                            out[f"{side}_{when}_{field}_delta"] = quantiles(
                                [m[when][field] - m["start"][field] for m in snapshots]
                            )
        for name in (
            "pd_index_parts",
            "pd_index_page_digest_bytes",
            "extent_page_hashes",
            "extent_page_hash_bytes",
            "extent_page_hash_ns",
            "write_checksum_ns",
            "write_checksum_bytes",
            "write_data_created_bytes",
            "write_data_created_keys",
            "write_data_unconfirmed_keys",
            "write_intent_verify_calls",
            "write_receipt_verify_calls",
            "write_confirm_calls",
            "write_confirm_ns",
            "write_confirm_bytes",
            "write_data_set_ns",
        ):
            out[name] = quantiles(
                [r["profile"].get(name, 0) for r in record["publish"]]
            )
    return out


def require_pairs(results):
    groups = defaultdict(lambda: {"hsp3": [], "hsp4": []})
    for r in results:
        require(
            r.get("index_format") in ("hsp3", "hsp4"),
            "pair comparison requires extent trials",
        )
        key = tuple(
            r[k]
            for k in (
                "mode",
                "policy",
                "budget_mib",
                "commit_bind",
                "pattern",
                "steps",
                "concurrency",
                "pages",
                "extent_pages",
                "parallel_publish",
                "confirm_created",
                "decode_identity",
                "seal_source",
            )
        )
        groups[key][r["index_format"]].append(r)
    for pair in groups.values():
        require(len(pair["hsp3"]) == len(pair["hsp4"]), "unbalanced HSP3/HSP4 trials")
        for before, after in zip(pair["hsp3"], pair["hsp4"]):
            for q in ("p50", "p95", "p99"):
                require(
                    before["index_bytes"][q] - after["index_bytes"][q]
                    == before["pd_index_page_digest_bytes"][q],
                    "unexpected HSP3/HSP4 size difference",
                )
            before["paired_trial"] = after["trial"]
            after["paired_trial"] = before["trial"]
            metrics = (
                "index_bytes",
                "pd_index_parts",
                "write_cpu_ns",
                "write_ns",
                "publish_request_ns",
                "publish_cpu_ns",
                "handoff_ns",
                "handoff_cpu_ns",
                "prepare_ns",
                "read_steady_ns",
                "read_seal_ns",
                "close_ns",
                "publish_written_RssAnon_kib_delta",
                "decode_adopted_RssAnon_kib_delta",
            )
            after["hsp4_minus_hsp3"] = {
                name: {
                    q: after[name][q] - before[name][q] for q in ("p50", "p95", "p99")
                }
                for name in metrics
                if name in before and name in after
            }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("runs", nargs="+", type=Path)
    ap.add_argument("--require-pairs", action="store_true")
    args = ap.parse_args()
    reference = {}
    results = []
    for path in args.runs:
        results.append(
            dict(trial=path.stem, **summarize(json.loads(path.read_text()), reference))
        )
    if args.require_pairs:
        require(
            len({p.resolve() for p in args.runs}) == len(args.runs),
            "duplicate input trial",
        )
        require_pairs(results)
    for item in results:
        print(json.dumps(item))
