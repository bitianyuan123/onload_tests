"""Compare three independently captured, indexed read policies under identical path controls."""

import argparse
import json
from pathlib import Path
import sys

from . import residency_matched as matched, residency_matrix as matrix
from .field_archive import strict_json
from .residency_matrix import require


MODES = ("page", "sparse", "auto")
METRICS = ("onload_p99_ms", "steady_itl_p99_ms", "steady_batch_p99_ms", "tokens_per_s",
           "steady_batch_tokens_per_s", "cpu_ms_per_token", "publish_ns", "selected_bytes",
           "write_indexed_objects", "write_indexed_bytes", "write_chunk_count", "write_chunk_table_bytes",
           "write_chunk_base64_bytes", "write_record_bytes", "write_metadata_ns", "write_checksum_ns",
           "sparse_steady_pages", "read_native_calls", "read_native_keys", "read_native_ns",
           "read_checksum_ns", "materialized_bytes", "read_sparse_plan_ns", "read_sparse_pages",
           "read_sparse_ranges", "read_sparse_bytes", "read_sparse_saved_bytes", "read_sparse_pack_bytes",
           "owner_resolve_ns", "owner_resolve_calls", "owner_resolve_keys", "owner_local_metadata_hits",
           "owner_native_calls", "owner_native_keys", "owner_native_ns", "owner_checksum_ns",
           "owner_materialized_bytes", "owner_sparse_pages", "owner_sparse_ranges", "owner_sparse_bytes",
           "owner_sparse_saved_bytes", "owner_sparse_pack_bytes", "owner_acquire_ns", "owner_transfer_ns")


def compare(page, sparse, auto):
    seen, trials, controls, identities, reports, reasons = set(), set(), set(), {}, {}, set()
    for code, directory in enumerate((page, sparse, auto)):
        mode = MODES[code]
        result = matrix.compare(directory)
        review = matched.review(directory, result=result)
        reasons.update(review["exclusions"])
        plan = strict_json((directory / "plan.json").read_bytes())
        trial_id = plan.pop("trial_id")
        require(trial_id not in trials, "reused trial")
        trials.add(trial_id)
        for policy in plan["policies"].values():
            env = policy["env"]
            require(env.pop("HISPARSE_READ_POLICY", 0) == code, "unexpected policy for input directory")
            shard = plan["row_bytes"] + 64 if plan["workload"]["layout"] == "padded" else plan["row_bytes"]
            if plan["workload"]["layout"] == "split-kv":
                shard //= 2
            require(0 < env.get("HISPARSE_SPARSE_CHUNK_BYTES", 0) < shard * plan["workload"]["page_rows"],
                    "indexed whole-page control required")
        controls.add(matrix._hash(plan))
        require(len(controls) == 1, "workload, chunk or tuning differs across policies")
        for phase, arm in plan["jobs"]:
            run = strict_json((directory / f"{phase}-{arm}.json").read_bytes())
            require(run["run_id"] not in seen, "capture reused across policies")
            seen.add(run["run_id"])
            proof, replay, data = run["provenance"], run["replay"], run["data"]
            identity = (replay["trace_id"], replay["batch_schedule_id"], data["miss_rows"],
                        data["selected_onload_bytes"], run["window_bytes"], run["gpu"], run["torch"],
                        matrix._hash(run["source_layouts"]), proof["software_id"], proof["residency_environment_id"],
                        proof.get("client_id"), proof["placement_id"], proof["route_config_id"])
            if arm in matrix.ARMS[2:]:
                require(proof.get("client_id"), "missing client identity")
                summary = result["trials"][arm][0]
                require(summary.get("write_indexed_objects") and summary.get("write_chunk_base64_bytes"),
                        "no measured index in control or candidate")
                identity += (matched._write_signature(summary), summary["write_indexed_objects"],
                             summary["write_chunk_base64_bytes"], summary["write_indexed_bytes"])
                if arm == "required":
                    require(data.get("device_gather_limit", 0) > 0, "compare with the same owner protocol")
                    identity += (data["device_gather_limit"],)
            require(identities.setdefault(arm, identity) == identity,
                    "trace, deployment, placement, payload or writes differ across policies")
        reports[mode] = dict(plan_id=result["plan_id"], cv_pct=review["cv_pct"], exclusions=review["exclusions"],
                             arms={a: {k: v for k, v in metrics.items() if k in METRICS}
                                   for a, metrics in result["medians"].items()})
    changes = {}
    for arm, baseline in reports["page"]["arms"].items():
        for mode in ("sparse", "auto"):
            variant = reports[mode]["arms"][arm]
            changes[f"{arm}:{mode}"] = {k: 100 * (variant[k] / v - 1) for k, v in baseline.items()
                                        if k in variant and v}
    return dict(status="EXPLORATORY_ONLY" if reasons else "INDEXED_POLICY_COMPARISON",
                exclusions=sorted(reasons), controls_id=controls.pop(), captures=len(seen),
                reports=reports, median_change_pct_vs_page=changes)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in MODES:
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        print(json.dumps(compare(**vars(args)), allow_nan=False))
    except (OSError, ValueError, KeyError, TypeError, IndexError) as exc:
        print(json.dumps(dict(status="REJECTED", reason=str(exc) if type(exc) is ValueError else type(exc).__name__)),
              file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
