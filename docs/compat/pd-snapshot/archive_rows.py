"""Summarize a local, synthetic AB/BA run. Do not include input or transport configuration files."""
import argparse
import json
from pathlib import Path

POLICY = ("mode", "profile", "arm", "table", "compact_plan", "check_compact_plan", "chain", "depth",
          "events", "metrics", "layout", "planes", "dst_sge", "steps", "issuer_trace", "page_bytes",
          "materialize_ns", "index_build_ns", "index_clear_ns", "index_chunk_bytes", "with_setup_sum_ns",
          "pattern", "digest", "inputs", "row_input_sha256", "lifecycle", "read_release_sum_ns")


def reduce_run(result, order, formal):
    axis = result.get("axis", result.get("candidate"))
    arms = tuple(result["runs"])
    if len(arms) != 2 or len(result["by_shape"]) != 6:
        raise ValueError("incomplete comparison")
    first, second = (result["runs"][k] for k in arms)
    for key in ("pattern", "digest", "inputs", "row_input_sha256"):
        if first.get(key) != second.get(key):
            raise ValueError(f"mismatched {key}")
    if first.get("lifecycle", {}).get("input_sha256") != second.get("lifecycle", {}).get("input_sha256"):
        raise ValueError("mismatched source contents")
    for shape, row in result["by_shape"].items():
        record = dict(axis=axis, order=order, shape=shape, arms={})
        for arm in arms:
            value = row[arm]
            meta = result["runs"][arm]
            if meta["status"] != "pass" or not value["n"] or (formal and value["n"] != 512):
                raise ValueError("failed run or insufficient samples")
            native, sdk = value["native"], value["sdk"]
            counts = native["total"]
            if not counts.get("posts") or counts.get("wrs") != counts.get("completed") or not counts.get("wrs"):
                raise ValueError("missing or unbalanced completions")
            if counts["wrs"] > counts["posts"] * meta.get("chain", 32):
                raise ValueError("impossible chain utilization")
            if meta.get("compact_plan") and meta.get("arm", arm) != "grouped":
                if counts.get("compact_plan_batches") != value["n"] or not counts.get("compact_plan_ranges"):
                    raise ValueError("missing compact plan evidence in native.total")
            record["arms"][arm] = dict(
                policy={k: meta[k] for k in POLICY if k in meta}, n=value["n"],
                wall_ns=value["wall_ns"], cpu_ns=value["cpu_ns"], release_ns=value["release_ns"],
                sdk=sdk, native=native, access=value.get("access"),
                slow={k: value["tail"][k] for k in ("n", "threshold_ns", "mean_delta_vs_rest", "cost")}
                if "tail" in value else None)
        record["paired_ns"] = row[result.get("delta_key", "paired_b_minus_a_ns")]["wall_ns"]
        if "amortization" in result:
            record["amortization"] = result["amortization"]
        yield record


def summarize(directory, formal):
    path = directory / "summary.jsonl"
    if path.is_file():
        records = [json.loads(line) for line in path.read_text().splitlines()]
        if [r["order"] for r in records] != ["ab", "ba"]:
            raise ValueError("missing reversal")
    else:
        records = [json.loads((directory / order / "compare.json").read_text()) for order in ("ab", "ba")]
    for order, result in zip(("ab", "ba"), records, strict=True):
        yield from reduce_run(result, order, formal)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--require-512", action="store_true")
    args = parser.parse_args()
    for line in list(summarize(args.directory, args.require_512)):
        print(json.dumps(line, separators=(",", ":"), allow_nan=False))
