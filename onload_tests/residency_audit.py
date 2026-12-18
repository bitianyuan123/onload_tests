"""Recompute lifecycle and decode metrics from an intact local field_archive review."""

import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
from statistics import mean, median, stdev
import sys

from .field_archive import ARMS, NAME, ROUNDS, digest, require, strict_json
from .replay_workload import _quantiles, request_latency_samples
from .residency_matrix import _decode_metrics


def _load(root, *, parse_receipt=strict_json, include_system=False):
    review = root / "review"
    manifest = strict_json((review / "manifest.json").read_bytes())
    require(manifest["schema"] == 1 and manifest["policy"] == "local-only", "unsupported archive")
    original = (json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode()
    receipt = root / "final" / "archive-verify.json"
    if receipt.exists():
        verification = parse_receipt(receipt.read_bytes())
        require(verification["manifest_sha256"] == digest(original) and verification["mode"] == "verify"
                and verification["status"] == "LOCAL_REVIEW", "receipt mismatch")
    runs, sources, samples = {}, {}, defaultdict(list)
    require({"runs.jsonl", "sources.jsonl"} <= set(manifest["files"]), "missing indexes")
    for name, expected in manifest["files"].items():
        require(NAME.fullmatch(name) and not (review / name).is_symlink(), "unexpected archive path")
        raw = (review / name).read_bytes().replace(b"\r\n", b"\n")
        require(len(raw) == expected["bytes"] and raw.count(b"\n") == expected["lines"]
                and digest(raw) == expected["sha256"], "content mismatch after CRLF normalization")
        if not name.endswith(".jsonl"):
            continue
        for row in map(strict_json, raw.splitlines()):
            if name.startswith("samples-"):
                samples[row["source"]].append(row)
            else:
                table, field = (runs, "run") if name == "runs.jsonl" else (sources, "source")
                require(row[field] == len(table) + 1, "run or source numbering mismatch")
                table[row[field]] = row
    require(len(runs) == manifest["runs"] and sum(map(len, samples.values())) == manifest["samples"]
            and set(sources) == set(samples), "incomplete evidence")
    indexed = defaultdict(dict)
    for source, meta in sources.items():
        rows = samples[source]
        rid, kind = meta["run"], meta["kind"]
        require(rid in runs and len(rows) == meta["kept"] <= meta["population"], "source count mismatch")
        if kind == "profile":
            if not (include_system and meta.get("system")):
                continue
            kind = "system"
        else:
            require(kind in ("requests", "layers"), "unexpected replay source")
        require(kind not in indexed[rid], "duplicate replay source")
        require(meta["sha256" if kind == "requests" else "replay_sha256"] == runs[rid]["sha256"],
                "unrelated source")
        require(meta["population"] == meta["kept"] and all(r["selection"] == "all" for r in rows),
                "subsampled evidence cannot reconstruct exact distributions")
        rows.sort(key=lambda r: r["ordinal"])
        require(all(i == r["ordinal"] for i, r in enumerate(rows, 1)), "duplicate or missing ordinal")
        indexed[rid][kind] = rows
    return runs, indexed, dict(runs=len(runs), sources=len(sources), samples=manifest["samples"],
                               receipt_matched=receipt.exists(), manifest_sha256=digest(original))


def _tokens(chunks, run):
    rows = {}
    for c in chunks:
        rid = c["request_id"]
        record = rows.setdefault(rid, dict(request_id=rid, arrival_ms=c["arrival_ms"], token_ms=[]))
        times = record["token_ms"]
        require(c["first_step"] == len(times) and c["arrival_ms"] == record["arrival_ms"]
                and c["previous_ms"] == (times[-1] if times else c["arrival_ms"]) and c["token_ms"],
                "discontinuous token sample")
        times.extend(c["token_ms"])
    samples = request_latency_samples(list(rows.values()), run["workload"])
    warm = run["policy"]["warmup_steps"]
    require(0 <= warm < run["workload"]["steps"] - 1, "insufficient steady intervals")
    tokens = {rid: record["token_ms"] for rid, record in rows.items()}
    intervals = {(rid, end): (ts[end - 1], ts[end]) for rid, ts in tokens.items()
                 for end in range(warm + 1, len(ts))}
    samples["steady_itl_ms"] = [b - a for a, b in intervals.values()]
    for key, values in samples.items():
        recorded = run["request"][key]
        require(recorded["samples"] == len(values), "request count mismatch")
        for label, value in (_quantiles(values) or {}).items():
            if label in recorded:
                require(math.isclose(recorded[label], value, abs_tol=1e-8), "request quantile mismatch")
    return intervals


def _diagnostics(run, layers, intervals):
    counters = run["counters"]
    require(len(layers) == counters["attention_batches"], "incomplete layer trace")
    for key in ("onload_ns", "attention_ns", "selected_onload_bytes"):
        require(sum(x[key] for x in layers) == counters[key], "layer totals disagree")
    growing = run.get("runtime", {}).get("decode_writeback", False)
    require(type(growing) is bool and growing == ("writeback_ns" in run["stage"])
            and growing == ("decode_writeback_ns" in counters)
            and all(growing == ("writeback_ns" in row) for row in layers), "writeback evidence mismatch")
    if growing:
        require(all(type(r["writeback_ns"]) is int and 0 <= r["writeback_ns"] <= r["end_ns"] - r["start_ns"]
                    for r in layers) and sum(r["writeback_ns"] for r in layers) == counters["decode_writeback_ns"]
                and sum(len(r["requests"]) for r in layers) == counters.get("decode_written_rows"),
                "incremental writeback totals disagree")
    timings = ("onload_ns", "attention_ns", "writeback_ns") if growing else ("onload_ns", "attention_ns")
    starts, slow, previous = [], False, 0
    warm = run["policy"]["warmup_steps"]
    steady = []
    for row in layers:
        require(previous <= row["start_ns"] <= row["end_ns"], "layer chronology")
        previous = row["end_ns"]
        if all(step >= warm for _, step, _ in row["requests"]):
            steady.append(row)
        above = row["attention_ns"] > 10_000_000
        if above and not slow:
            starts.append(row["end_ns"])
        slow = above
    require(len(steady) == run["stage"]["samples"], "steady layer count mismatch")
    for name in timings:
        q = _quantiles([r[name] for r in steady])
        for label, value in run["stage"][name].items():
            require(math.isclose(q[label], value, abs_tol=1e-5), "layer quantile mismatch")
    gaps = [(b - a) / 1e6 for a, b in zip(starts, starts[1:])]
    rid, step = max(intervals, key=lambda pair: intervals[pair][1] - intervals[pair][0])
    start, end = intervals[rid, step]
    same = [r for r in layers if any((request, n) == (rid, step) for request, n, _ in r["requests"])]
    require([r["layer"] for r in same] == list(range(run["workload"]["layers"]))
            and same[0]["start_ns"] >= round(start * 1e6) and same[-1]["end_ns"] <= round(end * 1e6),
            "missing layers in longest interval")
    breakdown = {k[:-2] + "ms": sum(r[k] for r in same) / 1e6
                 for k in ("planning_ns", *timings, "verification_ns")}
    other = end - start - sum(breakdown.values())
    require(other >= -1e-6, "overlapping layer intervals")
    return dict(slow_layers=sum(r["attention_ns"] > 10_000_000 for r in layers),
                bursts=len(starts), gaps=len(gaps), gaps_250_300ms=sum(250 <= g <= 300 for g in gaps),
                median_gap_ms=median(gaps) if gaps else None,
                longest=dict(ms=end - start, first_line=same[0]["line"], last_line=same[-1]["line"],
                             step=step, other_ms=other, **breakdown))


def _metrics(run, intervals):
    c, sdk, stage = run["counters"], run["sdk"], run["stage"]
    t = run["throughput"]
    count = run["workload"]["requests"] * run["workload"]["steps"]
    require(count == t["generated_tokens"] and 0 < t["decode_active_s"] <= t["wall_s"]
            and math.isclose(t["tokens_per_s"], count / t["wall_s"])
            and math.isclose(t["decode_active_tokens_per_s"], count / t["decode_active_s"]),
            "throughput denominator mismatch")
    gaps = [b - a for a, b in intervals.values()]
    require(gaps, "need at least one steady token interval")
    out = dict(wall_s=t["wall_s"], active_s=t["decode_active_s"], whole_tps=count / t["wall_s"],
               active_tps=count / t["decode_active_s"], cpu_ms_token=run["cpu"]["process_ns"] / count / 1e6,
               active_onload_pct=c["onload_ns"] / 1e7 / t["decode_active_s"],
               onload_s=c["onload_ns"] / 1e9, attention_s=c["attention_ns"] / 1e9,
               publish_s=c["publish_ns"] / 1e9, steady_intervals=len(gaps),
               distinct_intervals=len(set(intervals.values())), steady_itl_ms=_quantiles(gaps)["p99"],
               unique_intervals_gt10ms=sum(b - a > 10 for a, b in set(intervals.values())),
               steady_itl_p50_ms=median(gaps), steady_layers=stage["samples"])
    if run["runtime"].get("decode_writeback"):
        out.update(writeback_s=c["decode_writeback_ns"] / 1e9, decode_commits=c.get("decode_commits", 0),
                   decode_tail_updates=c.get("decode_tail_updates", 0),
                   active_writeback_pct=c["decode_writeback_ns"] / 1e7 / t["decode_active_s"],
                   decode_payload_bytes=c["decode_written_bytes"], decode_object_bytes=c.get("decode_committed_bytes", 0))
        if "decode_unsealed_bytes" in c:
            out["decode_unsealed_bytes"] = c["decode_unsealed_bytes"]
        for name in ("write_metadata_ns", "write_owner_ns", "write_checksum_ns"):
            if "decode_" + name in c and name in sdk:
                decode = c["decode_" + name]
                require(0 <= decode <= sdk[name], "invalid decode SDK time")
                out["decode_" + name[:-2] + "s"] = decode / 1e9
                out["history_" + name[:-2] + "s"] = (sdk[name] - decode) / 1e9
    for stage_name in ("onload", "attention", "layer", "writeback", "writeback_partial", "writeback_boundary"):
        if stage_name + "_ns" not in stage:
            continue
        for label, value in stage[stage_name + "_ns"].items():
            out[stage_name + "_" + label + "_ms"] = value / 1e6
    for name in ("release_pool_ns", "placement_ns", "build_payload_ns"):
        if name in c:
            out[name[:-2] + "s"] = c[name] / 1e9
    life = run["lifecycle"]
    if "release_pool_ns" in c and not (life.get("history_enabled") or life.get("retire_enabled")):
        out["sync_publish_release_pct"] = (c["publish_ns"] + c["release_pool_ns"]) / 1e7 / t["wall_s"]
    batch = run["runtime"]["batch_size"]
    if "steady_decode" in run:
        replay = dict(t, steady_decode=run["steady_decode"], **run["cpu"])
        measured = _decode_metrics(replay, run["policy"]["warmup_steps"], run["workload"]["layers"],
                                   stage["samples"])
        out.update(measured)
        if "steady_batch_tokens_per_s" in measured:
            out["steady_batch_tps"] = measured["steady_batch_tokens_per_s"]
    elif batch == run["runtime"]["max_active"] and set(Counter(intervals.values()).values()) == {batch}:
        unique = sorted(set(intervals.values()))
        if all(b <= c for (_, b), (c, _) in zip(unique, unique[1:])):
            duration = sum(b - a for a, b in unique)
            if duration > 0:
                out["steady_batch_tps"] = len(gaps) * 1000 / duration
    if sdk.get("read_native_calls") and "read_native_ns" in sdk:
        out["mean_native_read_ms"] = sdk["read_native_ns"] / sdk["read_native_calls"] / 1e6
    if c["selected_onload_bytes"] and "materialized_bytes" in sdk:
        out["sdk_materialization_ratio"] = sdk["materialized_bytes"] / c["selected_onload_bytes"]
    for name in ("write_metadata_ns", "write_owner_ns", "read_native_ns", "read_checksum_ns"):
        if name in sdk:
            out[name[:-2] + "s"] = sdk[name] / 1e9
    for name in ("read_native_calls", "materialized_bytes", "read_native_keys", "commits"):
        if name in sdk:
            out[name] = sdk[name]
    later = run["phases"].get("later", {})
    for hit, total, key in (("host_cache_hit_pages", "shard_demands", "steady_cache_page_pct"),
                            ("host_cache_hit_selected_bytes", "selected_bytes", "steady_cache_bytes_pct"),
                            ("already_on_a_objects", "sampled_demand_objects", "steady_a_replica_pct")):
        if later.get(total) and hit in later:
            out[key] = later[hit] * 100 / later[total]
    if len(gaps) < 256:
        del out["steady_itl_ms"]
    return out


def audit(root, *, detail=False):
    runs, sources, result = _load(root)
    groups = defaultdict(list)
    timing, diagnostics = {}, {}
    skipped = []
    for rid, run in runs.items():
        require(run["arm"] in ARMS and run["round"] in ROUNDS + ("diagnostic", "aa")
                and type(run["matrix"]) is int, "invalid label")
        if run["status"] != "OK":
            skipped.append(rid)
            continue
        intervals = _tokens(sources[rid]["requests"], run)
        check = run["round"] == "check"
        require(check == run["runtime"]["verify"], "mixed timing and correctness")
        if run.get("diagnostic", run["layer_trace_enabled"]):
            if not check:
                diagnostics[rid] = _diagnostics(run, sources[rid]["layers"], intervals)
            continue
        if check:
            continue
        timing[rid] = _metrics(run, intervals)
        groups[run["matrix"], run["arm"]].append(rid)
    summaries = []
    for (matrix, arm), ids in sorted(groups.items()):
        rounds = [runs[n]["round"] for n in ids]
        require(len(rounds) == len(set(rounds)) and all(
            runs[n]["plan_id"] == runs[ids[0]]["plan_id"] and runs[n]["ids"] == runs[ids[0]]["ids"]
            for n in ids), "mixed plans, trials or provenance")
        metrics = {key: [timing[n][key] for n in ids] for key in timing[ids[0]]
                   if all(key in timing[n] for n in ids)}
        cv = {k: 100 * stdev(v) / mean(v) for k, v in metrics.items()
              if k in ("whole_tps", "active_tps", "steady_itl_ms", "onload_p99_ms", "cpu_ms_token")
              and len(v) > 1 and mean(v)}
        summaries.append(dict(matrix=matrix, arm=arm, runs=ids, median={k: median(v) for k, v in metrics.items()},
                              cv_pct=cv))
    result.update(excluded_status_runs=skipped, summaries=summaries, diagnostics=diagnostics)
    if detail:
        result["timing"] = timing
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="parent of review/ and optional final/archive-verify.json")
    parser.add_argument("--detail", action="store_true", help="include per-run timing metrics")
    args = parser.parse_args(argv)
    try:
        report = audit(args.root, detail=args.detail)
        print(json.dumps({k: v for k, v in report.items() if k not in ("summaries", "timing", "diagnostics")},
                         allow_nan=False))
        for summary in report["summaries"]:
            print(json.dumps(summary, allow_nan=False))
        for key in ("diagnostics", "timing"):
            for rid, record in report.get(key, {}).items():
                print(json.dumps(dict(run=rid, **{key: record}), allow_nan=False))
    except BrokenPipeError:
        return 0
    except (OSError, KeyError, ValueError, TypeError, ZeroDivisionError, IndexError):
        print("Cannot reconstruct the archive. Check integrity, complete sampling and metric consistency.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
