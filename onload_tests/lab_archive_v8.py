"""Audit the sanitized V8 transcript without executing commands or exporting raw strings."""

import argparse
from collections import Counter, defaultdict
import csv
from hashlib import sha256
import json
from math import isclose, isfinite
from pathlib import Path
from random import Random
import re
from statistics import fmean


_FILES = ("rounds-all.csv", "counters-identity.csv", "rows-cost-paired.csv", "gc-summary.csv",
          "gc-slow-steps.csv", "gc-lag-analysis-onset.json.txt", "gc-lag-analysis-wall.json.txt",
          "diag128-counters.csv", "probe-sdk-packed-r9.csv", "profile-a-worker-counters.csv")
_TIMES = ("onset_p50", "onset_p99", "wall_p99", "with_write_p99", "sequence_per_step", "cpu_mean")
_CASES = {
    "base": "hbm native pinned mapped local read pool-read write",
    "sdk": "local-page-28 local-exact-28 remote-page-28 remote-exact-28",
    "pool-row": "off s256 m256 d256 a256", "local-row": "off s256 m256 a256",
    "seals": "pool-read pool-read-async pool-read-checkpoints pool-read-private pool-read-combined",
    "steps": "pool-read pool-read-event pool-read-tiles pool-read-mapped",
    "wire": "pool-read pool-read-adaptive pool-read-scale-span",
    "r9/pool-read-r9": "pool-read", "r9/rows-cost-r9": "off d256",
    **{group: "control candidate" for group in ("source", "local-plan", "remote-plan", "local-bindings",
        "remote-bind", "remote-bind-fixed2", "local-slots", "pool-slots", "pool-fast", "pool-fill",
        "pool-join", "pool-hybrid")},
}
_GC = ("gc-hbm", "gc-native", "gc-local", "gc-read", "gc-pool-read", "gc-pool20k", "gc-pool-decode")
_COST = ("onload_ns", "wall_ns", "thread_cpu_ns", "attention_and_drain_ns", "incremental_write_ns",
         "read_direct_plan_ns", "read_direct_visible_ns", "row_cache_plan_ns", "row_cache_assemble_ns",
         "gather_submit_ns", "gather_drain_release_ns", "read_direct_descriptors_ns", "read_other_ns",
         "direct_transfer_ns", "direct_lookup_ns", "direct_post_ns", "direct_poll_ns",
         "framework_outside_direct_ns", "onload_outside_framework_ns", "onload_except_visible_ns",
         "direct_bytes", "read_selected_bytes", "direct_transfers", "direct_wr_count", "direct_cqe_count",
         "direct_sge_count", "direct_post_calls", "row_cache_hits", "row_cache_misses",
         "row_cache_fill_copy_bytes", "row_cache_direct_rows")


def _require(ok, what):
    if not ok:
        raise ValueError("invalid V8 " + what)


def sections(source):
    source = Path(source)
    if source.is_dir():
        return {name: (source / name).read_text(encoding="utf-8").strip() for name in _FILES}
    parts = re.split(r"^=== \./([^/\n]+) ===$", source.read_text(encoding="utf-8"), flags=re.M)
    labels = parts[1::2]
    _require(len(labels) == len(set(labels)) and set(_FILES) <= set(labels), "section set")
    return {name: body.strip() for name, body in zip(labels, parts[2::2], strict=True) if name in _FILES}


def _table(body, rows):
    data = list(csv.DictReader(body.splitlines()))
    _require(len(data) == rows and all(None not in row and None not in row.values() for row in data),
             "CSV row count or width")
    return data


def _estimate(values):
    n = len(values)
    item = dict(delta_us=round(fmean(values), 4), faster=sum(v < 0 for v in values))
    if n >= 8:
        rng = Random(4090)
        draws = sorted(fmean(rng.choices(values, k=n)) for _ in range(2000))
        item["ci95_us"] = [round(draws[i], 4) for i in (50, -51)]
    return item


def _rounds(files):
    arms = defaultdict(dict)
    for row in _table(files["rounds-all.csv"], 490):
        records = arms[row["group"], row["case"]]
        values = [float(row[key + "_ns"]) / 1000 for key in _TIMES]
        _require(row["round"] not in records and all(isfinite(v) and v >= 0 for v in values),
                 "round identity or latency")
        records[row["round"]] = (int(row["active_steps"]), values)
    identity = _table(files["counters-identity.csv"], 101)
    counters = {(r["group"], r["case"]): r for r in identity if r["round"] == "r000"}
    _require(len(counters) == len(arms) == 101 and counters.keys() == arms.keys(), "round 0 coverage")
    groups = {}
    for group, spec in _CASES.items():
        names = spec.split()
        n = 2 if group in ("steps", "sdk", "wire") else 8
        size = n * (1024 if group == "remote-bind-fixed2" else 127)
        ids = [f"r{i:03d}" for i in range(n)]
        stats, paired = {}, {}
        for name in names:
            rows = arms[group, name]
            _require(rows.keys() == set(ids) and {t for t, _ in rows.values()} == {size}, "round grid")
            stats[name] = {k: round(fmean(rows[i][1][j] for i in ids), 4) for j, k in enumerate(_TIMES)}
            if name != names[0]:
                control = arms[group, names[0]]
                paired[name] = {k: _estimate([rows[i][1][j]-control[i][1][j] for i in ids])
                                for j, k in enumerate(_TIMES) if k in ("onset_p99", "wall_p99", "sequence_per_step")}
        groups[group] = dict(rounds=n, active_samples_per_arm=size, mean_of_round_metrics_us=stats,
                             baseline=names[0], paired_round_differences=paired)
    keys = ("read_joined_calls", "read_worker_slot_batches", "direct_transfers", "direct_wr_count",
            "direct_cqe_count", "direct_sge_count", "direct_post_calls", "direct_poll_calls",
            "direct_empty_polls", "row_cache_hits", "row_cache_misses")
    selected = {}
    for group in ("source", "remote-plan", "pool-fill", "pool-join", "r9/rows-cost-r9"):
        selected[group] = {}
        for name in _CASES[group].split():
            row = counters[group, name]
            c = {k: int(row[k]) for k in keys if row[k]}
            _require(c["direct_wr_count"] == c["direct_cqe_count"] and
                     0 <= c["direct_empty_polls"] <= c["direct_poll_calls"], "completion counts")
            selected[group][name] = c
    return dict(csv_rows=490, arms=len(arms), groups=groups, first_round_only=selected)


def _cost(body):
    header, *rows = csv.reader(body.splitlines())
    # The field CSV omitted the 'metric' header between 'metric_block' and 'context'.
    _require(header[2:4] == ["metric_block", "context"] and len(rows) == 119, "cost header")
    columns = {"measured": {}, "active": {}, "active_pooled_p99": {}}
    seen = set()
    for row in rows:
        _require(len(row) == len(header)+1, "cost record width")
        base, case, phase, key, context, x, y, delta, lo, hi, pairs, raw = row
        _require((base, case, pairs) == ("off", "d256", "8") and "timing=end_sync" in context and
                 phase in columns and (phase, key) not in seen, "cost context")
        seen.add((phase, key))
        if key not in _COST and not (phase == "active_pooled_p99" and key in ("onload", "wall", "with_write")):
            continue
        a, b, d = map(float, (x, y, delta))
        _require(0 <= a < 1e13 and 0 <= b < 1e13 and isclose(b-a, d, abs_tol=1e-5), "cost delta")
        info = dict(off=a, d256=b, delta=d)
        if phase == "active_pooled_p99":
            _require(int(lo) <= d <= int(hi), "pooled bounds")
            info["reported_ci95_ns"] = [int(lo), int(hi)]
        else:
            diffs = list(map(float, raw.split(";")))
            _require(len(diffs) == 8 and isclose(fmean(diffs), d, abs_tol=1e-5), "cost pair means")
            info["lower_pairs"] = sum(v < 0 for v in diffs)
        columns[phase][key] = info
    _require(len(columns["active_pooled_p99"]) == 3, "pooled p99 coverage")
    for phase in ("measured", "active"):
        m = columns[phase]
        _require(m.keys() == set(_COST), "cost coverage")
        for arm in ("off", "d256"):
            _require(isclose(m["onload_ns"][arm], m["read_direct_visible_ns"][arm] +
                             m["onload_except_visible_ns"][arm]) and
                     m["direct_wr_count"][arm] == m["direct_cqe_count"][arm], "cost identity")
        _require(m["direct_bytes"]["d256"] == 584*m["row_cache_misses"]["d256"] and
                 m["read_selected_bytes"]["off"] == 584*(m["row_cache_hits"]["d256"] +
                                                         m["row_cache_misses"]["d256"]), "row identity")
    return columns


def _gc(files):
    data = defaultdict(dict)
    for row in _table(files["gc-slow-steps.csv"], 1044):
        group, number = row["group"], int(row["ordinal"])
        wall = int(row["wall_ns"])
        _require(group in _GC and number not in data[group] and wall > 1000000 and
                 wall == sum(int(row[k]) for k in ("resolve_submit_ns", "plan_export_ns",
                                                    "onset_ns", "attention_and_drain_ns")), "slow step")
        data[group][number] = row
    summary = {}
    for entry in _table(files["gc-summary.csv"], 7):
        name = entry["group"]
        items = data[name]
        slow = {k: v for k, v in items.items() if int(v["onset_ns"]) > 1000000}
        overlap = sum(int(r["gc_overlaps"]) > 0 for r in items.values())
        _require(name in _GC and name not in summary and not entry["slow_rows_dropped_cap"] and
                 len(items) == int(entry["slow_wall_gt1ms"]) and len(slow) == int(entry["slow_onset_gt1ms"])
                 and overlap == int(entry["slow_steps_with_gc"]), "GC summary counts")
        summary[name] = dict(measured=int(entry["measured"]), wall_gt_1ms=len(items), wall_slow_with_gc=overlap,
            gc_events_in_steps=int(entry["gc_events_in_steps"]), onload_gt_1ms=len(slow),
            onload_slow_ordinals=sorted(slow), slow_lag3840_pairs=sum(k-3840 in slow for k in slow),
            onload_slow_by_step_gc=dict(Counter(str(int(v["gc_generation"])) if v["gc_generation"] else "none"
                                               for v in slow.values())),
            max_wall_without_gc_ns=max((int(r["wall_ns"]) for r in items.values() if not int(r["gc_overlaps"])),
                                       default=None),
            wall_over_10ms=[{k: int(r[k]) for k in ("ordinal", "wall_ns", "onset_ns", "attention_and_drain_ns",
                                                    "gc_duration_ns", "gc_generation")}
                            for r in items.values() if int(r["wall_ns"]) > 10000000])
    for stage, metric in (("onset", "onload"), ("wall", "wall")):
        body = files[f"gc-lag-analysis-{stage}.json.txt"]
        record = json.loads(re.sub(r'("tid"\s*:\s*)<id>', r"\1null", body))
        counts, trace = record["counts"], record["trace"]
        _require(record["metric"] == metric and record["exclusive_threshold_ns"] == 1000000 and
                 record["lag"] == 3840 and not trace["dropped"] and
                 counts["slow"] == summary["gc-read"][metric+"_gt_1ms"],
                 "GC trace consistency")
        field = "onset_ns" if stage == "onset" else "wall_ns"
        for top in record["top"]:
            _require(int(data["gc-read"][top["ordinal"]][field]) == top[metric+"_ns"], "GC trace identity")
        _require(len(record["top"]) == min(64, counts["slow"]) and
                 all(row["gc_ns"] <= row[metric+"_ns"] for row in record["top"]), "GC phase bounds")
        summary["gc-read"][metric+"_verified_overlap"] = int(counts["slow_gc_in_interval"])
    return summary


def _diagnostics(files):
    probe = _table(files["probe-sdk-packed-r9.csv"], 144)
    _require(all(row["status"] == "VERIFIED" for row in probe), "SDK probe")
    sdk = {(row["placement"], row["mode"], row["form"], row["field"]): row["value"] for row in probe}
    _require(len(sdk) == len(probe), "SDK probe uniqueness")
    for place in ("local", "remote"):
        for mode in ("legacy", "packed", "singletons"):
            for shape, selected in (("single", 1152), ("mixed", 1160), ("split", 1168)):
                key = (place, mode, shape)
                packed = mode == "singletons" or (mode == "packed" and shape != "single")
                binding = "ReadPackedIntervals" if packed else "ReadIntervals"
                calls = 2 if mode == "legacy" and shape != "single" else 1
                _require(sdk[key + ("binding",)] == binding and int(sdk[key + ("selected_bytes",)]) == selected
                         and int(sdk[key + ("native_calls",)]) == calls, "SDK probe routing")
    diagnostics = {}
    for r in _table(files["diag128-counters.csv"], 8):
        _require(re.fullmatch(r"diag128-(local|remote)-exact-(2|28)", r["group"])
                 and r["case"] in ("packed", "singletons"), "SDK groups")
        key = r["group"]+"/"+r["case"]
        runs = sum(int(r[k] or 0) for k in ("read_pack_runs_2_batches", "read_pack_runs_3_4_batches",
                                           "read_pack_runs_5p_batches"))
        total = int(r["read_pack_batches"])
        _require(key not in diagnostics and runs <= total, "SDK run count")
        diagnostics[key] = dict(native_calls=int(r["read_native_calls"]), batches=total,
                                one_run_batches=total-runs, selected_bytes=int(r["read_selected_bytes"]))
    rows = list(csv.reader(files["profile-a-worker-counters.csv"].splitlines(), delimiter=";"))
    stat = {r[2]: int(r[0]) for r in rows if len(r) >= 3 and r[2] in
            ("instructions", "cycles", "cache-references", "cache-misses")}
    stat.update(ipc=stat["instructions"]/stat["cycles"],
                miss_fraction=stat["cache-misses"]/stat["cache-references"])
    return dict(a_worker_stat=stat, sdk_probe_routes_verified=len(probe)//8, sdk_128_active=diagnostics)


def audit(source):
    files = sections(source)
    return dict(scope="Lab V8 d39c99e, normalized text sections; no GPU queue trials",
                estimates="Means of round metrics. 2000 paired draws, seed 4090. onset denotes onload.",
                row_cost_scope="Reported pooled p99 in ns. Means in ns/step. Traffic per run. Control off, candidate d256.",
                input_sha256={name: sha256(files[name].encode()).hexdigest() for name in _FILES},
                rounds=_rounds(files), row_cost=_cost(files["rows-cost-paired.csv"]), gc=_gc(files),
                diagnostics=_diagnostics(files))


def coverage(requests, pages):
    from hisparse_onload.lab_gpu_hits import ReferenceIndex

    index, mail = ReferenceIndex(pages*64), [0]*1025
    result = dict(rows=pages*64, payload_budget_bytes=pages*37440, total=0, empty=0, hot=0,
                  cold=0, mixed=0, cold_rows=0, hit_rows=0)
    for pairs in requests:
        hits = len(index.split(pairs, mail))
        misses = len(pairs)-hits
        result["total"] += 1
        result["cold_rows"] += misses
        result["hit_rows"] += hits
        result["mixed" if misses and hits else "cold" if misses else "hot" if hits else "empty"] += 1
    return result


def replay_curve(lab_root, vllm_root):
    import hisparse_onload as ops
    from .lab_source import Resolver, source_tree

    with source_tree(lab_root, vllm_root) as (seq, _, _, layer, fixture, _, decode):
        w = seq.Sequence({"probe": {"fixture": fixture}}, (ops, None, None, layer),
                         Resolver(None, True), decode, "cpu", {})
        requests = [ref["pairs"] for ref in w.refs]
        _require(len(requests) == 128 and sum(map(len, requests)) == 14101, "C4 reference trajectory")
        return dict(scope="CPU FIFO projection, immutable history only, no device timing",
                    by_capacity=[coverage(requests, i) for i in range(1, 14)])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", nargs="?", type=Path, help="archive-v8.log or private archive directory")
    parser.add_argument("--lab-root", type=Path, help="instead, predict GPU directory cohorts on the CPU")
    parser.add_argument("--vllm-root", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if bool(args.lab_root) != bool(args.vllm_root) or bool(args.source) == bool(args.lab_root):
        parser.error("supply either the V8 archive or both pinned source roots")
    report = audit(args.source) if args.source else replay_curve(args.lab_root, args.vllm_root)
    with args.output.open("x", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2, allow_nan=False)
        f.write("\n")


if __name__ == "__main__":
    main()
