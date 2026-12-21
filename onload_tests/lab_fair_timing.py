"""Compare the same Worker steps through end-sync, or through a separate preattention fence."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import re

import numpy as np

from . import lab_campaign, lab_review


_PHASES = ("resolve_submit_ns", "plan_export_ns", "onload_ns", "attention_and_drain_ns")
_DURATION = (*_PHASES, "wall_ns", "thread_cpu_ns", "incremental_write_ns")
_OPTIONAL = ("gpu_refill_ns", "gpu_service_ns", "gpu_service_cpu_ns", "gpu_copy_window_ns",
             "gpu_exposed_wait_ns", "gpu_credit_wait_ns", "read_direct_plan_ns", "read_direct_visible_ns",
             "direct_lookup_ns", "direct_local_copy_ns", "direct_post_ns", "direct_poll_ns")
_WRITE_NS = ("write_base_cache_ns", "write_base_read_ns", "write_bind_ns", "write_submit_ns",
             "write_drain_ns", "commit_ns")
_WRITE_COUNTS = ("write_base_cache_hits", "write_base_cache_misses", "write_base_cache_bypasses",
                 "write_base_cache_hit_bytes", "write_base_cache_store_bytes", "write_base_read_bytes")
_EXTRA = ("native_copy_submit_ns", "stream_resolve_ns", "stream_onload_ns", "stream_attention_ns",
          "gpu_native_submit_ns", "gpu_wait_notice_ns", "gpu_lookup_submit_ns",
          "gpu_miss_export_ns", "gpu_queue_wait_ns", "graph_query_submit_ns", "graph_submit_ns", *_OPTIONAL)
_COUNTERS = ("graph_replays", "gpu_scatter_bytes", "gpu_hit_rows", "gpu_miss_rows", "gpu_notice_calls", "gpu_plan_bytes", "direct_bytes",
             "gpu_status_calls", "gpu_kept_newest", "gpu_refill_rows", "direct_transfers", "direct_control_calls", "read_native_calls",
             "read_worker_slot_batches", "direct_wr_count", "direct_cqe_count", "row_cache_hits",
             "row_cache_misses", "read_selected_bytes", "gpu_credit_bytes", "direct_issuer_batches",
             "direct_poll_calls", "direct_empty_polls", "direct_sge_count", "direct_post_calls",
             *_WRITE_COUNTS)
_Q = (50, 95, 99)
_DRAWS = 2000


def _check(ok, msg):
    if not ok:
        raise ValueError(msg)


def _quantiles(values):
    size = values.shape[-1]
    kth = [(q * size - 1) // 100 for q in _Q]
    return np.partition(values, kth, axis=-1)[..., kth]


def _stats(values):
    return dict(zip(("p50", "p95", "p99"), _quantiles(values.ravel()).tolist()),
                mean=float(values.mean()), maximum=int(values.max()))


def _weights(n):
    if n < 8:
        return None
    ids = np.random.default_rng(4090).integers(n, size=(_DRAWS, n))
    return np.asarray([np.bincount(row, minlength=n) for row in ids])


def _pooled_draws(values, weights):
    # Invert the weighted CDF without materializing 2,000 copies of a long replay.
    ordered = np.sort(values, axis=1)
    population = np.sort(ordered.ravel())
    ranks = (np.asarray(_Q) * population.size + 99) // 100
    low = np.zeros((len(weights), len(ranks)), dtype=np.int64)
    high = np.full_like(low, population.size - 1)
    while (low < high).any():
        mid = (low + high) // 2
        pivot = population[mid]
        counts = np.zeros_like(low)
        for i, run in enumerate(ordered):
            counts += np.searchsorted(run, pivot, side="right") * weights[:, i, None]
        above = counts >= ranks
        low = np.where(above, low, mid + 1)
        high = np.where(above, mid, high)
    return population[low]


def _ci(draws):
    ordered = np.sort(draws, axis=0)
    return np.stack((ordered[len(draws) // 40], ordered[-1 - len(draws) // 40]), axis=-1).tolist()


def _paired(first, second, weights):
    paired = _quantiles(second) - _quantiles(first)
    pooled = _quantiles(second.ravel()) - _quantiles(first.ravel())
    result = dict(pooled_delta_ns=pooled.tolist(), mean_run_delta_ns=paired.mean(axis=0).tolist(),
                  improved_pairs=(paired < 0).sum(axis=0).tolist())
    if weights is not None:
        result["mean_run_ci95_ns"] = _ci(weights @ paired / len(paired))
        if first.size >= 1000:
            result["pooled_ci95_ns"] = _ci(_pooled_draws(second, weights) - _pooled_draws(first, weights))
    return result


def _verify_schedule(path, schedule, s, info):
    name = path.name
    variant, switches = schedule["variants"][name]
    if "args" in schedule:
        from . import lab_row_pair
        lab_row_pair.verify(argparse.Namespace(**schedule["args"]), variant, path, switches)
        return
    arm, place, *flags = lab_campaign.cases()[variant]
    samples = schedule["steps"] if schedule["sequence"] == "decode" else schedule["iterations"]
    placement = None if place == "memory" else "fixture" if schedule["fixture"] else place
    _check(s["arm"] == arm and s["placement"] == placement and s["samples"] == samples
           and s["device"] == ("cpu" if schedule["fixture"] else "cuda")
           and schedule["flags"][name] == [arm, place, *flags], "worker case differs from schedule")
    for field, flag, default in (("pipeline", "--pipeline", "sync"), ("tail_mode", "--tail", "commit"),
                                 ("seal_every", "--seal-every", "0")):
        expected = flags[flags.index(flag) + 1] if flag in flags else default
        _check(str(s[field]) == expected, "worker policy differs from schedule")
    lab_campaign._confirm_source(variant, info, schedule["ablate"], name)
    lab_campaign._confirm_variant(info, switches)


def _columns(rows, totals, gc_trace=False):
    _check(all(type(r[k]) is int and 0 <= r[k] < 1 << 60 for r in rows for k in _DURATION),
           "invalid step duration")
    columns = {k: np.asarray([r[k] for r in rows], dtype=np.int64) for k in _DURATION}
    columns["pre_attention_ns"] = columns["wall_ns"] - columns["attention_and_drain_ns"]
    columns["with_write_ns"] = columns["wall_ns"] + columns["incremental_write_ns"]
    columns["newest"] = np.asarray([bool(r["newest"]) for r in rows])
    columns["update"] = np.asarray(["direct_update" in r for r in rows])
    for key in (*_EXTRA, *_COUNTERS, *_WRITE_NS):
        if key in _WRITE_NS or key in _WRITE_COUNTS:
            if not any(key in r.get("direct_update", {}) for r in rows):
                continue
            values = [r.get("direct_update", {}).get(key, 0) for r in rows]
        else:
            if key not in totals:
                continue
            if key in _EXTRA and key not in _OPTIONAL and any(key not in r["metrics"] for r in rows):
                continue
            values = [r["metrics"].get(key, 0) for r in rows]
        _check(all(type(v) is int and 0 <= v < 1 << 60 for v in values), "invalid metric")
        columns[key] = np.asarray(values, dtype=np.int64)
    if "write_base_cache_ns" in columns:
        for name in (*_WRITE_COUNTS, "write_base_read_ns"):
            columns.setdefault(name, np.zeros_like(columns["wall_ns"]))
    if gc_trace:
        for phase in ("wall", "onload"):
            spans = [sum(ns for event in row.get("gc_overlap", ()) for k, ns in event["phases_ns"].items()
                         if k != "pre_step" and (phase == "wall" or phase == k)) for row in rows]
            _check(all(type(ns) is int and 0 <= ns <= row[phase+"_ns"] for ns, row in zip(spans, rows)),
                   "invalid GC overlap")
            columns["gc_" + phase + "_ns"] = np.asarray(spans, dtype=np.int64)
    if "gpu_cache_bytes" in totals:
        sizes = [r["metrics"].get("gpu_cache_bytes", 0) for r in rows]
        _check(all(type(v) is int and 0 <= v < 1 << 60 for v in sizes), "invalid GPU footprint")
        columns["gpu_cache_capacity"] = np.asarray(sizes)
    if "gpu_hit_rows" in columns:
        for name in ("direct_transfers", "direct_bytes", "gpu_refill_rows"):
            columns.setdefault(name, np.zeros_like(columns["wall_ns"]))
    return columns


def _read(path, schedule, workload, series, timing, seen):
    signature, info = lab_review.inspect(path)
    s = json.loads((path / "summary.json").read_bytes())
    _check(signature == workload and s["worker"] and s["timing"] in ("end_sync", "fenced")
           and s["quantile"] == "nearest_rank", "not the same verified Worker workload")
    _check((s["sequence"], s["timing"], s["diagnostic"]) == timing, "instrumentation differs from schedule")
    _check(s["sequence"] in ("decode", "second"), "unsupported sequence")
    _verify_schedule(path, schedule, s, info)
    _check(not s.get("gc_trace", {}).get("dropped"), "dropped GC diagnostics")
    active = info["active"]
    _check(s["sequence"] != "decode" or s["samples"] >= 2, "decode needs at least two steps")
    _check(series == dict(onload_p50=active["timings"]["onload_ns"]["p50"],
                          onload_p99=active["timings"]["onload_ns"]["p99"],
                          wall_p99=active["timings"]["wall_ns"]["p99"],
                          with_write_p99=info["step_including_write_ns"]["p99"],
                          cpu_mean=active["timings"]["thread_cpu_ns"]["mean"],
                          sequence_per_step=info["critical_path_ns"] / s["samples"]),
           "per-run report does not match the recorded steps")
    raw = (path / "steps.jsonl").read_bytes()
    identity = sha256(raw).digest()
    _check(identity not in seen, "repeated steps file")
    seen.add(identity)
    rows = [json.loads(line) for line in raw.splitlines()[-active["samples"]:]]
    columns = _columns(rows, active["totals"], "gc_trace" in s)
    if s["arm"] == "native" and not s.get("cuda_graph", {}).get("fused"):
        _check("native_copy_submit_ns" in columns and (columns["native_copy_submit_ns"] <= columns["onload_ns"]).all(),
               "missing native submit evidence")
    flags = s.get("runtime", {}).get("flags", {})
    metadata = dict(arm=s["arm"], placement=s["placement"], source=s.get("direct_options", {}).get("source"),
                    pipeline=s["pipeline"], tail_mode=s["tail_mode"], seal_every=s["seal_every"],
                    device=s["device"], timing=s["timing"], diagnostic=s["diagnostic"], sequence=s["sequence"],
                    queue=bool(s.get("miss_queue")), graph=bool(s.get("cuda_graph")),
                    fused=bool(s.get("cuda_graph", {}).get("fused")),
                    keep_newest=flags.get("HISPARSE_LAB_KEEP_NEWEST"),
                    gpu_cache_peak_bytes=s.get("gpu_directory", {}).get("cache_bytes"),
                    gpu_hits=flags.get("HISPARSE_LAB_GPU_HITS"), actual_worker=s["worker"]["worker_revision"],
                    mapped=s.get("mapped_confirmed"), export=s["export"], warmup=s["warmup"],
                    policy=s.get("direct_policy"), gc_trace="gc_trace" in s, gc_policy=s.get("gc_policy"),
                    write_base_bytes=int(flags.get("HISPARSE_LAB_WRITE_BASE_BYTES") or "0"),
                    data_receipt=flags.get("HISPARSE_PRIVATE_DATA_RECEIPT") == "1",
                    host_slab_bytes=s.get("direct_options", {}).get("slab_bytes"),
                    row_cache_bytes=(s.get("row_cache") or {}).get("capacity_bytes"))
    lifecycle = dict(critical_per_measured_step_ns=info["critical_path_ns"] / s["samples"],
                     history_ns=s["history_ns"], release_ns=s["release_ns"],
                     tail_drain_ns=s.get("tail_write", {}).get("drain_ns", 0))
    if s.get("miss_queue"):
        q = s["miss_queue"]
        metadata.update(issuer_cpu=q["cpu"], parks_ns=q["park_ns"], spins=q["spins"], timeout_ns=q["timeout_ns"])
        metadata.update(early=q.get("early", False), native_issuer=q.get("native", False),
                        max_park_ns=q.get("max_park_ns", q["park_ns"]))
        lifecycle["issuer_thread_ns"] = q["thread_ns"]
    if s.get("cuda_graph"):
        lifecycle["graph_setup_ns"] = s["cuda_graph"]["setup_ns"]
    if s.get("gpu_directory"):
        lifecycle["gpu_directory_ns"] = s["gpu_directory"]["setup_ns"]
    _check(metadata["gc_policy"] in (None, "normal", "collect", "freeze"), "unknown GC policy")
    for key in ("direct_open_ns", "direct_prepare_ns", "sequence_wall_ns", "process_cpu_ns",
                "gc_start_ns", "gc_end_ns", "gc_frozen", "peak_rss_kib"):
        if key in s:
            _check(type(s[key]) is int and 0 <= s[key] < 1 << 60, "invalid lifecycle metric")
            lifecycle[key] = s[key]
    return metadata, lifecycle, columns


def _cohort(arrays, mask):
    steps = int(mask.sum())
    contributing = int(mask.any(axis=1).sum())
    timings, counts, distributions = {}, {}, {}
    if steps:
        for key, values in arrays.items():
            if key.endswith("_ns"):
                timings[key] = _stats(values[mask])
            elif key in _COUNTERS:
                counts[key] = int(values[mask].sum())
                distributions[key] = _stats(values[mask])
    return dict(count=steps, contributing_rounds=contributing, exploratory=steps < 1000 or contributing < 8,
                timings_ns=timings, counts=counts, step_counts=distributions)


def _gpu_cohorts(arrays):
    if "gpu_hit_rows" not in arrays or "gpu_miss_rows" not in arrays:
        return {}
    hits, misses = arrays["gpu_hit_rows"] > 0, arrays["gpu_miss_rows"] > 0
    return {name: _cohort(arrays, mask) for name, mask in (
        ("cold_only", ~hits & misses), ("mixed", hits & misses), ("hot", hits & ~misses), ("empty", ~hits & ~misses))}


def _case(root, name, schedule, paired, timing, seen):
    series = paired["cases"][name]
    orders = schedule["orders"]
    _check(len(series["rounds"]) == len(orders), "missing round summaries")
    samples = []
    settings = []
    setup = []
    for i, recorded in enumerate(series["rounds"]):
        path = root / f"r{i:03d}" / name
        meta, costs, cols = _read(path, schedule, paired["workload"], recorded, timing, seen)
        settings.append(meta)
        setup.append(costs)
        samples.append(cols)
    _check(all(meta == settings[0] for meta in settings), "runtime path changed between rounds")
    _check(all(costs.keys() == setup[0].keys() for costs in setup), "lifecycle observations differ between rounds")
    for key in _COUNTERS:
        if any(key in s for s in samples):
            for s in samples:
                if key not in s:
                    s[key] = np.zeros_like(s["wall_ns"])
    common = set.intersection(*(set(s) for s in samples))
    arrays = {k: np.stack([s[k] for s in samples]) for k in sorted(common)}
    n = arrays["wall_ns"].size
    _check(n == series["active_steps"], "active step count mismatch")
    timing_ns = {k: _stats(v) for k, v in arrays.items() if k.endswith("_ns")}
    for key, stats in timing_ns.items():
        stats["mean_run_quantiles"] = _quantiles(arrays[key]).mean(axis=0).tolist()
    totals = {k: int(arrays[k].sum()) for k in _COUNTERS if k in arrays}
    if "gpu_cache_capacity" in arrays:
        settings[0]["gpu_cache_peak_bytes"] = int(arrays["gpu_cache_capacity"].max())
    cold = {}
    if settings[0]["queue"]:
        mask = arrays["gpu_miss_rows"] > 0
        cold["count"] = int(mask.sum())
        for k in ("gpu_queue_wait_ns", *_OPTIONAL):
            device_timer = k in ("gpu_queue_wait_ns", "gpu_copy_window_ns", "gpu_exposed_wait_ns")
            if k in arrays and mask.any() and (not device_timer or settings[0]["device"] == "cuda"):
                cold[k] = _stats(arrays[k][mask])
    lifecycle = {k: sum(x[k] for x in setup) / len(setup) for k in setup[0] if k.endswith("_ns")}
    sequence = {k: [x[k] for x in setup] for k in ("sequence_wall_ns", "process_cpu_ns", "issuer_thread_ns",
                "gc_start_ns", "gc_end_ns", "critical_per_measured_step_ns") if k in setup[0]}
    resources = {k: _stats(np.asarray([x[k] for x in setup])) for k in ("peak_rss_kib", "gc_frozen") if k in setup[0]}
    gc = {k: dict(steps=int((arrays[k] > 0).sum()), total_ns=int(arrays[k].sum()))
          for k in ("gc_wall_ns", "gc_onload_ns") if k in arrays}
    return arrays, dict(**settings[0], active_steps=n, active_ns=timing_ns, active_counts=totals, cold_steps=cold,
                        gpu_cohorts=_gpu_cohorts(arrays), write_steps=_cohort(arrays, arrays["update"]),
                        lifecycle_mean_ns=lifecycle, sequence_rounds_ns=sequence, resources=resources, gc_overlap=gc)


def _group(base, other, mask, fenced):
    if not mask.any():
        return None
    keys = ("wall_ns", "with_write_ns") + (("pre_attention_ns",) if fenced else ())
    return dict(steps=int(mask.sum()), contributing_rounds=int(mask.any(axis=1).sum()),
                exploratory=int(mask.sum()) < 1000 or int(mask.any(axis=1).sum()) < 8,
                mean_paired_delta_ns={k: float((other[k][mask] - base[k][mask]).mean()) for k in keys},
                wall_ns=[_stats(x["wall_ns"][mask]) for x in (base, other)])


def _matched_mixed(base, other, weights):
    keys = ("gpu_hit_rows", "gpu_miss_rows")
    if any(k not in arm for k in keys for arm in (base, other)):
        return dict(eligible=False, reason="missing_gpu_partition")
    unequal = (base[keys[0]] != other[keys[0]]) | (base[keys[1]] != other[keys[1]])
    if unequal.any():
        return dict(eligible=False, reason="different_row_counts", unmatched_steps=int(unequal.sum()))
    mask = (base[keys[0]] > 0) & (base[keys[1]] > 0)
    if not mask.any():
        return dict(eligible=False, reason="no_mixed_step")
    result = _group(base, other, mask, False)
    result["eligible"] = True
    first, second = (arm["wall_ns"][mask] for arm in (base, other))
    widths = mask.sum(axis=1)
    if np.all(widths == widths[0]):
        result.update(_paired(first.reshape(len(mask), -1), second.reshape(len(mask), -1), weights))
    else:
        result["exploratory"] = True
        result["pooled_delta_ns"] = (_quantiles(second) - _quantiles(first)).tolist()
    return result


def _compare(base, other, a, b, weights):
    _check(base["wall_ns"].shape == other["wall_ns"].shape and np.array_equal(base["newest"], other["newest"]),
           "selected cohorts differ")
    fenced = a.get("timing") == b.get("timing") == "fenced" and not (a.get("fused") or b.get("fused"))
    keys = ("wall_ns", "with_write_ns", "thread_cpu_ns") + (("pre_attention_ns", "onload_ns") if fenced else ())
    effects = {k: _paired(base[k], other[k], weights) for k in keys}
    masks = dict(history=~other["newest"], newest=other["newest"])
    if "gpu_hit_rows" in other or "gpu_miss_rows" in other:
        misses = other.get("gpu_miss_rows", np.zeros_like(other["wall_ns"]))
        masks.update(gpu_all_hit=(other.get("gpu_hit_rows", 0) > 0) & (misses == 0),
                     gpu_miss=misses > 0)
    if "direct_transfers" in other:
        masks.update(direct_transfer=other["direct_transfers"] > 0, no_direct_transfer=other["direct_transfers"] == 0)
    groups = {k: _group(base, other, v, fenced) for k, v in masks.items() if v.any()}
    sequence = {}
    for key, values in a.get("sequence_rounds_ns", {}).items():
        if key in b.get("sequence_rounds_ns", {}):
            diff = np.asarray(b["sequence_rounds_ns"][key]) - np.asarray(values)
            sequence[key] = dict(mean_delta_ns=float(diff.mean()), improved_pairs=int((diff < 0).sum()))
            if weights is not None:
                sequence[key]["mean_ci95_ns"] = _ci(weights @ diff / len(diff))
    return dict(same_tail_policy=(a["tail_mode"], a["seal_every"]) == (b["tail_mode"], b["seal_every"]),
                same_receipt=a.get("data_receipt") == b.get("data_receipt"),
                effects=effects, candidate_cohorts=groups, matched_mixed=_matched_mixed(base, other, weights),
                paired_sequence=sequence)


def _native_gap(quantiles, weights):
    if "native" not in quantiles:
        return {}
    reports = {}
    for name, q in quantiles.items():
        if not name.endswith(("-gpu", "-gpu-keep")):
            continue
        original = name.split("-gpu")[0]
        if original not in quantiles:
            continue
        fields = reports[name] = {}
        for k, candidate in q.items():
            gap = quantiles[original][k] - quantiles["native"][k]
            saved = quantiles[original][k] - candidate
            fields[k] = {}
            for i, p in enumerate(_Q):
                d = gap[:, i].mean()
                r = fields[k][f"p{p}"] = dict(initial_ns=float(d), saved_ns=float(saved[:, i].mean()))
                if d <= 0 or weights is None:
                    continue
                denom = weights @ gap[:, i]
                if np.any(denom <= 0):
                    continue
                r.update(fraction=float(saved[:, i].mean() / d),
                         fraction_ci95=np.percentile((weights @ saved[:, i]) / denom, [2.5, 97.5]).tolist())
    return reports


def report(root, baseline=None, cases=None):
    root = Path(root)
    schedule = json.loads((root / "schedule.json").read_bytes())
    raw = (root / "paired.json").read_bytes()
    paired = json.loads(raw)
    orders, known = schedule["orders"], paired["cases"]
    _check(all(re.fullmatch("[a-zA-Z0-9_-]+", k) for k in known) and orders
           and orders[0][0] == paired["baseline"]
           and orders == lab_campaign.plan(orders[0], len(orders), known=known)
           and set(orders[0]) == set(known), "missing or invalid paired schedule")
    baseline = baseline or paired["baseline"]
    cases = list(known) if cases is None else cases
    _check(baseline in cases and set(cases) <= set(known) and len(set(cases)) == len(cases), "unknown or duplicate arm")
    args = schedule.get("args", schedule)
    timing = args["sequence"], "fenced" if args["fence"] else "end_sync", args["diagnose"]
    seen = set()
    base, summary = _case(root, baseline, schedule, paired, timing, seen)
    result = {baseline: summary}
    comparisons = {}
    n = len(orders)
    weights = _weights(n)
    keys = ("wall_ns", "with_write_ns") + (("pre_attention_ns",) if timing[1] == "fenced" else ())
    quantiles = {baseline: {k: _quantiles(base[k]) for k in keys}}
    for name in cases:
        if name == baseline:
            continue
        other, summary = _case(root, name, schedule, paired, timing, seen)
        result[name] = summary
        quantiles[name] = {k: _quantiles(other[k]) for k in keys}
        comparisons[name] = _compare(base, other, result[baseline], summary, weights)
    return dict(workload=paired["workload"], paired_sha256=sha256(raw).hexdigest(),
                steps_sha256=sha256(b"".join(sorted(seen))).hexdigest(),
                baseline=baseline, rounds=n, quantiles=["p50", "p95", "p99"], device=summary["device"],
                preattention_completion_boundary=timing[1] == "fenced",
                instrumented=timing[2] or timing[1] == "fenced" or any(s["gc_trace"] for s in result.values()),
                p99_exploratory=n < 8 or base["wall_ns"].size < 1000,
                scope=dict(primary="wall_ns through attention and drain; with_write adds the preceding mirror",
                           active="decode excludes first step; second excludes warmup; means of run quantiles are separate",
                           native="copy submit is a subset of onload; verification export is outside the wall",
                           cpu="thread_cpu_ns excludes service threads and incremental write",
                           graph="fused onload and pre_attention are submission only, including attention launch",
                           issuer="issuer_thread_ns covers the whole thread including polling, checks and warmup",
                           onload_ns="host interval after export; native copy submission can be asynchronous",
                           pre_attention_ns="resolve + export + onload; completion only with explicit fence",
                           stream="CUDA event intervals can include host submission stalls",
                           lifecycle="critical includes first decode step and final drain; sequence wall includes checks and warmup",
                           resources="process CPU spans all threads in sequence; peak RSS is process lifetime, gc_frozen counts objects",
                           cohorts="ordinary GPU rows only, excluding newest; optional stages are zero on steps without that work",
                           queue="copy window + exposed wait = GPU queue interval, overlapping issuer CPU and READ intervals",
                           matched_mixed="same workload and row counts at every ordinal; only wall_ns is compared across issuers",
                           pairing="candidate minus baseline; cohort wall_ns=[baseline,candidate] at candidate-selected ordinals",
                           bootstrap="2000 matched round draws; seed 4090; mean-run and pooled quantile deltas differ"),
                cases=result, candidate_minus_baseline=comparisons, native_gap=_native_gap(quantiles, weights))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--cases", nargs="+")
    parser.add_argument("--baseline")
    parser.add_argument("--out", type=Path)
    a = parser.parse_args(argv)
    try:
        result = report(a.directory, a.baseline, a.cases)
    except (OSError, KeyError, ValueError, TypeError, IndexError, AttributeError, RuntimeError) as exc:
        parser.error(f"invalid paired Worker evidence ({type(exc).__name__})")
    chunks, width = [], 0
    for token in json.JSONEncoder(allow_nan=False, separators=(",", ":")).iterencode(result):
        if width + len(token) > 4096:
            chunks.append("\n")
            width = 0
        chunks.append(token)
        width += len(token)
    text = "".join(chunks)
    if a.out:
        with a.out.open("x", encoding="utf-8") as out:
            print(text, file=out)
    else:
        print(text)


if __name__ == "__main__":
    main()
