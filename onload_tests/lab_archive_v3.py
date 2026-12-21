"""Audit the sanitized Lab V3 tables without reading the private field originals."""

import argparse
from collections import Counter, defaultdict
import csv
from hashlib import sha256
import json
from pathlib import Path
from random import Random
import re
from statistics import mean


_METRICS = ("onload_p50_ns", "onload_p99_ns", "wall_p99_ns", "cpu_mean_ns",
            "with_write_p99_ns", "sequence_per_step_ns")
_EXT = ("gpu", "policies", "pipe", "sdk", "tails")
_GROUPS = ("fixed", "decode", "final", "holdout", "planner-cross", *_EXT)
_RESIDENT = ("local", "read", "write")
_ARMS = {"native", "hbm", "mapped", "pinned", "control", "candidate", *_RESIDENT}
_ARMS.update(f"{a}-{b}" for a in _RESIDENT for b in (
    "event", "tiles", "async", "private", "checkpoints", "combined", "mapped", "scale-span", "adaptive"))
_ARMS.update(f"{p}-{method}-{width}" for p in ("local", "remote") for method in ("exact", "page") for width in (2, 28))
_DRAWS, _SEED = 2000, 4090


def _check(condition, msg):
    if not condition:
        raise ValueError("Lab V3: " + msg)


def _csv(text):
    records = csv.DictReader(line for line in text.splitlines() if line and not line.startswith("#"))
    rows = list(records)
    if rows:
        fields = records.fieldnames
        _check(len(set(fields)) == len(fields) and all(None not in r and None not in r.values() for r in rows),
               "malformed table")
    return rows


def _number(value):
    _check(isinstance(value, str) and value.isascii() and value.isdigit(), "expected unsigned integer")
    return int(value)


def _rounds(group, records):
    arms = defaultdict(dict)
    for r in records:
        arm, i = r["arm"], _number(r["round"])
        _check(r["group"] == group and arm in _ARMS and i not in arms[arm], "unexpected group, arm or duplicate round")
        values = {key: _number(r[key]) for key in _METRICS}
        _check(values["onload_p50_ns"] <= values["onload_p99_ns"] <= values["wall_p99_ns"]
               <= values["with_write_p99_ns"], "inconsistent nested timings")
        arms[arm][i] = values
    if not arms:
        return {}
    n = len(next(iter(arms.values())))
    _check(all(set(rounds) == set(range(n)) for rounds in arms.values()), "unmatched process rounds")
    return {name: [runs[i] for i in range(n)] for name, runs in sorted(arms.items())}


def _pair(base, candidate):
    _check(len(base) == len(candidate) and base, "unmatched or empty pairs")
    result = {}
    for key in _METRICS:
        diff = [y[key] - x[key] for x, y in zip(base, candidate)]
        ci = None
        if len(diff) >= 8:
            rng = Random(_SEED)
            sample = sorted(sum(rng.choices(diff, k=len(diff))) / len(diff) for _ in range(_DRAWS))
            ci = [sample[_DRAWS // 40], sample[-1 - _DRAWS // 40]]
        result[key] = dict(mean_delta_ns=mean(diff), improved_pairs=sum(d < 0 for d in diff),
                           paired_ci95_ns=ci, paired_deltas_ns=diff)
    return result


def _pooled_bounds(values, steps):
    """Each run guarantees rank observations <= its p99 and steps-rank+1 >= it."""
    ordered = sorted(values)
    n = len(ordered) * steps
    rank, pooled_rank = (99 * steps + 99) // 100, (99 * n + 99) // 100
    return [ordered[-1 - (n - pooled_rank) // (steps - rank + 1)], ordered[(pooled_rank - 1) // rank]]


def _summary(group, arms):
    count = len(next(iter(arms.values()))) if arms else 0
    averages = {a: {k: mean(r[k] for r in rows) for k in _METRICS} for a, rows in arms.items()}
    result = dict(rounds=count, mean_of_run_metrics_ns=averages)
    if group in ("final", "holdout", "planner-cross"):
        pairs = [("read", "read-combined")]
        if group == "final":
            pairs = [("native", a) for a in arms if a != "native"]
            pairs += [(a, a + "-combined") for a in _RESIDENT] + [("local", "read"), ("read", "write")]
        if group == "planner-cross":
            pairs = [("control", "candidate")]
        result["paired"] = {f"{b}_minus_{a}": _pair(arms[a], arms[b]) for a, b in pairs}
    return result


def _claims(text, runs):
    pair = r"([0-9,.]+)(ms|us) -> ([0-9,.]+)(ms|us)"
    matches = re.findall(r"pooled " + pair, text)
    _check(len(matches) == 2, "missing pooled claims")
    results = {}
    for group, claim in zip(("holdout", "final"), matches):
        arms = {}
        for arm, number, unit in zip(("read", "read-combined"), claim[::2], claim[1::2]):
            scale = 1000 if unit == "us" else 1000000
            stated = round(float(number.replace(",", "")) * scale)
            tolerance = scale / (2 * 10 ** len(number.partition(".")[2]))
            values = [r["with_write_p99_ns"] for r in runs[group][arm]]
            low, high = _pooled_bounds(values, 127)
            arms[arm] = dict(reported_ns=stated, feasible_range_ns=[low, high],
                             compatible_after_rounding=low <= stated + tolerance and high >= stated - tolerance)
        results[group] = arms
    return results


def _stats(values):
    ordered = sorted(values)
    return dict(mean_ns=mean(values), min_ns=ordered[0], max_ns=ordered[-1],
                **{f"p{q}_ns": ordered[(q * len(ordered) - 1) // 100] for q in (50, 90, 99)})


def _strata(text, profile):
    n, threshold = profile["active_steps"], profile["onload_p99_ns"]
    meta = re.search(r"active_steps=(\d+) slow_kept=(\d+) normal_kept=(\d+) of (\d+)", text)
    _check(meta, "missing stratum denominators")
    population, slow, normal, remaining = map(int, meta.groups())
    _check(n == population == slow + remaining and 0 < normal <= remaining and slow > 0,
           "invalid stratum denominators")
    strata, seen = {"slow": [], "normal": []}, set()
    for r in _csv(text):
        ordinal, onload, wall, misses, pages, newest = map(_number, (
            r["ordinal"], r["onload_ns"], r["wall_ns"], r["misses"], r["pages"], r["newest"]))
        label = "slow" if onload > threshold else "normal"
        _check(ordinal not in seen and wall >= onload and label == r["classification"]
               and (misses, pages, newest) == (108, 28, 0), "duplicate, mixed workload or misclassified sample")
        seen.add(ordinal)
        strata[label].append((ordinal, onload, wall))
    _check(len(strata["slow"]) == slow and len(strata["normal"]) == normal, "incomplete stratified sample")
    _check(max(x for _, x, _ in strata["slow"]) == profile["onload_max_ns"], "missing maximum")
    summary = {}
    for label, rows in strata.items():
        size = slow if label == "slow" else remaining
        summary[label] = dict(population=size, kept=len(rows), fraction=len(rows)/size,
                              onload=_stats([x for _, x, _ in rows]), wall=_stats([y for _, _, y in rows]),
                              wall_outside_onload=_stats([y-x for _, x, y in rows]))
    keys = ("onload", "wall", "wall_outside_onload")
    gaps = {k: summary["slow"][k]["mean_ns"] - summary["normal"][k]["mean_ns"] for k in keys}
    estimates = {k: sum(s["population"] * s[k]["mean_ns"] for s in summary.values()) / n for k in keys}
    spikes = sorted((i, x, y) for i, x, y in strata["slow"] if x > 1_000_000)
    gaps_steps = Counter(b[0] - a[0] for a, b in zip(spikes, spikes[1:]))
    return dict(threshold_exclusive_ns=threshold, fixed_shape=dict(misses=108, pages=28, newest=0),
                strata=summary, slow_minus_sampled_normal_mean_ns=gaps,
                population_weighted_mean_estimate_ns=estimates,
                above_1ms=[dict(ordinal=i, onload_ns=x, wall_ns=y) for i, x, y in spikes],
                above_1ms_gap_counts_steps={str(k): v for k, v in sorted(gaps_steps.items())})


def _profile(data, deep):
    values = re.findall(r"^\| (\w+)_ns \| \d+ \| \d+ \| \d+ \| \d+ \| (\d+) \|", deep, re.M)
    times = dict((k, int(v)) for k, v in values if k in (
        "resolve_submit", "plan_export", "onload", "attention_and_drain", "wall", "thread_cpu", "incremental_write"))
    total = sum(times[k] for k in ("resolve_submit", "plan_export", "onload", "attention_and_drain"))
    _check(abs(total - times["wall"]) <= 3, "inconsistent reported stage means")
    foreground = data["phase_foreground"]
    phases = {k: foreground[k] for k in ("attention_and_drain", "onload_other", "plan_export", "resolve_submit")}
    phases["unlisted"] = foreground["total"] - sum(phases.values())
    _check(phases["unlisted"] >= 0, "foreground sample counts")
    steady = {k: data["steady_read_50k"][k] for k in (
        "active_steps", "onload_p50_ns", "onload_p99_ns", "onload_max_ns", "wall_p50_ns", "quarter_p50")}
    stat = data["perf_stat"]
    bpf = re.search(r"syscalls>=3ms=(\d+); off-CPU>=3ms=(\d+)", deep)
    _check(bpf, "missing BPF count summary")
    _check(all(type(v) is int and v >= 0 for item in (*steady.values(), *phases.values(),
               stat["cycles"], stat["instructions"]) for v in (item if isinstance(item, list) else [item])),
           "non-numeric profile data")
    return dict(reported_fixed_second=steady, reported_mean_ns=times, foreground_sample_counts=phases,
                perf_stat_ipc=stat["instructions"]/stat["cycles"],
                reported_bpf_20k=dict(syscalls_ge_3ms=int(bpf[1]), off_cpu_ge_3ms=int(bpf[2])))


def _scans(tiles, pipe):
    scan, matched = {}, 0
    for row in _csv(tiles):
        pages, arm = _number(row["tile_pages"]), row["arm"]
        _check(arm in _ARMS and row["group"] == f"tiles{pages}" and row["round"] == "0",
               "unexpected tile scan arm")
        metrics = {k: _number(row[k]) for k in ("onload_p50_ns", "onload_p99_ns", "with_write_p99_ns")}
        if arm == "read-tiles":
            _check(pages not in scan, "duplicate tile width")
            scan[pages] = metrics
        if pages == 8 and all(pipe[arm][0][k] == v for k, v in metrics.items()):
            matched += 1
    return dict(read_tiles_ns={str(k): scan[k] for k in sorted(scan)}, tile8_rows_identical_to_pipe=matched)


def _ablations(text, planner):
    result = {}
    for r in _csv(text):
        key = r["group"]
        _check(key in ("planner-cross", "bindings", "shape", "tile", "submit") and key not in result
               and r["round"] == "mean" and re.fullmatch("-?[0-9]+", r["onload_p50_delta_ns"]), "invalid ablation")
        improved, n = _number(r["improved_pairs"]), _number(r["of_pairs"])
        _check(improved <= n and n, "ablation win count")
        delta = int(r["onload_p50_delta_ns"])
        result[key] = dict(reported_onload_p50_delta_ns=delta, improved_pairs=improved, pairs=n, raw_pairs=False)
        if key == "planner-cross":
            consistent = (abs(planner["mean_delta_ns"] - delta) <= 1 and improved == planner["improved_pairs"]
                          and n == len(planner["paired_deltas_ns"]))
            result[key].update(raw_pairs=True, matches_rounded_summary=consistent)
    return result


def audit(root):
    root, hashes, counts = Path(root), {}, {}

    def read(name):
        data = (root / name).read_bytes()
        hashes[name], counts[name] = sha256(data).hexdigest(), len(data.splitlines())
        return data.decode("utf-8-sig")

    version = re.search(r"^baseline_commit=([a-f0-9]{40})\b", read("versions.txt"), re.M)
    _check(version and version[1] == "66a6b874cbc89f159358dae812300a71f9958643", "unexpected baseline")
    indexed = dict(re.findall(r"^\| ([\w.-]+) \| (\d+) \|", read("README.md"), re.M))
    hashes_listed = len(re.findall(r"^[a-f0-9]{64}  ", read("field-originals-hashes.txt"), re.M))
    runs = {g: _rounds(g, _csv(read("rounds-" + ("ext-" if g in _EXT else "") + g + ".csv"))) for g in _GROUPS}
    groups = {g: _summary(g, arms) for g, arms in runs.items()}
    planner = groups["planner-cross"]["paired"]["candidate_minus_control"]["onload_p50_ns"]
    profile = _profile(json.loads(read("profile-summary.md")), read("profile-deep.md"))
    samples = _strata(read("slow-normal-samples.csv"), profile["reported_fixed_second"])
    claims = _claims(read("report-sanitized.md"), runs)
    scan = _scans(read("tiles-scan.csv"), runs["pipe"])
    ablations = _ablations(read("ablations.csv"), planner)
    mismatch = {k: dict(indexed=int(indexed[k]), actual=n)
                for k, n in counts.items() if k in indexed and n != int(indexed[k])}
    return dict(baseline=version[1], evidence=dict(source_sha256=hashes, index_line_mismatches=mismatch,
                field_hashes_listed_but_originals_not_supplied=hashes_listed,
                empty_campaigns=[k for k, v in runs.items() if not v], physical_urma_verified=None),
                method=dict(unit="ns", difference="candidate minus baseline within the same group and round",
                            active="decode steps 2..128 for per-run percentiles and CPU; fixed uses the repeated second step",
                            with_write="per-step wall plus incremental write; sequence_per_step includes final tail drain",
                            ci="95% percentile bootstrap of the mean paired run difference, at least 8 complete pairs",
                            resampling_unit="whole process pair", draws=_DRAWS, seed=_SEED,
                            pooled_bounds="127 active steps/round, nearest-rank p99. Bounds are not estimates."),
                groups=groups, claimed_with_write_pooled_p99=claims, ablations=ablations, tile_scan=scan,
                profile=profile, stratified_samples=samples,
                limitations=[
                    "No step-level paired data, workload digests or process schedules. Pooled p99 and its CI cannot be reconstructed.",
                    "Combined changes event pipeline, mapped access and private tail checkpoints every four rows.",
                    "Only planner-cross includes per-round ablation evidence. An aggregate win count does not determine a CI.",
                    "The fixed 50k run has no incremental writes. Samples above p99 are oversampled, so use stratified estimates.",
                    "Top functions and partial phase counts cannot establish an upper bound on URMA CPU share.",
                    "The BPF summary lacks event-to-step joins. Probe WRITE 48 denotes control calls, not bytes.",
                    "V3 used arena. No pool-read, dynamic row cache or matched V7 performance evidence is present."])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    text = json.dumps(audit(args.root), indent=2, allow_nan=False)
    if args.output:
        with args.output.open("x", encoding="utf-8") as out:
            print(text, file=out)
    else:
        print(text)


if __name__ == "__main__":
    main()
