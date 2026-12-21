"""Recompute V3 decode p99 from a complete, local lab_campaign directory.

Read-only. Never print source paths, raw configuration, timestamps or per-step traces.
A claim mismatch is a result. Missing evidence and inconsistent reports are errors.
"""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
from statistics import mean

import numpy as np

from . import lab_archive_v3 as archive, lab_campaign as campaign
from .lab_source import LAB_HEAD, VLLM_HEAD
from .owner_hint_bench import _latency


_V3_DRIVER = "883aaacd2d73e7495241af4527ec9b0e16e4c70f6d8a33511b992679bdbd8df2"
_COLUMNS = ("onload", "wall", "with_write")


class AuditError(ValueError):
    pass


def _check(ok, reason):
    if not ok:
        raise AuditError(reason)


def _read(path):
    _check(path.is_file() and not path.is_symlink(), "missing or linked input")
    return path.read_bytes()


def _directories(root):
    return {p.name for p in root.iterdir() if p.is_dir() or p.is_symlink()}


def _schedule(schedule, report, driver):
    orders = schedule["orders"]
    names, steps = orders[0], schedule["steps"]
    _check(schedule["sequence"] == "decode" and type(steps) is int and 2 <= steps <= 128,
           "need decode runs with a first step and active steps")
    _check(type(schedule["fixture"]) is bool and re.fullmatch("[0-9a-f]{64}", schedule["driver_sha256"]),
           "invalid driver evidence")
    expected = driver or (None if schedule["fixture"] else _V3_DRIVER)
    _check(not expected or schedule["driver_sha256"] == expected, "unexpected campaign driver")
    variants = schedule["variants"]
    known = campaign.cases()
    _check(set(variants) == set(names) == set(schedule["flags"]) == set(report["cases"])
           and all(name in known or name in ("control", "candidate") for name in names)
           and orders == campaign.plan(names, len(orders), known=variants), "unmatched campaign schedule")
    _check(report["baseline"] == names[0] and set(report["candidate_minus_baseline"]) == set(names[1:]),
           "different paired cases or baseline")
    for name, (case, switches) in variants.items():
        _check(case in known and list(known[case]) == schedule["flags"][name], "unexpected case flags")
        if not schedule["ablate"]:
            _check(case == name and not switches, "mislabeled case")
    if schedule["ablate"]:
        args = argparse.Namespace(ablate=schedule["ablate"], cases=[variants["control"][0]],
                                  fixture=schedule["fixture"])
        _check(variants == {k: list(v) for k, v in campaign._variants(args).items()}, "wrong ablation settings")
    return orders, steps


def _validate_case(summary, schedule, name):
    arm, place, *flags = schedule["flags"][name]

    def option(flag, default):
        return flags[flags.index(flag)+1] if flag in flags else default

    expected = dict(arm=arm, lab=LAB_HEAD, vllm=VLLM_HEAD, samples=schedule["steps"], sequence="decode",
                    device="cpu" if schedule["fixture"] else "cuda", diagnostic=schedule["diagnose"],
                    timing="fenced" if schedule["fence"] else "end_sync", quantile="nearest_rank", warmup=0,
                    pipeline=option("--pipeline", "sync"), tile_pages=schedule["tile_pages"],
                    tail_mode=option("--tail", "commit"), seal_every=int(option("--seal-every", 0)),
                    placement=None if place == "memory" else "fixture" if schedule["fixture"] else place)
    if arm in campaign.lab_review._RESIDENT:
        expected["direct_policy"] = option("--direct-policy", schedule["policy"])
    if "--mapped" in flags or arm == "mapped":
        expected["mapped_confirmed"] = True
    elif arm in campaign.lab_review._RESIDENT:
        _check(not summary.get("mapped_confirmed"), "unexpected mapped path")
    for flag in ("--acquire", "--submit"):
        if flag in flags:
            expected[flag[2:]] = int(option(flag, 0))
    _check(summary.get("worker") and all(summary[k] == v for k, v in expected.items()),
           "summary does not describe the scheduled Worker case")


def _measure(path, schedule, name, comparison, workload, seen, digest):
    _check(not path.is_symlink(), "linked run directory")
    summary = json.loads(_read(path / "summary.json"))
    _validate_case(summary, schedule, name)
    raw = _read(path / "steps.jsonl")
    identity = sha256(raw).digest()
    _check(identity not in seen, "identical step files in independent runs")
    seen.add(identity)
    digest.update(identity)
    lines = raw.splitlines()
    _check(len(lines) == schedule["steps"] and all(lines), "missing or extra decode steps")
    for line in lines:
        row = json.loads(line)
        values = (row[k] for k in ("onload_ns", "wall_ns", "incremental_write_ns", "thread_cpu_ns",
                                   "resolve_submit_ns", "plan_export_ns", "attention_and_drain_ns"))
        _check(all(type(n) is int and 0 <= n < 1 << 62 for n in values)
               and row["warmup"] is False and re.fullmatch("[0-9a-f]{64}", row["output_sha256"]),
               "invalid time or step evidence")
    key, data, metrics, active = campaign.measurements(path)
    _check(key == workload, "workload fingerprint mismatch")
    _check(summary["later_steps"] == data["active"] and len(active) == schedule["steps"] - 1,
           "active-step summary mismatch")
    campaign._confirm_variant(data, schedule["variants"][name][1])
    _check(all(comparison[k] == data[k] for k in ("arm", "placement", "worker", "active",
                                                 "critical_path_ns", "step_including_write_ns")),
           "stale per-round comparison")
    return metrics, active


def _summarize(samples, rounds, recorded):
    values = np.concatenate(samples)
    rank = (99 * len(values) + 99) // 100
    p99 = np.partition(values, rank - 1, axis=0)[rank-1]
    _check(recorded["rounds"] == rounds and recorded["active_steps"] == len(values),
           "paired per-round results disagree with steps")
    _check(recorded["summary_ns"] == {key: _latency([r[key] for r in rounds]) for key in rounds[0]},
           "paired per-round summary mismatch")
    by_round = {name: [r[name + "_p99"] for r in rounds] for name in _COLUMNS}
    bounds = archive._pooled_bounds(by_round["with_write"], len(samples[0]))
    _check(bounds[0] <= p99[2] <= bounds[1], "pooled p99 outside per-run bounds")
    witness = int(np.flatnonzero(values[:, 2] == p99[2])[0])
    run, step = divmod(witness, len(samples[0]))
    onload, wall, including = map(int, values[witness])
    return dict(pooled_p99_ns=dict(zip(_COLUMNS, map(int, p99))), per_round_p99_ns=by_round,
                with_write_bounds_ns=bounds, with_write_example=dict(
                    round=run, step=step+2, onload_ns=onload, wall_ns=wall, incremental_write_ns=including-wall))


def audit(root, *, rounds_csv=None, case="read-combined", reported_us=None, driver_sha256=None, paired_sha256=None):
    root = Path(root)
    schedule = json.loads(_read(root / "schedule.json"))
    paired = _read(root / "paired.json")
    original = sha256(paired).hexdigest()
    _check(paired_sha256 is None or paired_sha256 == original, "paired.json digest differs from archive")
    report = json.loads(paired)
    orders, steps = _schedule(schedule, report, driver_sha256)
    names, baseline = orders[0], report["baseline"]
    _check({s for s in _directories(root) if re.fullmatch("r[0-9]+", s)} == {f"r{i:03d}" for i in range(len(orders))},
           "missing or extra round directory")
    selected, rounds, seen, digest = {n: [] for n in names}, {n: [] for n in names}, set(), sha256()
    for i, order in enumerate(orders):
        folder = root / f"r{i:03d}"
        _check(not folder.is_symlink() and _directories(folder) == set(order), "unexpected round contents")
        comparison = json.loads(_read(folder / "comparison.json"))
        _check(comparison["workload"] == report["workload"] and len(comparison["runs"]) == len(order),
               "unmatched per-round fingerprint or case count")
        for name, run in zip(order, comparison["runs"], strict=True):
            metrics, samples = _measure(folder / name, schedule, name, run, report["workload"], seen, digest)
            selected[name].append(samples)
            rounds[name].append(metrics)
    arms = {n: _summarize(selected[n], rounds[n], report["cases"][n]) for n in names}
    for name, record in report["candidate_minus_baseline"].items():
        for key in rounds[name][0]:
            deltas = [b[key] - a[key] for a, b in zip(rounds[baseline], rounds[name], strict=True)]
            stats = record["per_run"][key]
            _check(stats["mean_delta_ns"] == mean(deltas) and stats["improved_pairs"] == sum(x < 0 for x in deltas),
                   "paired run deltas disagree with steps")
        for key in _COLUMNS:
            a, b = (arms[k]["pooled_p99_ns"][key] for k in (baseline, name))
            saved = record["pooled_p99"][key]
            _check((a, b, b-a) == (saved["baseline_ns"], saved["candidate_ns"], saved["delta_ns"]),
                   "paired pooled p99 mismatch")
    count = (steps - 1) * len(orders)
    result = dict(status="RECONCILED", workload=report["workload"], driver_sha256=schedule["driver_sha256"],
                  paired_sha256=original, archive_digest_checked=paired_sha256 is not None,
                  ordered_steps_sha256=digest.hexdigest(),
                  fixture=schedule["fixture"], baseline=baseline, rounds=len(orders), steps_per_run=steps,
                  active_samples_per_case=count, nearest_rank=(99 * count + 99) // 100,
                  definition="decode steps 2..N, with_write=wall+incremental_write, final drain excluded",
                  cases=arms, confidence_intervals_recomputed=False)
    if rounds_csv:
        raw = _read(Path(rounds_csv))
        rows = archive._csv(raw.decode("utf-8"))
        table = archive._rounds(rows[0]["group"], rows)
        _check(table.keys() == rounds.keys(), "CSV case mismatch")
        for name in names:
            _check(len(table[name]) == len(orders), "CSV round count mismatch")
            for saved, observed in zip(table[name], rounds[name], strict=True):
                for key, value in observed.items():
                    gap = abs(saved[key + "_ns"] - value)
                    _check(gap == 0 or key in ("cpu_mean", "sequence_per_step") and gap < 1, "CSV timing mismatch")
        result["rounds_csv_sha256"] = sha256(raw).hexdigest()
    if reported_us is not None:
        _check(case in arms and type(reported_us) is int and reported_us > 0, "invalid reported claim or case")
        actual = arms[case]["pooled_p99_ns"]["with_write"]
        matches = [k for k in names if abs(arms[k]["pooled_p99_ns"]["with_write"] - reported_us * 1000) <= 500]
        result["claim"] = dict(case=case, reported_us=reported_us, actual_ns=actual,
                               agrees_within_half_us=case in matches, matching_cases=matches)
    return result


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, required=True)
    p.add_argument("--rounds-csv", type=Path)
    p.add_argument("--case", default="read-combined")
    p.add_argument("--reported-us", type=int)
    p.add_argument("--paired-sha256", help="archived SHA-256 of this campaign paired.json")
    p.add_argument("--driver-sha256", help="independently verified campaign driver digest, default 66a6b87 on site")
    try:
        result = audit(**vars(p.parse_args(argv)))
    except Exception as exc:
        reason = str(exc) if isinstance(exc, AuditError) else "missing, malformed or inconsistent campaign evidence"
        print(json.dumps(dict(status="REJECTED", reason=reason)))
        return 2
    print(json.dumps(result, allow_nan=False, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
