"""Audit V7.1 aggregate tables. No host names, commands or raw samples are exported."""

import argparse
import csv
from hashlib import sha256
import json
from pathlib import Path
import re


_FORMAL = {
    "formal": ("sync", "s256"), "formald": ("sync", "d256"), "formalw": ("write", "s256"),
    "formalt": ("tiled", "d256"), "formale": ("event", "m256"),
}
_METRICS = ("onload_p50", "onload_p99", "wall_p99", "cpu_mean", "with_write_p99", "sequence_per_step")
_LOCAL = ("alocal", "alprobe", "staticlocal")
_REMOTE = ("aremote", "asfixed", "aall", "amapped", "ahybrid", "apacked", "aevent", "atiled", "aarena", "awrite")
_SCREEN = ("history_screen2", "history_device")
_FOCUS = ("lease_local", "owner_notify", "source_decode", "source_event", "source_fixed", "staticlocal",
          "history_plan2", "history_tiles2", "history_shape", "history_h2d3", "history_bind", "pool_plan2",
          "pool_tiles2", "pool_h2d2", "sdk_granularity", "sdk_remote_width", "sdk_local_width", "sdk_owner")
_ARMS = ("native", "pinned", "local", "pool-read", "read")
_PAIRS = (("local", "native"), ("pinned", "native"), ("local", "pinned"), ("read", "local"),
          ("pool-read", "local"))
_FILES = ("rounds-formal-paired.csv", "rounds-sec4-single.csv", "rounds-sec5-dynamic.csv", "sec4-findings.md",
          "sec5-findings.md", "sec6-findings.md", "field-originals-index.txt", "commands-sanitized.txt",
          "coverage-matrix.md", "versions.txt", "placement-tables.md", "r9-findings.md")


def _check(ok, msg):
    if not ok:
        raise ValueError("Lab V7.1: " + msg)


def _num(value):
    value = value.replace("−", "-")
    _check(re.fullmatch(r"[+-]?[0-9]{1,10}(?:\.[0-9]+)?", value), "expected finite decimal")
    return float(value)


def _estimate(delta, ci, wins=None):
    point = _num(delta)
    bounds = [_num(x) for x in ci] if ci else None
    if bounds:
        _check(len(bounds) == 2 and bounds[0] <= point <= bounds[1], "inconsistent estimate or interval")
    status = ("unknown" if not bounds else "faster" if bounds[1] < 0 else
              "slower" if bounds[0] > 0 else "inconclusive")
    result = dict(delta_us=point, ci95_us=bounds, verdict=status)
    if wins is not None:
        _check(wins.isdecimal() and 0 <= int(wins) <= 12, "invalid pair count")
        result["improved_pairs"] = int(wins)
    return result


def _table(text, formal):
    reader = csv.DictReader(line for line in text.splitlines() if not line.startswith("#"))
    expected = ["label", *(["case", "baseline"] if formal else []), "candidate", "metric",
                "mean_delta_us", "ci95_low_us", "ci95_high_us", "improved_pairs"]
    _check(reader.fieldnames == expected, "unexpected CSV schema")
    result = {}
    for row in reader:
        _check(None not in row and None not in row.values(), "misaligned row")
        label, arm, metric = row["label"], row["candidate"], row["metric"]
        if formal:
            _check(label in _FORMAL and arm == _FORMAL[label][1] and metric in _METRICS and
                   row["baseline"] == "off" and row["case"] == "4395f6d7", "unknown formal contrast")
        else:
            _check(metric == "onload_p50", "unexpected screening metric")
        key = metric if formal else arm
        group = result.setdefault(label, {})
        _check(key not in group, "duplicate contrast")
        ci = (row["ci95_low_us"], row["ci95_high_us"])
        group[key] = _estimate(row["mean_delta_us"], None if ci == ("0.00", "0.00") else ci,
                               row["improved_pairs"])
        if formal:
            _check(group[key]["ci95_us"] and group[key]["improved_pairs"] <= 8, "invalid formal pair")
    if formal:
        _check(set(result) == set(_FORMAL) and all(set(v) == set(_METRICS) for v in result.values()),
               "missing formal contrast")
    return result


def _dynamic(text, findings):
    # The CSV has unquoted commas inside both the CI and control column, plus two prose lines.
    table = findings.split("## §5.2", 1)[1].split("## §5.3", 1)[0]
    rows = [line.strip("|").split("|") for line in table.splitlines() if line.startswith("|")][2:]
    lines = text.splitlines()
    _check(len(rows) == 13 and len(lines) == 16 and lines[14].startswith("- 验收") and
           lines[15].startswith("无行表"), "unexpected malformed CSV layout")
    result = {}
    for i, cells in enumerate(rows, 1):
        _check(len(cells) == 5 and lines[i].strip() == (",".join(cells) + ",").strip(),
               "dynamic CSV disagrees with markdown")
        group, control, delta, interval, _ = (cell.strip().replace("**", "") for cell in cells)
        group = group.split("(")[0]
        _check(group in _LOCAL + _REMOTE and group not in result, "unexpected or duplicate group")
        fixed = control.startswith("固定 ")
        baseline = control.split()[-1] if fixed else "off"
        _check((fixed and baseline in ("s256", "d256", "m256", "hybrid")) or
               (not fixed and control.startswith("off")), "unknown control")
        bounds = None if interval == "覆盖零" else interval.strip("[]").split(", ")
        record = _estimate(delta.split()[0], bounds)
        if bounds is None:
            record["verdict"] = "inconclusive"
        result[group] = dict(baseline=baseline, **record)
    fixed = [k for k in _REMOTE if result[k]["baseline"] != "off"]
    return dict(recovered_from="sec5-findings.md §5.2", ignored_csv_lines=[15, 16],
                metric="reported onload delta per step, estimator unspecified", rows=result,
                remote_fixed_controls=fixed, remote_slower=[k for k in _REMOTE if result[k]["verdict"] == "slower"],
                remote_faster=[k for k in _REMOTE if result[k]["verdict"] == "faster"])


def _gaps(values):
    return {f"{x}_minus_{y}": round(values[x] - values[y], 6) for x, y in _PAIRS if x in values and y in values}


def _v3():
    source = Path(__file__).resolve().parents[1] / "docs/compat/lab-archive-v3-stats.json"
    groups = json.loads(source.read_bytes())["groups"]
    result = {}
    for label in ("final", "gpu", "fixed"):
        group = groups[label]
        values = {arm: m["onload_p50_ns"] / 1000 for arm, m in group["mean_of_run_metrics_ns"].items()
                  if arm in _ARMS}
        result[label] = dict(rounds=group["rounds"], mean_of_run_p50_us=values, gaps_us=_gaps(values))
    return result


def _profile(body):
    _check("--sequence second" in body and "hits 108/108" in body and "INCOMPLETE" in body,
           "unexpected profile or phase status")
    names = ("wall", "resolve_submit", "plan_export", "onload", "attention_and_drain", "read_ns",
             "native direct 计划", "row_cache_plan", "gather_submit", "framework_outside_direct",
             "drain_release", "direct visible")
    phases = {}
    for name in names:
        found = re.findall(re.escape(name) + r" (?:p50 )?([0-9.]+)µs", body)
        _check(len(found) == 1, "missing or ambiguous phase")
        phases[name.removesuffix("_ns")] = _num(found[0])
    return dict(sequence="second", hits=108, selections=108, phase_attribution="INCOMPLETE",
                reported_us_not_additive=phases, cold_read_measured=False)


def _limitations(files):
    commands = files["commands-sanitized.txt"].decode()
    findings = files["sec5-findings.md"].decode()
    return dict(
        vllm_declared_unused="not used in v7 rounds" in files["versions.txt"].decode(),
        worker_verified_from_raw_records=False,
        formald_sequence_conflict=("--sequence second" in commands and "/formald" in commands
                                   and "sync decode | off→d256 (formald)" in findings),
        command_uses_comma_variants="--variants off,d256" in commands,
        conflicting_fixed_counts=("678 样本" in findings and "878 个固定样本" in findings),
        pooled_p99_recomputable=False)


def audit(root):
    files = {name: (root / name).read_bytes() for name in _FILES}
    formal, single, dynamic, _, findings = [files[name].decode() for name in _FILES[:5]]
    groups = _table(formal, True)
    significant = {key: sum(group[key]["verdict"] == "faster" for group in groups.values()) for key in _METRICS}
    for label, (scenario, arm) in _FORMAL.items():
        row = next(line for line in findings.splitlines() if f"({label})" in line and line.startswith("|"))
        reported = _num(row.split("|")[3].replace("*", "").strip())
        groups[label] = dict(route_reported=scenario, baseline="off", candidate=arm, metrics=groups[label],
                             reported_unspecified_onload_delta_us=reported)
    single = _table(single, False)
    estimates = [v for group in single.values() for v in group.values()]
    _check(len(estimates) == 114 and all(len(single[k]) == 1 for k in _FOCUS), "incomplete single table")
    screens = {}
    for label in _SCREEN:
        values = {arm: single[label][arm]["delta_us"] for arm in _ARMS if arm in single[label]}
        _check({"pinned", "local", "pool-read"} <= set(values), "incomplete screening contrast")
        screens[label] = dict(delta_vs_unnamed_baseline_us=values, gaps_if_common_baseline_us=_gaps(values))
    return dict(
        input_sha256={name: sha256(blob).hexdigest() for name, blob in files.items()},
        originals_index_bytes=len(files["field-originals-index.txt"]),
        sign="candidate minus baseline, negative is faster",
        limitations=_limitations(files), profile_sec6=_profile(files["sec6-findings.md"].decode()),
        evidence="Reported aggregates only. No raw pairs, schedule, worker identity or step-level records.",
        v3_reference_onload=_v3(), v71_screening_onload_p50=screens,
        single_onload_p50=dict(rows=len(estimates), missing_intervals=sum(not x["ci95_us"] for x in estimates),
                               wins_le_two_with_interval=sum(x["improved_pairs"] <= 2 and x["ci95_us"] is not None
                                                             for x in estimates),
                               selected={k: next(iter(single[k].values())) for k in _FOCUS}),
        formal_mean_of_paired_deltas=dict(contrasts=groups, ci_below_zero_counts=significant),
        sec5_dynamic=_dynamic(dynamic, findings))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    output = json.dumps(audit(args.root), ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    if args.output:
        args.output.write_text(output, encoding="utf-8")
    else:
        print(output, end="")


if __name__ == "__main__":
    main()
