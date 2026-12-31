"""Audit BW25/BW26 diagnostic runs, distinguishing sensor coverage from causal evidence."""

import argparse
from bisect import bisect_right
from collections import Counter
import os
from pathlib import Path
import re
import sys

import bw25_system as capture
from bw23_system import check

PERF = {"cpu", "cache", "spe"}
ACCOUNTING = ("runtime_ns", "runqueue_ns", "voluntary", "preempt", "minor", "major")
MEASURES = (
    "wall_ns", "prepare_ns", "onload_ns", "write_ns", "finish_ns", "process_cpu_ns", "cpu_ns",
    "gpu_prepare_ns", "gpu_onload_ns", "gpu_write_ns", "acquire_ns", "read_row_gather_ns",
    "read_row_window_wait_release_ns", "read_ds_map_prepare_ns", "verify_ns", "misses",
)


def all_threads(summarize):
    ids = {}

    def stats(before, after, duration, focus):
        result = summarize(before, after, duration, focus)
        rows = capture.profile_threads.report(before, after, duration)["threads"]
        keys = {k[0]: k for k in before.keys() & after.keys()}
        result["all_threads"] = [
            dict(worker=ids.setdefault(keys[r["tid"]], len(ids)), focus=r["tid"] == focus[0],
                 **{k: v for k, v in r.items() if k not in ("tid", "role")})
            for r in rows
        ]
        return result

    return stats


def run():
    # Reuse the original capture, ledger and verifier. Only expand the previously truncated CPU table.
    original = capture.sysdiag.thread_stats
    capture.sysdiag.thread_stats = all_threads(original)
    try:
        return capture.main()
    finally:
        capture.sysdiag.thread_stats = original


def accounting(record, private, schedstats):
    if "cpu" not in record:
        return None
    total = record["cpu"]
    elapsed = record["end_ns"] - record["begin_ns"]
    check(elapsed > 0 and total["runtime_ns"] > 0 and record["matched"] > 0, "invalid_cpu_window")
    rows = private.get("threads", {}).get("all_threads")
    if rows is not None:
        check(len(rows) == len({x["worker"] for x in rows}) == record["matched"]
              and sum(x["focus"] for x in rows) == 1
              and all(sum(x[k] for x in rows) == total[k] for k in ACCOUNTING),
              "thread_denominator_mismatch")
        focus = next(r for r in rows if r["focus"])
    else:
        rows = record.get("focus_and_top", private.get("threads", {}).get("focus_and_top", []))
        focus = rows[0] if rows else None
    return dict(matched=record["matched"], born=record["born"], exited=record["exited"],
                schedstats_enabled=str(schedstats) == "1", process_snapshot_ns=elapsed,
                matched_sum=total, busy_cores=total["runtime_ns"] / elapsed, focus=focus,
                focus_busy_cores=focus["runtime_ns"] / elapsed if focus else None,
                listed=len(rows), threads=rows if record["kind"] in ("threads", "syncstack") else None,
                all_matched=len(rows) == record["matched"])


def perf_summary(kind, e):
    n = sum(e["events"].values())
    phases = e["phases"]
    check(n >= 100 and not e["lost_samples"] and not e["malformed"]
          and sum(v["samples"] for v in phases.values()) == n
          and sum(v["unresolved"] for v in phases.values()) == e["unresolved"]
          and all(0 <= v["unresolved"] <= v["samples"] for v in phases.values()),
          "bad_sample_denominator")
    active = sum(v["samples"] - v["unresolved"] for name, v in phases.items() if name != "outside")
    check(active >= 20, "insufficient_active_symbols")
    if kind == "spe":
        check(any(v.get("samples", 0) for k, v in e["footprint"]["phases"].items() if k != "outside")
              and any(r.get(f, 0) for k, r in e["memory"].items() if k != "outside"
                      for f in ("level_hit", "level_miss", "tlb_hit", "tlb_miss")), "missing_spe_footprint")
    return dict(samples=n, resolved_fraction=1 - e["unresolved"] / n, active_resolved=active,
                events=e["events"], phases=phases, annotated_function=e.get("annotated"),
                target_filter=e.get("target_filter"), perf_options=e.get("perf_options"),
                spe_events=e.get("spe_events"), memory_clock_sha256=e.get("memory_clock_sha256"),
                within_function_pct=e.get("annotate"), opcode_samples=e.get("opcodes"),
                memory=e.get("memory"), footprint=e.get("footprint"))


def sensor(record, probe):
    k, e = record["kind"], record.get("evidence", {})
    if k in PERF:
        return perf_summary(k, e)
    if k == "threads":
        return {}
    if k == "syncstack":
        capture.bw28_sync.verify(e)
        return e
    if k == "waitstack":
        capture.bw27_wait.verify(e)
        return e
    capture.sensors.verify(k, e, record["seconds"])
    if k == "ummu":
        names = {f"ummu_pmcg_{p}/{v}/" for p in probe["pmus"].split(",")
                 for v in probe["pmu_events"].split(",")}
        for part in (e, e["idle_before"], e["idle_after"]):
            check(part["system_wide"] and set(part["counters"]) == set(part["events"]) == names
                  and all(x["running_pct"] == 100 and x["run_ns"] >= record["seconds"] * 0.9e9
                          for x in part["counters"].values()), "incomplete_ummu_controls")
        return {name: [part["counters"][name]["raw"] for part in (e["idle_before"], e, e["idle_after"])]
                for name in sorted(names)}
    if k == "stat":
        c = {k: v["value"] for k, v in e["counters"].items()}
        return dict(raw=e["counters"], ipc=c["instructions"] / c["cycles"],
                    cache_mpki=1000 * c["cache-misses"] / c["instructions"])
    if k == "syscalls":
        c = {k: v["value"] for k, v in e["counters"].items()}
        n = c["raw_syscalls:sys_enter"]
        return dict(raw=e["counters"], futex_fraction=c["syscalls:sys_enter_futex"] / n if n else None)
    if k == "bpf":
        wake = [x for x in e["completed"] if x["command"] == "wake"]
        calls = sum(x["calls"] for x in wake)
        zero = sum(x["calls"] for x in wake if x["result"] == 0)
        waits = Counter()
        for group in e["completed"]:
            if group["command"] in ("wait", "wait_bitset"):
                waits[str(group["result"])] += group["calls"]
        entries = sum(e["entries"].values())
        raw = e.get("raw_futex_calls")
        return dict(plain_wake_calls=calls, plain_wake_zero=zero, wake_zero_fraction=zero / calls if calls else None,
                    wait_returns=dict(waits), entries=entries, raw_futex_calls=raw,
                    raw_minus_entries=None if raw is None else raw - entries,
                    clock="bpf_monotonic" if "begin_ns" in e else "launcher_only",
                    completed=e["completed"], censored=e["censored"], totals=e["totals"], span_ns=e["span_ns"])
    if k in ("sched", "ftrace") and e.get("threads"):
        return {"source": e.get("source", "tracefs" if k == "ftrace" else "unknown"),
                "focus": {key: val for key, val in e["threads"][0].items() if key != "slowest_runqueue"},
                "slowest": [{key: x.get(key) for key in ("cause", "ns", "from_phase", "to_phase")}
                            for x in e["threads"][0]["slowest_runqueue"]]}
    return e


def runtime(steps, data):
    rows = data["samples"]
    check(len(steps) == len(rows) == 128, "missing_steps")
    walls = [r["wall_ns"] for r in rows]
    slow = sorted(range(128), key=lambda i: -walls[i])[:8]
    boundary = sorted(set(slow) | {0, 62, 63, 64, 65, 126, 127})
    drain = data["drain_ns"]
    check(sum(data["info"]["drain_stages"].values()) == drain, "bad_drain_sum")
    return dict(steps=128, active_ns=sum(walls), drain_ns=drain, score_ns=sum(walls) + drain,
                last_plus_drain_ns=walls[-1] + drain, drain=data["info"]["drain_stages"],
                slowest_steps=slow, boundary_steps=boundary, columns=MEASURES,
                values=[[r.get(k) for k in MEASURES] for r in rows])


def tail_retry(phases):
    steps = phases.steps
    final = steps[-1]["start_ns"]
    start = max((s for s in steps if s["start_ns"] <= final - 500_000_000),
                key=lambda s: s["start_ns"], default=steps[0])
    end = max((b for _, b, phase in phases.spans if phase == "drain_seal"), default=steps[-1]["end_ns"])
    seconds = max(1, (end - start["start_ns"] + 1_499_999_999) // 1_000_000_000)
    return dict(start_step=start["step"] + 1, seconds=min(seconds, 10), crop_tail=True,
                end_beyond_budget=seconds > 10)


def attribute(lines, phases, begin, end, expected, resolved=None):
    by_phase = Counter()
    starts = [s["start_ns"] for s in phases.steps]
    counts = Counter()
    for line in lines:
        stamp = re.match(r"^\s*(\d+)\.(\d{9}):", line)
        if stamp:
            t = int(stamp[1]) * 10**9 + int(stamp[2])
            if begin <= t < end:
                i = bisect_right(starts, t) - 1
                key = str(i) if i >= 0 and t < phases.steps[i]["end_ns"] else phases.at(t)
                counts[key] += 1
                by_phase[phases.at(t)] += 1
                if resolved is not None:
                    sample = capture.sysdiag.profile_samples.SAMPLE.fullmatch(line[stamp.end():].strip())
                    check(sample, "bad_instruction_attribution")
                    loc = capture.sysdiag.profile_samples.LOCATION.fullmatch(sample[2])
                    if loc and not loc[1].startswith(("[unknown]", "0x")):
                        resolved[key] += 1
    check(dict(by_phase) == {k: v["samples"] for k, v in expected.items()}, "step_samples_disagree")
    return dict(counts)


def observation(row, raw, item, probe, root, phases):
    e = row.get("evidence", {})
    a, b = e.get("begin_ns", row["begin_ns"]), e.get("end_ns", row["end_ns"])
    duration = row["phase_ns"]
    check(row["begin_ns"] <= a < b <= row["end_ns"] and min(duration.values()) >= 0
          and sum(duration.values()) == b - a and duration["outside"] < b - a, "invalid_phase_clock")
    detail = sensor(row, probe)
    result = dict(kind=row["kind"], target=row["target"], sensor_ns=b - a, phase_ns=duration,
                  cpu=accounting(row, raw, item["schedstats"]), detail=detail, step_range=row.get("step_range"))
    if isinstance(phases, capture.RuntimePhases):
        result["step_overlap_ns"] = {str(s["step"]): min(s["end_ns"], b) - max(s["start_ns"], a)
                                     for s in phases.steps if s["start_ns"] < b and s["end_ns"] > a}
        if row["kind"] in PERF:
            fname = "script" if e["loss_check"] == "script_show_lost_events" else "script_basic"
            if "memory_clock_sha256" in e:
                fname = "memory_script"
            path = root / (row["kind"] + ".private") / fname
            check(path.is_file() or "target_filter" not in e, "missing_perf_timeline")
            if path.is_file():
                with path.open(errors="replace") as f:
                    resolved = Counter() if row["kind"] == "cpu" else None
                    result["sample_counts"] = attribute(f, phases, a, b, detail["phases"], resolved)
                    if resolved is not None:
                        check(sum(resolved.values()) == detail["samples"] - e["unresolved"],
                              "resolved_samples_disagree")
                        result["resolved_counts"] = dict(resolved)
    return result


def collect(path, scope, case, requested):
    if path.is_file():
        return capture.read(path), {}, None, None
    doc = capture.audit([path], scope, case, requested)
    phases, _, _ = capture.workload(path, scope)
    raw = capture.read(path / "evidence.private")
    detail = {r["kind"]: r for r in raw["records"]}
    if scope == "runtime":
        data = capture.read(next((path / "app").glob("*.json")))
        ledger = runtime(phases.steps, data)
    else:
        durations = [b - a + d - c for a, b, c, d in phases.spans]
        ledger = dict(waves=len(durations), read_release_ns=sum(durations),
                      peak_ns=max(durations), phase_ns=phases.duration(phases.spans[0][0], phases.spans[-1][-1]))
    return doc, detail, phases, ledger


def failed_sensor(row, cause):
    kind = row["kind"]
    gap = dict(kind=kind, cause=cause)
    for key in ("stage", "commands", "step_range", "seconds"):
        if key in row:
            gap[key] = row[key]
    e = row.get("evidence", {})
    if kind in PERF and "phases" in e:
        gap["phase_counts"] = {
            phase: {k: value[k] for k in ("samples", "unresolved", "unresolved_modules") if k in value}
            for phase, value in e["phases"].items()
        }
        gap["decode_gaps"] = {k: v for k, v in e.items() if k.endswith("_gap")}
    if kind == "ummu":
        parts = (e.get("idle_before", {}), e, e.get("idle_after", {}))
        gap["pmcg"] = {
            event: [part.get("counters", {}).get(event) for part in parts]
            for event in sorted(e.get("events", {}))
        }
        gap["control_errors"] = [part.get("cause") for part in parts]
    return gap


def audit(paths, scope, case, requested):
    check(case > 0 and requested and set(requested) <= set(capture.KINDS)
          and len(set(requested)) == len(requested), "invalid_selection")
    check(paths, "missing_paths")
    identity, seen, runs, observed, resolved = None, set(), [], set(), set()
    final, seal, threads = False, False, False
    for path in paths:
        doc, private, phases, ledger = collect(path, scope, case, requested)
        check(doc["case"] == case and doc["scope"] == scope and doc["observed"], "wrong_workload")
        identity = identity or doc["workload"]
        check(identity["identity"] and doc["workload"] == identity, "mixed_experiment")
        for item in doc["observed"]:
            check(item["evidence"] not in seen, "duplicate_observation")
            seen.add(item["evidence"])
            result = dict(ledger=item["ledger"], evidence=item["evidence"], trace=ledger,
                          source="compact" if path.is_file() else "verified_directory", records=[])
            if isinstance(phases, capture.RuntimePhases):
                result["tail_retry"] = tail_retry(phases)
            runs.append(result)
            for row in item["records"]:
                kind = row["kind"]
                if row["status"] != "pass":
                    result["records"].append(failed_sensor(row, row.get("cause", "unknown")))
                    continue
                try:
                    check(kind in capture.KINDS, "unknown_probe")
                    record = observation(row, private.get(kind, {}), item, identity, path, phases)
                except (ValueError, KeyError, TypeError, OSError) as exc:
                    result["records"].append(failed_sensor(row, capture.sensors.failure(exc)))
                    continue
                observed.add(kind)
                if kind in PERF and record["detail"]["resolved_fraction"] >= 0.70:
                    resolved.add(kind)
                if kind == "syncstack" and capture.bw28_sync.usable(
                    record["detail"], "onload" if scope == "runtime" else "read"
                ):
                    resolved.add(kind)
                if kind == "threads" and record["cpu"] and record["cpu"]["all_matched"]:
                    threads = True
                if kind == "cpu":
                    counts = record.get("resolved_counts", record.get("sample_counts", {}))
                    final |= bool(counts.get("127"))
                    seal |= bool(counts.get("drain_seal"))
                result["records"].append(record)
    missing = sorted(set(requested) - observed)
    gaps = []
    if "threads" in requested and not threads:
        gaps.append("per_thread_accounting")
    if any(r["trace"] is None for r in runs):
        gaps.append("archived_summary_without_raw_clock")
    if scope == "runtime" and "cpu" in requested:
        if not final:
            gaps.append("step_127_cpu_samples")
        if identity["shape"].get("mode") in ("local", "remote", "mixed") and not seal:
            gaps.append("drain_seal_cpu_samples")
    limited = sorted((set(requested) & observed & (PERF | {"syncstack"})) - resolved)
    return dict(schema="bw26-topdown-v1", scope=scope, case=case, identity=identity["identity"],
                shape=identity.get("shape"), pinned_cpu=identity.get("pinned_cpu"),
                requested=requested, missing=missing, gaps=gaps, limited_symbols=limited,
                status="gap" if missing or gaps or limited else "pass", observations=runs)


def main():
    if sys.argv[1:2] == ["run"]:
        return run()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scope", choices=("runtime", "sdk", "shm"), required=True)
    parser.add_argument("--case", type=int, required=True)
    parser.add_argument("--kinds", default=capture.DEFAULT)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("paths", type=Path, nargs="+", help="Original BW25 capture directories or saved compact JSON")
    args = parser.parse_args()
    os.umask(0o077)
    result = audit(args.paths, args.scope, args.case, args.kinds.split(","))
    capture.write(args.out, result)
    print(capture.encode({k: v for k, v in result.items() if k != "observations"}))
    return int(result["status"] != "pass")


if __name__ == "__main__":
    raise SystemExit(main())
