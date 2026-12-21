"""Recompute the fixed R9-seal merged archive. Emit only allowlisted aggregate and numeric fields."""

import json
import math
from statistics import mean, median, stdev
import sys


PROBES = {"original": (1, 1, False), "receipt": (1, 1, True), "verify4": (4, 1, True),
          "nx4": (4, 4, True), "nx16": (16, 4, True)}
ARMS = ("staged", "required")
CASES = ("sync", "g4d1", "g16nx", "g4nx")
TAILS = {"boundary-diag": (4, 1), "seal-screen": (5, 1), "seal-final-c": (2, 3)}
AA = "final/aa-probes.ndjson"
SELECTION = "final/final-selection-runs.ndjson"
REJECT = "seals/b089-multi-reject.jsonl"
SIZES = {**{f"seals/{name}.jsonl": 7 for name in PROBES}, AA: 21, SELECTION: 32, REJECT: 5,
         **{f"replay/{name}-tails.ndjson": blocks * rounds * 2 for name, (blocks, rounds) in TAILS.items()}}
TIMES = ("wall_ns", "process_cpu_ns", "write_metadata_ns", "write_owner_ns")
PERCENTILES = tuple(f"steady_active_batch_p{p}_ms" for p in (50, 95, 99))


def _check(ok):
    if not ok:
        raise ValueError("unexpected R9-seal data")


def _object(pairs):
    obj = dict(pairs)
    _check(len(obj) == len(pairs))
    return obj


def _sections(lines):
    headers = {f"=== ./{path} ===": path for path in SIZES}
    result, current = {}, None
    for line in lines:
        line = line.strip()
        if line.startswith("=== ") and line.endswith(" ==="):
            current = headers.get(line)
            if current:
                _check(current not in result)
                result[current] = []
        elif current and line:
            if line.startswith("[") and line.endswith(("#", "$")):
                current = None
                continue
            row = json.loads(line, object_pairs_hook=_object, parse_constant=lambda _: _check(False))
            _check(type(row) is dict and len(result[current]) < SIZES[current])
            result[current].append(row)
    _check({path: len(rows) for path, rows in result.items()} == SIZES)
    return result


def _fixed(row, **expect):
    for key, value in expect.items():
        _check(type(row.get(key)) is type(value) and row[key] == value)


def _positive(value, *, integer=False):
    _check(type(value) in ((int,) if integer else (int, float)) and math.isfinite(value) and value > 0)
    return value


def _change(value, base):
    return round(100 * (value / base - 1), 6)


def _probe(rows, name):
    group, workers, receipt = PROBES[name]
    calls = 32 + 16 // group + (0 if receipt else 32)
    values = []
    for i, row in enumerate(rows, 1):
        _fixed(row, iteration=i, pages=16, commits=16, verified=16, group=group, workers=workers,
               page_bytes=4096, data_receipt=receipt, multi_publish=False, write_data_set_keys=16,
               write_data_set_calls=16, write_intent_set_keys=16, write_intent_set_calls=16,
               write_intent_verify_calls=16 // group)
        receipt_calls = 0 if receipt else 16
        counters = dict(write_receipt_set_keys=receipt_calls, write_receipt_set_calls=receipt_calls,
                        write_receipt_verify_calls=receipt_calls, write_data_receipts=16 if receipt else 0,
                        write_multi_publish_calls=0, write_confirm_calls=0, write_confirm_bytes=0,
                        write_confirm_ns=0)
        for key, expected in counters.items():
            actual = row.get(key, 0)
            _check(type(actual) is int and actual == expected)
        if "timed_sdk_calls" in row:
            _fixed(row, timed_sdk_calls=calls)
        values.append({field: _positive(row[field], integer=True) for field in TIMES})
    summary = {k.removesuffix("_ns") + "_ms": median(r[k] for r in values) / 1e6 for k in TIMES}
    return dict(group=group, workers=workers, data_receipt=receipt, timed_sdk_calls_per_round=calls,
                median=summary, rounds=values)


def _selection(rows):
    result = {case: {} for case in CASES}
    for case in CASES:
        for arm in ARMS:
            group = [r for r in rows if r["case"] == case and r["arm"] == arm]
            reports = [r for r in group if r["kind"] == "medians"]
            _check(len(group) == 4 and len(reports) == 1)
            report = {k: _positive(reports[0][k]) for k in
                      ("tokens_per_s", "steady_batch_tokens_per_s", "cpu_ms_per_token", *PERCENTILES)}
            percentiles = [report[k] for k in PERCENTILES]
            _check(percentiles == sorted(percentiles))
            rounds = []
            for i in range(1, 4):
                matches = [r for r in group if r["kind"] == "round" and r["file"] == f"r{i}-{arm}.json"]
                _check(len(matches) == 1)
                tps = _positive(matches[0]["tokens_per_s"])
                wall = _positive(matches[0]["session_wall_ns"], integer=True)
                # Session time also includes teardown, so it can only cross-check the token budget.
                _check(5120 <= wall * tps / 1e9 < 5121)
                rounds.append(dict(tokens_per_s=tps, session_wall_ns=wall))
            speeds = [r["tokens_per_s"] for r in rounds]
            speed = median(speeds)
            _check(abs(speed - report["tokens_per_s"]) <= .00051)
            current = dict(reported_medians=report, rounds=rounds, median_tokens_per_s=speed,
                           sample_cv_pct=100 * stdev(speeds) / mean(speeds))
            if case != "sync":
                base = result["sync"][arm]
                current["vs_sync_pct"] = {
                    "median_tokens_per_s": _change(speed, base["median_tokens_per_s"]),
                    **{k: _change(report[k], base["reported_medians"][k])
                       for k in report if k != "tokens_per_s"}}
            result[case][arm] = current
    return result


def _tail_arm(rows, long):
    total, boundary = (1136, 80) if long else (15, 1)
    deltas, low, high = [], 0, 0
    top = math.ceil(total / 100)
    for row in rows:
        for phase, size in (("intervals", total), ("boundary", boundary), ("ordinary", total - boundary)):
            _fixed(row[phase], samples=size)
            p50 = _positive(row[phase]["p50_ms"])
            if size >= 1000:
                _check(_positive(row[phase]["p99_ms"]) >= p50)
        deltas.append(round(row["boundary"]["p50_ms"] - row["ordinary"]["p50_ms"], 9))
        for key, size in (("slowest_one_percent", top), ("slowest_boundary_count", boundary)):
            tail = row[key]
            _fixed(tail, samples=size)
            lo, hi = tail["boundary_min"], tail["boundary_max"]
            _check(type(lo) is int and type(hi) is int and 0 <= lo <= hi <= size)
        low += row["slowest_one_percent"]["boundary_min"]
        high += row["slowest_one_percent"]["boundary_max"]
    out = dict(boundary_minus_ordinary_p50_ms=deltas, median_delta_ms=median(deltas),
               slowest_one_percent=dict(samples=top * len(rows), boundary_min=low, boundary_max=high))
    if long:
        out["median_interval_p99_ms"] = median(r["intervals"]["p99_ms"] for r in rows)
    return out


def _tails(rows, name):
    blocks, rounds = TAILS[name]
    result = []
    for block in range(blocks):
        group = rows[block * rounds * 2:(block + 1) * rounds * 2]
        for i, row in enumerate(group, 1):
            _fixed(row, input_index=i, run_index=1, seed=2026, page_rows=16, batch_size=4,
                   diagnostic=name == "boundary-diag")
        for i in range(0, len(group), 2):
            _check({r["arm"] for r in group[i:i + 2]} == set(ARMS))
        result.append({arm: _tail_arm([r for r in group if r["arm"] == arm], rounds == 3) for arm in ARMS})
    return dict(case_labels_available=False, blocks=result)


def analyze(lines):
    sections = _sections(lines)
    probes = {k: _probe(sections[f"seals/{k}.jsonl"], k) for k in PROBES}
    for probe in probes.values():
        probe["vs_original_pct"] = {k: _change(v, probes["original"]["median"][k])
                                    for k, v in probe["median"].items()}
    aa = [_probe(sections[AA][i:i + 7], "nx16") for i in range(0, 21, 7)]
    wall = [r["median"]["wall_ms"] for r in aa]
    reject = sections[REJECT]
    _fixed(reject[0], step="multi_attempt", rejected=True)
    _fixed(reject[1], step="post_reject_counters", commits=0, committed_bytes=0)
    _fixed(reject[2], step="readback", commits_after_single=4, ok=True)
    _fixed(reject[3], step="window_drained", window_used=0)
    _fixed(reject[4], step="done")
    return dict(
        probes=probes, nx16_aa=dict(groups=aa, median_wall_ms_by_group=wall,
                                   sample_cv_pct=100 * stdev(wall) / mean(wall)),
        b089=dict(multi_rejected=True, local_commits_after_reject=0, verified_after_retry=4, window_used=0),
        selection=_selection(sections[SELECTION]),
        tails={name: _tails(sections[f"replay/{name}-tails.ndjson"], name) for name in TAILS},
        limits=[
            "SDK stage counts exclude private readback and are not wire RPC counts.",
            "A/A covers three groups of seven nx16 probes only. Process independence is unverified.",
            "Selection has three rounds per arm and case. Only whole-run throughput medians are recomputable.",
            "Active batch p99 is reported, not onload p99. Session wall includes extra work.",
            "Tail blocks have no case IDs. Deltas are per-run p50 differences, not exclusive commit time.",
            "Local rejection counters cannot establish remote atomicity. No BAR1 read evidence.",
        ])


def main():
    try:
        _check(len(sys.argv) == 2)
        with open(sys.argv[1], encoding="utf-8") as stream:
            result = json.dumps(analyze(stream), allow_nan=False, indent=2)
    except (OSError, ValueError, TypeError, KeyError, ArithmeticError, RecursionError):
        print('{"error":"invalid R9-seal archive or input"}')
        return 1
    print(result)
    return 0


if __name__ == "__main__":
    sys.exit(main())
