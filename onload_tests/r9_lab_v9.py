"""Recompute V9 staged write and READ evidence from the compact field transcript."""

import argparse
from collections import Counter, defaultdict
import csv
from functools import lru_cache
from itertools import combinations_with_replacement
import json
from math import factorial, prod
from pathlib import Path
import re
from statistics import fmean


def require(ok, message):
    if not ok:
        raise ValueError(message)


def _table(text, name):
    parts = text.split(f"=== ./{name}.csv ===\n")
    require(len(parts) == 2, f"missing or duplicate {name} section")
    header, *rows = csv.reader(parts[1].split("\n\n", 1)[0].splitlines())
    require(header and rows, f"empty {name} section")
    if name == "rounds":
        for row in [header, *rows]:
            require(len(row) >= 2 and row[0] == row[1], "conflicting round group")
            del row[0]
    if name == "transport":
        for row in rows:
            require(len(row) > 2, "missing transport kind")
            if row[2] == "miss_queue":
                require(len(row) == 15, "invalid issuer columns")
                row.extend([""] * 21)
            else:
                require(row[2] == "direct_setup" and len(row) == 27 and row[-3:] == [""] * 3,
                        "invalid setup columns")
                row[3:] = [""] * 12 + row[3:-3]
    require(len(set(header)) == len(header) and all(len(row) == len(header) for row in rows),
            f"invalid {name} columns")
    return [dict(zip(header, row)) for row in rows]


def _rounds(rows):
    groups, digests = defaultdict(list), set()
    for row in rows:
        digest = row["steps_sha256"]
        require(re.fullmatch("[0-9a-f]{64}", digest) and digest not in digests, "duplicate or invalid step digest")
        digests.add(digest)
        costs = [int(row[k] or 0) for k in ("first_wall_ns", "first_inc_ns", "sum_active_wall_ns",
                                          "sum_active_inc_ns", "drain_ns")]
        require(min(costs) >= 0 and sum(costs) == int(row["critical_ns"]) <= int(row["sequence_ns"])
                and int(row["n_active"]) == 127, "critical path or sample count mismatch")
        if row["tail_mode"] == "private":
            count = {"0": "1", "1": "32", "4": "8"}[row["seal_every"]]
            require(row["commits"] == row["tail_commits"] == count and row["ack_rows"] == "32",
                    "missing snapshot acknowledgement")
        else:
            require(row["tail_mode"] == "commit" and row["commits"] in ("", "32"), "unexpected commit count")
        groups[row["group"], row["arm"]].append(row)
    for runs in groups.values():
        runs.sort(key=lambda r: int(r["round"]))
        require([int(r["round"]) for r in runs] == list(range(8)), "incomplete or duplicate round")
        require(len({(r["timing"], r["receipt"], r["tail_mode"], r["seal_every"]) for r in runs}) == 1,
                "write protocol drift")
    return groups


def _tail(runs, field):
    k = sum(int(r["n_active"]) for r in runs) // 100 + 1
    values = []
    for i, row in enumerate(runs):
        pairs = [tuple(map(int, x.split(":"))) for x in row[field].split()]
        require(len(pairs) == len({t for t, _ in pairs}) == k
                and all(0 < t <= int(row["n_active"]) and ns >= 0 for t, ns in pairs), "invalid top sample")
        values.extend((ns, i) for _, ns in pairs)
    return sorted(values, reverse=True), k


@lru_cache(maxsize=4)
def _weights(size):
    # Collapse all n**n matched draws to distinct round multiplicities.
    result = []
    for draw in combinations_with_replacement(range(size), size):
        weights = tuple(draw.count(i) for i in range(size))
        ways = factorial(size) // prod(factorial(v) for v in weights)
        result.append((weights, ways))
    return result


def _weighted(tail, weights):
    values, remaining = tail
    for value, index in values:
        remaining -= weights[index]
        if remaining <= 0:
            return value
    raise ValueError("insufficient retained tail")


def _paired(a, b, size=8):
    counts = Counter()
    for weights, ways in _weights(size):
        counts[_weighted(b, weights) - _weighted(a, weights)] += ways
    cumulative, limits = 0, []
    for value, count in sorted(counts.items()):
        cumulative += count
        while len(limits) < 2 and cumulative * 40 >= (1, 39)[len(limits)] * size ** size:
            limits.append(value / 1000)
    require(cumulative == size ** size, "bootstrap weights")
    return dict(delta_p99_us=(b[0][b[1]-1][0] - a[0][a[1]-1][0]) / 1000, exact_round_ci95_us=limits)


def _average(rows, field):
    cells = [r[field] for r in rows if r[field]]
    require(len(cells) in (0, len(rows)), f"partial data for {field}")
    return fmean(map(int, cells)) if cells else None


def _summary(rows, tails):
    result = {field + "_p99_us": values[k - 1][0] / 1000 for field, (values, k) in tails.items()}
    for field in ("sum_active_inc_ns", "critical_ns", "sequence_ns", "history_ns", "release_ns", "drain_ns",
                  "service_ns", "retire_ns", "wait_ns", "write_base_read_ns", "write_metadata_ns",
                  "write_confirm_ns", "proc_cpu_ns", "issuer_cpu_ns"):
        v = _average(rows, field)
        if v is not None:
            result[field[:-3] + "_mean_ms"] = round(v / 1e6, 6)
    if rows[0]["tail_mode"] == "commit" and rows[0]["write_base_read_ns"]:
        fields = ("write_base_read_ns", "write_metadata_ns", "write_confirm_ns")
        result["mirror_unattributed_mean_ms"] = round(
            (_average(rows, "sum_active_inc_ns") - sum(_average(rows, k) for k in fields)) / 1e6, 6)
    return result


def _history(row):
    children = {
        "write": ("commit", "base_read", "bind", "drain"),
        "commit": ("owner", "metadata", "checksum"),
        "owner": ("confirm", "data_set"),
        "metadata": ("intent_set", "intent_verify"),
    }

    def elapsed(name):
        return float(row[name + "_ns"])

    exclusive = {}
    for parent, parts in children.items():
        rest = elapsed(parent) - sum(map(elapsed, parts))
        require(rest >= 0 and all(elapsed(k) >= 0 for k in parts), "history stage nesting")
        exclusive[parent + "_other"] = rest
        exclusive.update({k: elapsed(k) for k in parts if k not in children})
    return {k: round(v / 1e6, 6) for k, v in exclusive.items()}


def _anchors(initial, summary):
    anchors = {
        "main": (("native-graph", "hbm", "local-overlap", "pool-read-overlap"),
                 {"wall": 3, "with_write": 4}),
        "write-pool": (tuple("pool-read-overlap-" + arm for arm in
                             ("base-receipt", "async", "async-receipt", "checkpoints", "private")),
                       {"with_write": 2}),
    }
    checked = 0
    for group, (arms, fields) in anchors.items():
        sections = re.split(r"^## ", initial, flags=re.MULTILINE)
        matches = [block for block in sections if f" {group}（" in block.partition("\n")[0]]
        require(len(matches) == 1, f"missing or duplicate original {group}")
        rows = [line.split("|") for line in matches[0].splitlines() if line.startswith("|")]
        for arm in arms:
            cells, = [row for row in rows if row[1] == arm]
            for metric, i in fields.items():
                actual = summary[group][arm][metric + "_p99_us"]
                require(abs(float(cells[i]) - actual) <= 0.005001, "original summary disagrees")
                checked += 1
    return checked


def audit(text, initial=None):
    schema = {
        "rounds": (1048, ("arm", "round")),
        "pairs": (684, ("baseline", "candidate", "metric")),
        "stages": (36, ("arm", "kind")),
        "transport": (69, ("arm", "kind")),
        "performance": (110, ("case",)),
    }
    tables = {}
    for name, (size, keys) in schema.items():
        rows = tables[name] = _table(text, name)
        ids = {tuple(row[k] for k in ("group", *keys)) for row in rows}
        require(len(rows) == len(ids) == size, f"incomplete or duplicate {name}")
    groups = _rounds(tables["rounds"])
    tails = {key: {field: _tail(runs, "top_" + field) for field in ("wall", "with_write")}
             for key, runs in groups.items()}
    counts = Counter()
    for row in tables["performance"]:
        key = row["group"], row["case"]
        if key[0] == "holdout":
            continue
        require(all(row[k] == groups[key][0][k] for k in ("timing", "tail_mode", "receipt", "seal_every"))
                and int(row["n_active"]) == 1016 and int(row["rounds"]) == 8, "timing or protocol drift")
        for field, (values, k) in tails[key].items():
            require(values[k - 1][0] == int(row[field + "_p99"]), "wrong aggregate p99")
            counts["absolute_p99"] += 1
    for row in tables["pairs"]:
        group, field = row["group"], row["metric"].removesuffix("_ns")
        if group == "holdout" or field not in ("wall", "with_write"):
            continue
        aa = tails[group, row["baseline"]][field]
        bb = tails[group, row["candidate"]][field]
        require(bb[0][bb[1]-1][0] - aa[0][aa[1]-1][0] == int(row["p99_delta_ns"]), "wrong paired p99")
        counts["paired_p99"] += 1
    history = None
    for row in tables["stages"]:
        require(row["kind"] == "history_write" and int(row["commits"]) == 64, "not a history record")
        require(int(row["committed_bytes"]) == 64 * 37440, "wrong history bytes")
        parts = _history(row)
        if (row["group"], row["arm"]) == ("write-pool", "pool-read-overlap"):
            history = parts
        counts["history_only"] += 1
    require(history is not None, "missing history reference")
    for row in tables["transport"]:
        if row["kind"] != "miss_queue":
            continue
        runs = groups[row["group"], row["arm"]]
        for a, b in (("thread_ns", "issuer_cpu_ns"), ("proc_cpu_ns", "proc_cpu_ns"),
                     ("sequence_wall_ns", "sequence_ns"), ("critical_path_ns", "critical_ns")):
            require(float(row[a]) == _average(runs, b), "queue and run counters disagree")
        counts["issuer_rows"] += 1
    counts.update(rounds=len(tables["rounds"]), series=len(groups))
    summary, comparisons = {}, {}

    def compare(group, arm, variant, metric):
        for key in ((group, arm), (group, variant)):
            summary.setdefault(group, {})[key[1]] = _summary(groups[key], tails[key])
        comparisons[f"{group}/{variant} minus {arm}/{metric}"] = _paired(
            tails[group, arm][metric], tails[group, variant][metric])

    for group, prefix in (("write-local", "local"), ("write-pool", "pool-read")):
        compare(group, prefix + "-v8", prefix + "-overlap", "with_write")
        for suffix in ("base", "receipt", "base-receipt", "async", "async-receipt", "checkpoints", "private"):
            compare(group, prefix + "-overlap", prefix + "-overlap-" + suffix, "with_write")
    for group in ("cold", "mixed", "transition", "warm", "mixed-fence"):
        compare(group, "pool-read-queue", "pool-read-issuer", "wall")
        compare(group, "pool-read-issuer", "pool-read-overlap", "wall")
    compare("mixed", "pool-read-queue", "pool-read-overlap", "wall")
    compare("main", "native", "local-overlap", "wall")
    compare("main", "local-v8", "local-overlap", "wall")
    for group in ("mixed", "spin0"):
        compare(group, "local-overlap", "pool-read-overlap", "wall")
    for arm in ("hbm", "local-overlap", "pool-read-overlap"):
        compare("main", "native-graph", arm, "wall")
    if initial is not None:
        counts["original_anchors"] = _anchors(initial, summary)
    setup, = [r for r in tables["transport"]
              if (r["group"], r["arm"], r["kind"]) == ("mixed", "pool-read-overlap", "direct_setup")]
    metrics = {k: float(v) for k, v in setup.items() if k.startswith("direct_") and v}
    return dict(checked=dict(counts), samples_per_arm=1016, scope="Lab V9 staged", summary=summary,
                pairs=comparisons, mixed_pool_read_overlap_setup=metrics,
                write_pool_read_overlap_history_exclusive_ms=history)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("transcript", type=Path)
    parser.add_argument("--initial", type=Path, help="optional earlier V9 summary transcript")
    args = parser.parse_args()
    try:
        initial = args.initial.read_text(encoding="utf-8") if args.initial else None
        print(json.dumps(audit(args.transcript.read_text(encoding="utf-8"), initial), indent=2, allow_nan=False))
    except (OSError, ValueError, KeyError, TypeError, IndexError, csv.Error):
        parser.error("invalid V9 final transcript or inconsistent counters")


if __name__ == "__main__":
    main()
