"""Recompute selected published metrics without copying raw field records."""

import csv
import json
import sys
from collections import defaultdict
from hashlib import sha256
from pathlib import Path
from statistics import fmean


def section(text, path):
    lines = text.splitlines()
    start = lines.index("=== ./" + path + " ===") + 1
    end = next(
        (i for i in range(start, len(lines)) if lines[i].startswith("=== ./")),
        len(lines),
    )
    return [line for line in lines[start:end] if line.strip()]


def fixed(text):
    rows = defaultdict(list)
    for row in csv.DictReader(section(text, "rounds.csv")):
        if row["group"] == "fixed" and row["strict"] == "False":
            rows[row["arm"]].append(
                (
                    int(row["round"]),
                    float(row["service_us"]),
                    float(row["lifecycle_with_checks_us"]) / 1000,
                )
            )
    assert len(rows) == 7
    for arm, values in rows.items():
        values.sort()
        assert [x[0] for x in values] == [1, 2]
        print(
            f"{arm:14s}   "
            + "    ".join(
                f"{service:.1f} us / {life:.2f} ms" for _, service, life in values
            )
        )


def reserve(text):
    for group in ("before", "after"):
        rows = defaultdict(list)
        for line in section(text, f"env/reserve-{group}-rows.jsonl"):
            row = json.loads(line)
            arm = row["arm"]
            metrics = row["metrics"]
            assert row["status"] == "EXPLORATORY_ONLY"
            assert metrics["selected_bytes"] == (0 if arm == "hbm" else 26962944)
            rows[arm].append((row["phase"], metrics))
        assert len(rows) == 8
        for arm, records in rows.items():
            assert sorted(r for r, _ in records) == [f"r{i}" for i in range(1, 6)]
            rate, p99, cpu = (
                fmean(m[field] for _, m in records)
                for field in ("tokens_per_s", "onload_p99_ms", "cpu_ms_per_token")
            )
            print(
                f"{group:6s} {arm:14s} {rate:8.2f} tok/s   mean(p99) {p99:7.3f} ms   CPU {cpu:.3f} ms/token"
            )


def diagnostic(text):
    lines = section(text, "records/section5-rounds-v11.md")
    start = next(
        i
        for i, line in enumerate(lines)
        if line.startswith("| arm | wall | onload | writeback |")
    )
    rows = lines[start + 2 : start + 7]
    assert len(rows) == 5
    for line in rows:
        fields = [value.strip() for value in line.strip("|").split("|")]
        wall, onload, write = map(float, fields[1:4])
        print(
            f"{fields[0]:14s}   onload {onload / wall:.2%}   writeback {write / wall:.2%}"
        )


if __name__ == "__main__":
    checks = {
        "c4-hs110-run.log": fixed,
        "r9v10-archive.log": reserve,
        "r9v11-archive.log": diagnostic,
    }
    for name, check in checks.items():
        raw = (Path(sys.argv[1]) / name).read_bytes()
        print(name, sha256(raw).hexdigest())
        check(raw.decode("utf-8"))
