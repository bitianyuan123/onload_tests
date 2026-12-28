"""Reconstruct BW2 scatter geometry. Optionally cross-check the private text summary, without executing patches."""

import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path

WIDTH, ROWS, REQUESTS = 584, 8192, 4
PAGE_ROWS = EXTENT_PAGES = 64
GAPS = (0, 580, 584, 1168, 2048, 3072)
DIGEST = "8cead8f72a32c0635d177a1b93ee38ebc264df6c2de0b35e1b17810d22439d32"


def check(value, message):
    if not value:
        raise ValueError(message)


def replay(pages):
    """Generate one extent for every row phase. All extents repeat modulo 64 rows."""
    check(pages in (2048, 4096), "unknown BW2 geometry")
    extents = pages // EXTENT_PAGES
    phases = set()
    for phase in range(PAGE_ROWS):
        positions = sorted((67 * i % pages) * PAGE_ROWS + (phase + 13 * i + 31 * (i // pages)) % PAGE_ROWS
                           for i in range(ROWS) if (67 * i % pages) < EXTENT_PAGES)
        check(len(positions) == len(set(positions)) == ROWS // extents, "unexpected row duplication")
        holes = Counter(b - a - 1 for a, b in zip(positions, positions[1:]))
        phases.add(tuple((gap,
                          ROWS - extents * sum(n for k, n in holes.items() if k * WIDTH <= gap),
                          ROWS + extents * sum(k * n for k, n in holes.items() if k * WIDTH <= gap))
                         for gap in GAPS))
    check(len(phases) == 1, "phase-sensitive workload")
    return {gap: {"ranges": count, "transfer_B": total * WIDTH, "amplification": total / ROWS}
            for gap, count, total in phases.pop()}


def uniform(pages, rows):
    """Expected consecutive selected pairs, sampling distinct rows with equal probability."""
    n, extent = pages * PAGE_ROWS, PAGE_ROWS * EXTENT_PAGES
    probability = rows / n * (rows - 1) / (n - 1)
    runs = payload = rows
    result = {}
    for holes in range(3):
        pairs = (n // extent) * (extent - 1 - holes) * probability
        runs -= pairs
        payload += holes * pairs
        result[holes * WIDTH] = dict(expected_ranges=runs, expected_amplification=payload / rows)
        probability *= (n - rows - holes) / (n - 2 - holes)
    return result


def summaries(path):
    sections = {"r2-radix-pair.jsonl": 4, "r3-r4-summary.jsonl": 20}
    rows = []
    lines = path.read_text(encoding="utf-8").splitlines()
    for name, count in sections.items():
        marker = f"=== ./results/{name} ==="
        check(lines.count(marker) == 1, "missing or duplicate summary section")
        start = lines.index(marker) + 1
        before = len(rows)
        for line in lines[start:]:
            if not line.strip() or line.startswith("==="):
                break
            rows.append(json.loads(line))
        check(len(rows) - before == count, "unexpected summary count")
    digest = hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    check(digest == DIGEST, "summary changed, review the new records before using BW2 assumptions")
    return {row["tag"]: row for row in rows}


def inspect(records, geometry):
    stats = {}
    for tag, r in records.items():
        check(r["status"] == "pass" and r["processes"] == 8, "unexpected run status")
        if "wrs" not in r:
            continue
        precise = tag.endswith("-base") or tag == "probe-gap580"
        shape = geometry[0 if precise else 1168]
        calls = r["windows"] * r["processes"] * r["burst"] * REQUESTS
        check(r["wrs"] == shape["ranges"] * calls, "unexpected number of WRs in " + tag)
        rate = r["logical_GBps"]
        amp = shape["amplification"]
        # Both displayed rates are rounded to the nearest 0.001 GB/s.
        check(math.isclose(rate * amp, r["GBps"], rel_tol=0, abs_tol=(1 + amp) * 0.0005),
              "displayed rates disagree with scatter geometry in " + tag)
        elapsed_ns = ROWS * WIDTH * calls / rate
        stats[tag] = dict(reported_logical_GBps=rate, reported_transfer_GBps=r["GBps"],
                          inferred_mean_window_ms=elapsed_ns / r["windows"] / 1e6,
                          inferred_MWRps=r["wrs"] * 1000 / elapsed_ns,
                          logical_GBps_per_reported_core=rate / r["cpu_cores"],
                          expected_calls=calls, expected_transfer_B=calls * shape["transfer_B"])
    pairs = {}
    for t in (1, 2):
        for prefix, baseline, variant in (("r2mp", "radix0", "radix1"), ("r3", "single", "dual"),
                                          ("r4", "base", "opt")):
            key = f"{prefix}-r{t}-"
            a, b = records[key + baseline], records[key + variant]
            pairs[key[:-1]] = {metric + "_ratio": b[metric] / a[metric]
                               for metric in ("GBps", "logical_GBps", "cpu_cores") if metric in a}
    return dict(summary_sha256=DIGEST, reported_pass_rows=len(records), reconstructed=stats, ratios=pairs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", nargs="?", type=Path)
    args = parser.parse_args()
    geometry = {pages: replay(pages) for pages in (2048, 4096)}
    result = dict(logical_B_per_request=ROWS * WIDTH, expected_geometry=geometry)
    result["uniform_without_replacement"] = {f"{pages}_pages_{n}_rows": uniform(pages, n)
                                             for pages, n in ((2048, ROWS), (4096, ROWS), (128, 64))}
    if args.archive:
        result.update(inspect(summaries(args.archive), geometry[2048]))
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
