#!/usr/bin/env python3
"""Count contiguous remote source runs from the Lab HS-023/083 schedule. No DMA or timing."""

import argparse
from collections import Counter, defaultdict
import csv
from hashlib import sha256
import json
from pathlib import Path
import runpy
import sys

SAMPLE = "reports/native-v4/hs023-native-20261204-184732-9385ab57/replay/sample/inputs-rank0.jsonl"
DIGEST = "ce16eda5db6c0ec963a9fcd8a6ccec44a5e39589133dcd660053fdcac68778bf"
PITCH = 37440
MODES = "page split_exact scale_span chunk576 row584".split()


def merge(parts):
    result = []
    for lo, hi in sorted(parts):
        assert 0 <= lo < hi <= PITCH
        if result and result[-1][1] >= lo:
            result[-1] = (result[-1][0], max(hi, result[-1][1]))
        else:
            result.append((lo, hi))
    return result


def intervals(rows, mode):
    value = [(i * 576, (i + 1) * 576) for i in rows]
    scale = [(36864 + i * 8, 36864 + (i + 1) * 8) for i in rows]
    if mode == "page":
        return [(0, PITCH)]
    if mode == "split_exact":
        return merge(value + scale)
    if mode == "scale_span":
        return merge(value + [(min(scale)[0], max(scale)[1])])
    if mode == "chunk576":
        return merge([(lo // 576 * 576, (hi + 575) // 576 * 576) for lo, hi in value + scale])
    if mode == "row584":
        return merge([(i * 584, (i + 1) * 584) for i in rows])
    raise ValueError(mode)


def schedule(lab):
    data = (lab / SAMPLE).read_bytes()
    if sha256(data).hexdigest() != DIGEST:
        raise ValueError("unexpected Lab selection sample")
    x, y = [json.loads(line)["topk"] for line in data.splitlines()]
    fixture = runpy.run_path(str(lab / "scripts/unified-kernel-correctness.py"))
    tags, order = [-1] * 512, list(range(512))
    for step in range(1, 129):
        newest = 4095 + step // 4
        selected = x if step % 2 else y
        _, tags, order, pairs, _ = fixture["model_cache"](tags, order, [None if k == 4095 else k for k in selected])
        if step == 1 or step % 4 == 0:
            yield step, [newest]
        yield step, [k for k, _ in pairs]


def count(keys):
    pages = defaultdict(set)
    for key in keys:
        page, row = divmod(key, 64)
        pages[page].add(row)
    assert sum(map(len, pages.values())) == len(keys)
    result = {m: Counter(pages=len(pages), rows=len(keys), useful=len(keys) * 584) for m in MODES}
    for rows in pages.values():
        for mode, row in result.items():
            spans = intervals(rows, mode)
            assert all(any(a <= lo and hi <= b for a, b in spans)
                       for lo, hi in intervals(rows, "row584" if mode == "row584" else "split_exact"))
            n = sum(hi - lo for lo, hi in spans)
            assert len(rows) * 584 <= n <= PITCH
            row.update(payload=n, remote_runs=len(spans), write13_per_page=(len(spans) + 12) // 13)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lab", type=Path, help="trusted hisparse-lab checkout at 45fe4a1")
    args = parser.parse_args()
    totals = defaultdict(Counter)
    for step, keys in schedule(args.lab):
        for mode, counts in count(keys).items():
            if step == 2:
                totals["step2", mode].update(counts)
            totals["sequence128", mode].update(counts)
    assert totals["step2", "page"]["rows"] == 108
    assert totals["step2", "page"]["pages"] == 28
    assert totals["sequence128", "page"]["useful"] == 8254256
    assert totals["sequence128", "page"]["pages"] == 3556
    out = csv.writer(sys.stdout, lineterminator="\n")
    fields = "pages rows useful payload remote_runs write13_per_page".split()
    out.writerow(["trace", "plan", *fields, "payload_over_useful"])
    for trace in ("step2", "sequence128"):
        for mode in MODES:
            values = totals[trace, mode]
            out.writerow([trace, mode, *(values[k] for k in fields), f'{values["payload"]/values["useful"]:.5f}'])


if __name__ == "__main__":
    main()
