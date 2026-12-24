"""Recompute v11 diagnostic ratios from the text-only field return, without running its scripts."""

import argparse
import json
from math import isfinite
from pathlib import Path
import re
from statistics import fmean, stdev

REMOTE = ("staged", "packed", "pull-host", "required", "pull-gpu")
ALL = ("hbm", "pinned", "ds-local", *REMOTE)


def _section(text, name):
    parts = re.split(r"^=== \./([^\r\n]+) ===\r?$", text, flags=re.MULTILINE)
    found = [body for path, body in zip(parts[1::2], parts[2::2]) if path == "records/" + name]
    if len(found) != 1:
        raise ValueError("expected one " + name)
    return found[0]


def _rows(text, header, expected):
    lines = text.splitlines()
    if lines.count(header) != 1:
        raise ValueError("missing or repeated table")
    rows = {}
    for line in lines[lines.index(header) + 2:]:
        if not line.startswith("|"):
            break
        arm, *cells = [s.strip() for s in line.strip("|").split("|")]
        if arm in rows or len(cells) != header.count("|") - 2:
            raise ValueError("invalid table row")
        rows[arm] = cells
    if set(rows) != set(expected):
        raise ValueError("unexpected arm set")
    return rows


def _positive(value):
    number = float(value)
    if not isfinite(number) or number <= 0:
        raise ValueError("expected finite positive value")
    return number


def audit(text):
    profile = _section(text, "section5-rounds-v11.md")
    finals = _section(text, "section6-finals-evidence-v11.md")
    matches = re.findall(r"r9_step_profile（([1-9]\d*) steady batches，totals_ms", profile)
    if len(matches) != 1:
        raise ValueError("invalid batch count")
    batches = int(matches[0])
    times, rates = {}, {}
    header = "| arm | wall | onload | writeback | wait | commit | intent_set | data_set | confirm | 慢批 wall |"
    for arm, cells in _rows(profile, header, REMOTE).items():
        wall, onload, write, wait, commit, intent, data = map(_positive, cells[:7])
        if wait > write or write + onload > wall + 1:
            raise ValueError("invalid foreground totals")
        times[arm] = dict(onload_pct=round(100 * onload / wall, 2), wait_pct=round(100 * wait / wall, 2),
                          average_ms={k: round(value / batches, 2) for k, value in
                                      dict(wall=wall, onload=onload, wait=wait, commit=commit,
                                           intent_plus_data=intent + data).items()})
    for arm, (n, mean, cv, values) in _rows(finals, "| arm | n | mean tok/s | CV | 五轮值 |", ALL).items():
        samples = [_positive(x) for x in values.split("/")]
        if len(samples) != 5 or n != "5":
            raise ValueError("expected five runs")
        rates[arm] = dict(reported_mean=_positive(mean), reported_cv_pct=_positive(cv.removesuffix("%")),
                          rounded_values_mean=round(fmean(samples), 3),
                          rounded_values_sample_cv_pct=round(100 * stdev(samples) / fmean(samples), 3))
    return dict(scope="text_summary_only", steady_batches=batches, diagnostic=times, final_repeat=rates)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    print(json.dumps(audit(parser.parse_args().archive.read_text(encoding="utf-8")), indent=2, allow_nan=False))
