"""Rebuild the public BW18 audit table from three private text deliveries (offline)."""
import argparse
import csv
import json
import math
import re
import sys
from pathlib import Path
from statistics import mean, median

from bw5_native import check
from bw6_evidence import coverage
from bw16_archive import sections

FIELDS = ("station source_line trial evidence config process_A process_B row_B rows_per_ctx "
          "sq_per_ctx issuers_per_ctx W_per_ctx steps notify GBps Mrows_s wall_ms active "
          "cpu_ns_wr empty_poll polls_per_wr flow_GBps flow_polls_per_wr source_pages "
          "dest_pages start_skew_us failed_checks p50_us p99_us").split()


def joined(values):
    return "|".join(str(round(v, 4)) for v in values)


def drift(line, doc):
    cfg, totals, series = doc["config"], doc["totals"], doc["series"]
    a, b = doc["A"], doc["B"]
    streams = a["streams"]
    n = len(streams)
    check(cfg["op"] == "read" and cfg["bytes"] == 584 and cfg["burst"] == 4
          and cfg["rows"] == 512 and cfg["chain"] == 128 and not cfg["order_group"]
          and not cfg["cqe_group"] and n == len(b["streams"]), "unexpected drift shape")
    count = cfg["rows"] * cfg["burst"] * cfg["steps"]
    for s in streams:
        check(s["wrs"] == s["completed"] == s["cqes"] == count == s["posts"] * 128
              and s["useful_bytes"] == count * 584
              and s["end_monotonic_ns"] - s["begin_monotonic_ns"] == s["series_ns"] > 0, "bad stream")
    start = min(s["begin_monotonic_ns"] for s in streams)
    skew = max(s["begin_monotonic_ns"] for s in streams) - start
    wall = max(s["end_monotonic_ns"] for s in streams) - start
    overlap = min(s["end_monotonic_ns"] for s in streams) - start - skew
    payload = count * n * 584
    check(payload == totals["useful_bytes"] == series["useful_bytes"] and count * n == totals["wrs"]
          and wall == series["wall_ns"] and math.isclose(payload / wall, series["GBps"])
          and 0 < series["common_active_fraction"] <= overlap / wall + 1e-6, "bad global clock or bytes")
    for name in ("polls", "empty_polls", "posts", "wrs"):
        check(sum(s[name] for s in streams) == totals[name], "bad total " + name)
    agg = dict(series, series_ns=wall, all_active_series_fraction=series["common_active_fraction"])
    gate = coverage(dict(config=cfg, aggregate=agg), 3000, 0.8)
    check(gate == doc["coverage"], "disagree with archived 3 s gate")
    execution = []
    for ep in [a, b]:
        model = ep["execution"]["process_model"]
        check(model in ("single", "split") and ep["execution"]["local_processes"] ==
              (1 if model == "single" else n), "wrong process count")
        execution.append(model)
    return dict(station="optical17", source_line=line, trial=cfg["trial"], evidence="paired",
                config="progress" if cfg.get("progress") else "plain", process_A=execution[0], process_B=execution[1],
                row_B=584, rows_per_ctx=512, sq_per_ctx=cfg["jettys"], issuers_per_ctx=cfg["issuers"],
                W_per_ctx=cfg["depth"], steps=cfg["steps"], notify="plain", GBps=payload/wall,
                wall_ms=wall/1e6, active=series["common_active_fraction"], cpu_ns_wr=totals["issuer_cpu_ns"]/(n*count),
                empty_poll=totals["empty_polls"]/totals["polls"], polls_per_wr=totals["polls"]/(n*count),
                flow_GBps=joined(s["useful_bytes"]/s["series_ns"] for s in streams),
                flow_polls_per_wr=joined(s["polls"]/count for s in streams),
                source_pages=joined(s["memory"]["plan_pages"] for s in b["streams"]),
                dest_pages=joined(s["memory"]["plan_pages"] for s in streams), start_skew_us=skew/1000,
                failed_checks="|".join(k for k, v in gate["checks"].items() if not v) or "pass")


def optical17(parts):
    paired = [drift(i, json.loads(line)) for i, line in parts["drift-evidence.jsonl"]]
    check(len({r["trial"] for r in paired}) == len(paired) == 8, "missing drift data")
    yield from paired
    for i, line in parts["key-numbers.txt"]:
        if "size=656 " not in line:
            continue
        m = re.fullmatch(r"T(\d+) u0 size=656 rows=(\d+) q=(\d+) t=(\d+) W=(\d+) steps=(\d+) "
                         r"notify=(plain|ordered-each|tail) \| GB/s=([.\d]+) wall_ms=(\d+) all_active=([.\d]+) .*", line)
        check(m, "unexpected 656 B summary format")
        trial, rows, q, t, w, steps, notify, rate, wall, active = m.groups()
        rate = float(rate)
        implied = 656 * int(rows) * int(steps) * 2 / (int(wall) * 1e6)
        check(abs(implied-rate) <= 0.0051 + 0.51 * implied / int(wall), "656 B clock or byte mismatch")
        yield dict(station="optical17", source_line=i, trial=int(trial), evidence="summary",
                   config="656", row_B=656, rows_per_ctx=rows, sq_per_ctx=q, issuers_per_ctx=t,
                   W_per_ctx=w, steps=steps, notify=notify, GBps=rate, wall_ms=wall, active=active)


def optical15(parts):
    # Commas in paths were not quoted in trial-index.csv. Read the fixed-width suffix from the right.
    index = {}
    for _, line in parts["trial-index.csv"]:
        if not re.match(r"^\d+,", line):
            continue
        trial = int(line.partition(",")[0])
        suffix = line.rsplit(",", 13)[1:]
        index[trial] = suffix
    for i, line in parts["key-numbers.txt"]:
        m = re.fullmatch(r"T(\d+) paths=(u\d(?:,u\d)*) sched=(None|aiv) engine=(False|True) notify=(each|tail) "
                         r"rows=(\d+) q=(\d+) t=(\d+) d=(\d+) steps=(\d+) \| GB/s=([\d.]+) Mrows/s=[\d.]+ "
                         r"wall_ms=(\d+) all_active=([\d.]+) per_flow=\[([\d., ]+)\]"
                         r"(?: batch_p50_us=([.\d]+) p99_us=([.\d]+) n=\d+)?", line)
        check(m, "unrecognized optical15 summary")
        trial, paths, schedule, private, notify, rows, q, t, w, steps, rate, wall, share, flows, p50, p99 = m.groups()
        width, row, sq, th, depth, _, _, count, _, _, status, exact, _ = index[int(trial)]
        check((row,sq,th,depth,count) == (rows,q,t,w,steps) and status == "local_complete"
              and abs(float(rate)-float(exact)) <= .0051, "trial-index mismatch")
        yield dict(station="optical15", source_line=i, trial=int(trial), evidence="summary",
                   config="aiv" if schedule == "aiv" else "private" if private == "True" else "ring",
                   row_B=int(width), rows_per_ctx=rows, sq_per_ctx=q, issuers_per_ctx=t, W_per_ctx=w,
                   steps=steps, notify=notify, GBps=float(exact), wall_ms=wall, active=share,
                   flow_GBps=flows.replace(", ", "|"), p50_us=p50, p99_us=p99)


def electric15(parts):
    for i, line in parts["platform.txt"]:
        if not re.match(r"^\d+ ", line):
            continue
        trial, paths, width, _, rate, _, cost, _, active, empty, passed = line.split()
        check(paths in ("u0", "u0,u1") and passed in ("Y", "n")
              and all(re.fullmatch(r"[0-9]+[.][0-9]+", v) for v in (cost, active, empty)),
              "unknown electric15 mode or counters")
        yield dict(station="electric15", source_line=i, trial=int(trial),
                   evidence="field-pass" if passed == "Y" else "screen",
                   config=paths.replace(",", "|"), row_B=int(width), GBps=float(rate), cpu_ns_wr=cost,
                   empty_poll=empty, active=active)
    for name, items in parts.items():
        if not name.startswith("abba-sq-reuse-"):
            continue
        (i, line), = items
        j = json.loads(line)
        ratios = []
        for block in j["blocks"]:
            means = []
            for arm in ("A", "B"):
                cases = block["samples"][arm]
                variant = j["settings"][arm]
                check(variant in ("encoded","resident","static") and len(cases) == 2, "bad trial pair")
                means.append(mean(s["GBps"] for s in cases))
                for s in cases:
                    check(s["cr"] + s["inferred"] == 8192 * 4096 * 4, "replay work mismatch")
                    yield dict(station="electric15", source_line=i, trial=int(s["trial"]), evidence="abba",
                               config=variant, row_B=584, rows_per_ctx=8192, steps=4096, notify="tail",
                               GBps=s["GBps"], cpu_ns_wr=s["cpu_ns_wr"])
            ratios.append(means[1]/means[0])
        check(math.isclose(median(ratios), j["median_B_over_A"]["GBps"]), "ABBA ratio mismatch")
    for i, line in parts["ds-ladder-table.txt"]:
        arm = line.split()[0]
        check(re.fullmatch("(client|worker)-(base|deep|long|j4|j8)", arm), "bad ladder arm")
        blocks = re.findall(r"blk([0-3]) p50=(\d+) p99=(\d+)us", line)
        check([n for n, _, _ in blocks] == list("0123"), "incomplete or reordered DS blocks")
        for n, p50, p99 in blocks:
            phase = "prepared" if n in ("0", "3") else "indexed"
            yield dict(station="electric15", source_line=i, evidence="DS-summary", config=f"{arm}-{phase}-{n}",
                       row_B=584, p50_us=p50, p99_us=p99)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folder", type=Path)
    root = p.parse_args().folder
    rows = [*electric15(sections(root/"electric-bw15.log")), *optical15(sections(root/"optical-bw15.log")),
            *optical17(sections(root/"optical-bw17.log"))]
    check(len(rows) == 162, "incomplete or changed delivery")
    out = csv.DictWriter(sys.stdout, fieldnames=FIELDS, lineterminator="\n")
    out.writeheader()
    for row in rows:
        if "GBps" in row:
            row["Mrows_s"] = row["GBps"] * 1000 / row["row_B"]
        out.writerow({k: round(v, 6) if isinstance(v, float) else v for k, v in row.items()})


if __name__ == "__main__":
    main()
