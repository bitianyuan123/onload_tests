"""Recompute BW9 optical stream totals, electric stride ABBA and perftest units."""
import argparse
import csv
import hashlib
import json
import math
import re
import statistics
from pathlib import Path


def check(value, detail):
    if not value:
        raise ValueError(detail)


def same(got, want, detail):
    check(math.isclose(got, want, rel_tol=1e-9, abs_tol=1e-9), detail)


def optical(d, line):
    cfg, series, totals = d["config"], d["series"], d["totals"]
    trial = cfg["trial"]
    issuer = {"read": "A", "write": "B"}[cfg["op"]]
    check(issuer == d["issuer"], (trial, "issuer"))
    digest = hashlib.sha256(json.dumps(cfg, sort_keys=True).encode()).hexdigest()
    if "shape_sha256" in d:
        check(digest == d["shape_sha256"], (trial, "config hash"))
    streams = d[issuer]["streams"]
    source = d["B"]["streams"]
    check(len(streams) == len(source) == len(cfg["paths"].split(",")), (trial, "paths"))
    duration = max(s["end_ns"] for s in streams) - min(s["begin_ns"] for s in streams)
    check(duration == series["wall_ns"] > 0, (trial, "wall clock"))
    repetitions = cfg["steps"] * cfg["burst"]
    wrs = math.ceil(cfg["rows"] / cfg["group"])
    posts = math.ceil(wrs / cfg["chain"])
    for s in streams:
        check(s["end_ns"] - s["begin_ns"] == s["series_ns"], (trial, "stream clock"))
        check(s["wrs"] == s["completed"] == wrs * repetitions, (trial, "completions"))
        check(s["posts"] == posts * repetitions, (trial, "posts"))
        check(s["useful_bytes"] == cfg["rows"] * repetitions * cfg["bytes"], (trial, "bytes"))
        for key in ("wrs", "posts", "cqes"):
            if "lane_" + key in s:
                check(sum(s["lane_" + key]) == s[key], (trial, "lane " + key))
        check(s["cqes"] + s.get("inferred_wrs", 0) == s["completed"], (trial, "cqes"))
    counts = {k: sum(s[k] for s in streams) for k in ("useful_bytes", "wrs", "posts", "cqes")}
    for k, n in counts.items():
        check(n == (series if k == "cqes" else totals)[k], (trial, "totals " + k))
    nbytes = counts["useful_bytes"]
    rates = dict(GBps=nbytes / duration, Mwr_s=counts["wrs"] * 1000 / duration,
                 Mrows_s=nbytes * 1000 / cfg["bytes"] / duration,
                 cpu_ns_wr=totals["issuer_cpu_ns"] / counts["wrs"],
                 empty_poll_fraction=totals["empty_polls"] / totals["polls"])
    for k, value in rates.items():
        same(series[k], value, (trial, k))
    check(series["useful_bytes"] == nbytes, (trial, "series bytes"))
    same(sum(s["useful_bytes"] / s["series_ns"] for s in streams),
         series["sum_individual_GBps_diagnostic"], (trial, "individual rates"))
    if cfg["stream"]:
        windows = [s["sample"][0] for s in streams]
        for key in ("polls", "empty_polls", "issuer_cpu_ns", "all_lanes_ns", "posts", "wrs", "useful_bytes"):
            check(sum(w[key] for w in windows) == totals[key], (trial, "stream " + key))
        intervals = sorted((w["start_ns"], w["start_ns"] + w["elapsed_ns"]) for w in windows)
        union = end = 0
        for a, b in intervals:
            union += max(0, b - max(a, end))
            end = max(end, b)
        common = max(0, min(b for a, b in intervals) - max(a for a, b in intervals))
        same(union / duration, series["duty"], (trial, "union duty"))
        same(common / duration, series["common_active_fraction"], (trial, "common duty"))
        same(totals["all_lanes_ns"] / sum(w["elapsed_ns"] for w in windows),
             series["lane_overlap_fraction"], (trial, "local lane overlap"))
        for resource in ("issuer", "lane"):
            starts = [w[resource + "_begin_ns"] for w in windows]
            ends = [a + w["all_" + resource + "s_ns"] for a, w in zip(starts, windows)]
            same(max(0, min(ends) - max(starts)) / duration, series["global_" + resource + "_fraction"],
                 (trial, resource + " overlap"))
        same(min(w["crossings"] for w in windows) / ((cfg["steps"] - 1) * cfg["jettys"]),
             series["min_crossing_fraction"], (trial, "ring progress"))
    elif d["alignment"]:
        same(d["alignment"]["span_ns"] / duration, series["duty"], (trial, "batch duty"))
        same(d["alignment"]["overlap"] * series["duty"], series["common_active_fraction"],
             (trial, "batch overlap"))
    cov = d["coverage"]
    share = cov["min_share"]
    checks = dict(replay=bool(cfg["replay"]),
                  unprofiled=not (cfg["trace"] or cfg["provider_perf"] or cfg["perf"] != "off"
                                  or cfg.get("queue_stats", False)),
                  long_enough=duration >= cov["min_ms"] * 1_000_000, busy=series["duty"] >= share,
                  flows=series["common_active_fraction"] >= share, lanes=series["lane_overlap_fraction"] >= share)
    if cfg["stream"]:
        checks.update(all_issuers=series["global_issuer_fraction"] >= share,
                      all_sq=series["global_lane_fraction"] >= share,
                      ring_progress=series["min_crossing_fraction"] >= share)
    check(checks == cov["checks"] and all(checks.values()) == cov["sustained"], (trial, "coverage"))
    fields = ("trial op paths route bytes rows steps burst chain group source_stride source_slots "
              "jettys issuers depth jfs jfc poll cqe_group order_group dispatch stream replay").split()
    out = dict(environment="optical", line=line, evidence="issuer_streams", issuer=issuer,
               **{k: cfg.get(k) for k in fields}, config_hash_ok="shape_sha256" in d,
               contexts=len(streams), threads=d["global_shape"]["threads"], queues=d["global_shape"]["queues"],
               wall_ns=duration, **counts, **rates, wr_per_post=counts["wrs"] / counts["posts"],
               wr_per_cqe=counts["wrs"] / counts["cqes"], min_ms=cov["min_ms"], min_share=share,
               sustained=all(checks.values()), failed_checks="|".join(k for k, v in checks.items() if not v))
    for key in ("duty", "common_active_fraction", "lane_overlap_fraction", "global_lane_fraction",
                "global_issuer_fraction", "min_crossing_fraction", "sum_individual_GBps_diagnostic"):
        out[key + "_reported"] = series.get(key)
    for key in ("stride", "slots", "kernel_kib", "plan_pages", "page_crossings"):
        out["src_" + key + "_reported"] = "|".join(str(s.get("memory", {}).get(key, "")) for s in source)
    batch = d["batch_ns"]
    if batch:
        check(batch["n"] == cfg["steps"], (trial, "batch count"))
        mean = d["alignment"]["span_ns"] / batch["n"]
        same(batch["mean"], mean, (trial, "batch mean"))
        # The archive omits the complete per-epoch series. Quantiles are not recomputed.
        out.update(batch_n=batch["n"], batch_mean_ns=mean, batch_p50_ns_reported=batch["p50"],
                   batch_p99_ns_reported=batch["p99"], batch_max_ns_reported=batch["maximum"])
    return out


def stride(d, line):
    check(d["settings"] == {"A": 584, "B": 1024}, "unexpected stride pair")
    result = []
    for index, block in enumerate(d["blocks"], 1):
        samples = block["samples"]
        for arm, group in samples.items():
            check(len(group) == 2, "unbalanced ABBA")
            for s in group:
                same(s["GBps"], s["wr_mps"] * 584 / 1000, (s["trial"], "stride rate"))
                result.append(dict(environment="electric", line=line, trial=s["trial"],
                                   evidence="abba_summary", op="read", bytes=584, source_stride=d["settings"][arm],
                                   GBps=s["GBps"], Mwr_s=s["wr_mps"], cpu_ns_wr=s["cpu_ns_wr"],
                                   duty_reported=s["duty"], abba_block=index, abba_arm=arm))
        for key, ratio in block["ratios"].items():
            sums = [sum(s[key] for s in samples[arm]) for arm in "AB"]
            same(ratio, sums[1] / sums[0], ("ABBA ratio", index, key))
    for key, ratio in d["median_B_over_A"].items():
        same(statistics.median(b["ratios"][key] for b in d["blocks"]), ratio, ("ABBA median", key))
    return sorted(result, key=lambda r: r["trial"])


def read_rows(fiber, electric):
    for ln, raw in enumerate(fiber.read_text(encoding="utf8").splitlines(), 1):
        if raw.startswith("{") and '"config"' in raw:
            yield optical(json.loads(raw), ln)
        match = re.match(r"T(\d+) (u\d) pt-([\w-]+).*?:: bytes=(\d+) iters=(\d+) BWavg_MBps=([\d.]+) Mpps=([\d.]+)", raw)
        if match:
            trial, alias, name, size, iters, label, mpps = match.groups()
            gbps = float(label) * 2**20 / 1e9
            check(abs(gbps - float(mpps)*int(size)/1000) < .000006 + int(size)*5e-10,
                  (trial, "optical rounded Mpps"))
            yield dict(environment="optical", line=ln, trial=int(trial), evidence="perftest_unverified",
                       op="read", paths=alias, chain=int(name.split("-")[-1]) if "-" in name else None,
                       bytes=int(size), iterations=int(iters), MB_label_reported=float(label),
                       GBps=gbps, Mpps_reported=float(mpps))
    section = ""
    for ln, raw in enumerate(electric.read_text(encoding="utf8").splitlines(), 1):
        if raw.startswith("=== "):
            section = raw
        elif "abba-stride.txt" in section and raw.startswith("{"):
            yield from stride(json.loads(raw), ln)
        elif "perftest-anchors.txt" in section and re.match(r"^\d{5} ", raw):
            trial, op, issuer, paths, chain, size, iters, label, rate, mpps = raw.split()
            gbps = float(label) * 2**20 / 1e9
            check(abs(gbps - float(rate)) < .00051, (trial, "MiB/s"))
            check(abs(gbps - float(mpps) * int(size) / 1000) < .000006 + int(size) * 5e-10,
                  (trial, "rounded Mpps"))
            yield dict(environment="electric", line=ln, trial=int(trial), evidence="perftest_unverified",
                       op=op, issuer=issuer, paths=paths, chain=int(chain), bytes=int(size),
                       iterations=int(iters), MB_label_reported=float(label), GBps=gbps, Mpps_reported=float(mpps))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("optical", type=Path)
    p.add_argument("electric", type=Path)
    p.add_argument("--out", required=True, type=Path)
    a = p.parse_args()
    rows = list(read_rows(a.optical, a.electric))
    check(len({(r["environment"], r["trial"]) for r in rows}) == len(rows), "duplicate trial")
    for kind, expected in (("issuer_streams", 35), ("abba_summary", 8), ("perftest_unverified", 36)):
        check(sum(r["evidence"] == kind for r in rows) == expected, ("incomplete BW9", kind))
    for row in rows:
        for k, v in row.items():
            if isinstance(v, str):
                check(re.fullmatch(r"[a-zA-Z0-9_|,-]*", v), ("unexpected identifier", k))
    fields = dict.fromkeys(k for row in rows for k in row)
    with a.out.open("w", encoding="utf8", newline="") as fp:
        writer = csv.DictWriter(fp, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: round(v, 8) if isinstance(v, float) else v for k, v in row.items()})
    print(f"{len(rows)} trials checked. Electric ABBA / vendor summaries lack per-stream clocks.")


if __name__ == "__main__":
    main()
