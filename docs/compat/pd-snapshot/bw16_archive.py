"""Audit BW12 text deliveries. Only export whitelisted measurements and case names."""
import argparse
import csv
import json
import math
from pathlib import Path
import re
import sys

from bw5_native import check
from bw6_evidence import coverage


def sections(path):
    result = {}
    current = []
    for line, text in enumerate(path.read_text().splitlines(), 1):
        match = re.fullmatch(r"=== \./(.+) ===", text)
        if match:
            name = match[1]
            check(name not in result, f"duplicate section {name}")
            result[name] = current = []
        elif text.strip():
            current.append((line, text))
    return result


def label(value):
    check(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_,-]*", value), "invalid measurement label")
    return value


def joined(values):
    return "|".join(map(str, values))


def audit_pair(record):
    cfg, series, totals = record["config"], record["series"], record["totals"]
    check(record["issuer"] == "A" and cfg["op"] == "read", "expect A issuing READ")
    streams = record["A"]["streams"]
    size = cfg["bytes"]
    count = cfg["rows"] * cfg["steps"] * cfg["burst"]
    n = len(streams)
    check(n == len(cfg["paths"].split(",")) == len(record["B"]["streams"]), "context count")
    check(all(s["wrs"] == s["completed"] == count and s["useful_bytes"] == count * size
              and s["end_ns"] - s["begin_ns"] == s["series_ns"] > 0 for s in streams), "per-flow conservation")
    span = max(s["end_ns"] for s in streams) - min(s["begin_ns"] for s in streams)
    overlap = max(0, min(s["end_ns"] for s in streams) - max(s["begin_ns"] for s in streams))
    check(span == series["wall_ns"] and n * count == totals["wrs"], "time or WR mismatch")
    payload = n * count * size
    check(payload == totals["useful_bytes"] == series["useful_bytes"]
          and math.isclose(payload / span, series["GBps"]), "wrong useful byte rate")
    check(sum(s["posts"] for s in streams) == totals["posts"]
          and sum(s["cqes"] for s in streams) == series["cqes"], "post or CQE mismatch")
    check(0 <= totals["empty_polls"] < totals["polls"] and
          math.isclose(totals["empty_polls"] / totals["polls"], series["empty_poll_fraction"]), "invalid poll counts")
    check(0 <= series["common_active_fraction"] <= overlap/span + 1e-6, "activity exceeds shared span")
    agg = dict(series, series_ns=span, all_active_series_fraction=series["common_active_fraction"])
    gate = coverage(dict(config=cfg, aggregate=agg), 1000, .8)
    check(gate["checks"] == record["coverage"]["checks"] and
          gate["sustained"] == record["coverage"]["sustained"], "BW12 coverage mismatch")
    timing = record.get("batch_ns") or {}
    check(re.fullmatch("[0-9a-f]{64}",record["A"]["binary_sha256"]), "binary hash")
    return dict(evidence="paired", GBps=payload/span, useful_bytes=payload, wall_ns=span, wrs=n*count,
                p50_us=timing["p50"]/1000 if timing else None,
                p99_us=timing["p99"]/1000 if timing.get("p99") is not None else None,
                span_share=overlap/span, common_active=series["common_active_fraction"],
                flow_ns=joined(s["series_ns"] for s in streams), flow_peak=joined(s["peak"] for s in streams),
                polls=totals["polls"], empty_polls=totals["empty_polls"],
                wr_per_poll=n*count/totals["polls"], empty_poll_fraction=series["empty_poll_fraction"],
                cqes_per_nonempty=series["cqes"]/(totals["polls"] - totals["empty_polls"]),
                posts=totals["posts"], cqes=series["cqes"], cpu_ns_wr=totals["issuer_cpu_ns"]/(n*count),
                sustained=gate["sustained"], failed_checks=joined(k for k,v in gate["checks"].items() if not v),
                binary=record["A"]["binary_sha256"][:12], exclusive=int(cfg.get("exclusive",False)),
                src_plan_pages=joined(s["memory"]["plan_pages"] for s in record["B"]["streams"]),
                src_kernel_kib=joined(s["memory"]["kernel_kib"] for s in record["B"]["streams"]),
                launch_skew_ns=max(s["begin_ns"] for s in streams) - min(s["begin_ns"] for s in streams))


def nl_counts(lines, expected_trial, n, per_flow):
    pairs = {}
    for line, text in lines:
        trial, state, side, port4, *values = text.split()
        check(int(trial) == expected_trial and port4 == "port4" and len(values) == 9 and values[4] == "port5",
              f"NL format line {line}")
        key = state, side
        check(key not in pairs, "duplicate NL snapshot")
        pairs[key] = [int(v,16) for v in values[:4]+values[5:]]
    check(not any(pairs["pre","A:"] + pairs["pre","B:"]), "nonzero NL baseline")
    a = pairs["post","A:"]
    check(a == pairs["post","B:"] and a[:2] == a[2:4] and a[4:6] == a[6:], "inconsistent NL snapshots")
    return dict(chip0_ctph_by_port=joined([a[0],a[4]]), expected_wr_per_flow=per_flow,
                chip0_observed_share=(a[0]+a[4])/(n*per_flow))


def optical(data):
    pairs = {}
    for name in ("batch.jsonl", "rate.jsonl", "rates-all.jsonl"):
        for line, raw in data[name]:
            record = json.loads(raw)
            trial = record["config"]["trial"]
            check(trial not in pairs, f"duplicate trial {trial}")
            pairs[trial] = line,record
    index = data["trial-index.csv"]
    fields = index[0][1].split(",")
    for line, text in index[1:]:
        if not text[0].isdigit():
            check(line == index[-1][0], "invalid index")
            continue
        # This field export did not quote the comma-separated path aliases.
        parts = text.rsplit(",",len(fields)-2)
        entry = dict(zip(fields, [*parts[0].split(",",1),*parts[1:]], strict=True))
        trial = int(entry["trial"])
        n = len(entry["paths"].split(","))
        check(n in (1,2,4) and entry["status"]=="local_complete", f"index {trial}")
        row = dict(site="optical", line=line, trial=trial, evidence="index", paths=label(entry["paths"]),
                   mode=label(entry["mode"]), GBps=float(entry["series_GBps"]),
                   schedule=label(entry["schedule"] or "base"))
        for key in ("bytes","rows","jettys","issuers","depth","chain","source_slots","source_seed","burst",
                    "steps","order_group","cqe_group"):
            row[key] = int(entry[key] or 0)
        row["per_sq_budget"] = row["depth"] // row["jettys"]
        if trial in pairs:
            row["line"],record = pairs.pop(trial)
            actual = audit_pair(record)
            check(abs(actual["GBps"] - row["GBps"]) <= .00051, "paired rate differs from index")
            for key in ("paths","bytes","rows","jettys","issuers","chain","depth","burst","steps"):
                check(row[key] == record["config"][key], f"inconsistent {key}, trial {trial}")
            row.update(actual)
        if f"{trial}.nl" in data:
            expected = row["rows"] * row["burst"] * (row["steps"] + 4 + 1)
            row.update(nl_counts(data[f"{trial}.nl"],trial,n,expected))
        yield row
    check(not pairs, "unindexed pairs")
    pages = data["ds-single-session.json"]
    tags = [line for line,text in pages if text.strip().startswith('"tag":')]
    for line,entry in zip(tags,json.loads("\n".join(text for _,text in pages)),strict=True):
        count = entry["windows"]
        rows = entry["requests"] * entry["rows"]
        check(entry["status"]=="pass" and sum(entry["rail_bytes"]) == 584*count*rows, "SDK rail bytes")
        row = dict(site="optical",line=line,trial=label(entry["tag"]),mode=label(entry["mode"]),evidence="sdk_summary",
                   GBps=entry["logical_GBps"],rows=rows,bytes=584,windows=count,posts=entry["posts"],
                   p50_us=entry["call_p50_us"],p99_us=entry["call_p99_us"],rails=len(entry["rail_bytes"]),
                   rail_bytes=joined(entry["rail_bytes"]))
        for field in ("post","group_wait","notify_return","read"):
            row[field+"_us_per_call"] = entry[field+"_ms"]*1000/count
        yield row


def electric(data):
    ledger = {}
    for name in ("ledger-common.txt","ledger-raw12.txt"):
        for _,line in data[name]:
            match = re.fullmatch(r"\[(\d+) \S+ (\S+)\s+([\d.]+)",line.strip())
            if match:
                ledger[int(match[1])] = label(match[2]),float(match[3])
    for name in ("common-workpoints.txt","ledger-raw-ev.txt"):
        for line,text in data[name]:
            trial,paths,size,mode,gb,wr,cpu,duty,active,*_ = text.split()
            trial = int(trial)
            case,rate = ledger.pop(trial,("",float(gb.split("=")[1])))
            check(abs(rate-float(gb.split("=")[1])) <= .0051, f"electric rate disagreement {trial}")
            yield dict(site="electric",line=line,trial=trial,paths=label(paths),case=case,mode=label(mode),
                       bytes=int(size),evidence="reported",GBps=rate,cpu_ns_wr=float(cpu.split("=")[1]),
                       common_active=float(active.split("=")[1]))
    check(not ledger, "missing electric activity records")
    for line,text in data["placement-three-way.txt"]:
        trial,paths,*_,rate=text.split()
        yield dict(site="electric",line=line,trial=int(trial[1:]),paths=label(paths),mode="placement",
                   evidence="reported",GBps=float(rate))
    for line,text in data["ds-single-session.txt"]:
        if text.startswith(("#","tag ")):
            continue
        trial,g,p50,_,p99,rpc,wrs,posts,rails = text.split()
        yield dict(site="electric",line=line,trial=label(trial),mode="sdk",evidence="sdk_table",
                   GBps=float(g),p50_us=int(p50),p99_us=int(p99),rpc_table=int(rpc),rails=int(rails),
                   wr_per_batch=int(wrs),posts_per_batch=int(posts))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("electric",type=Path)
    parser.add_argument("optical",type=Path)
    args=parser.parse_args()
    rows = [*electric(sections(args.electric)), *optical(sections(args.optical))]
    check(len({(r["site"],r["trial"]) for r in rows}) == len(rows), "duplicate site/trial")
    for row in rows:
        if row["evidence"] in ("reported","paired","index") and row.get("bytes"):
            row["Mrows_s"] = row["GBps"] * 1000 / row["bytes"]
    fields = dict.fromkeys(k for r in rows for k in r)
    writer = csv.DictWriter(sys.stdout,fieldnames=fields,lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)


if __name__ == "__main__":
    main()
