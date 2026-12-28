"""Recompute BW5 counters from the original text archive. Never execute embedded scripts."""
import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
import re
import sys


DIGEST = "8cf3b0b09e9c350af7edf54c399cda5971fa45c9541af8d1a5d7fe3a2fe36c39"
ROW = 584


def require(condition, message):
    if not condition:
        raise ValueError(message)


def same(a, b, tol=1e-8):
    require(math.isclose(a, b, abs_tol=tol, rel_tol=1e-10), f"counter mismatch {a} vs {b}")


def read_archive(path):
    text = path.read_text(encoding="utf-8")
    blocks = {}
    headers = list(re.finditer(r"^=== \./([^\n]+) ===$", text, re.M))
    for h, following in zip(headers, headers[1:]):
        filename = h[1]
        require(filename not in blocks, "duplicate archive section")
        start = text.count("\n", 0, h.start()) + 1
        blocks[filename] = start, text[h.end():following.start()].strip()
    return blocks, hashlib.sha256(text.encode()).hexdigest()


def ds_row(name, line, d):
    c, t, w, st = d["config"], d["totals"], d["workload"], d["client_settings"]
    clocks = d["clock"] if isinstance(d["clock"], list) else [d["clock"]]
    peaks = d["lifetime_peaks"] if isinstance(d["lifetime_peaks"], list) else [d["lifetime_peaks"]]
    procs = len(clocks)
    active = d["elapsed_ns"]
    series = d["series_ns"]
    timed = max(x["end_monotonic_ns"] for x in clocks) - min(x["begin_monotonic_ns"] for x in clocks)
    calls = t["batches"]
    batches = procs * c["windows"] * c["burst"]
    wrs = batches * c["requests"] * c["rows"]
    size = wrs * ROW
    require(d["status"] == "pass" and c["verify_compact"] and c["transport"] == "read"
            and c["layout"] == "interleaved" and c["pattern"] == "scatter" and c["schedule"] == "batches"
            and c["chain"] == 32 and c["windows"] == 8 and not c["gap"], name)
    require(len(peaks) == procs and 0 < active <= series <= timed and len(w["sdk_process_ns"]) == procs + 1
            and sum(w["sdk_process_ns"]) == active and w["sdk_process_ns"][0] == 0, "invalid clock or overlap")
    require(calls == batches * math.ceil(c["requests"] * c["rows"] / c["plan_rows"])
            and calls == t["compact_plan_batches"] == t["event_mode_3_batches"]
            and t.get("rpc_calls", 0) == t.get("read_rpc_calls", 0) == (calls if c["mode"] == "worker" else 0)
            and not t.get("binds") and not t.get("refreshes"), "unexpected path or split")
    require(size == t["bytes"] == w["logical_bytes"] == w["batch_unique_bytes"] == w["transfer_bytes"]
            and wrs == t["wrs"] == t["completed"] == t["intervals"] == t["dst_sges"] == 32 * t["posts"],
            "unexpected payload or chain")
    rails = [t.get(f"rail_{i}_bytes", 0) for i in range(4)]
    require(sum(rails) == size and not any(rails[2:]) and {p["rails"] for p in peaks} == {sum(v > 0 for v in rails)},
            "inconsistent logical rails")
    for actual, expected in ((d["GBps"], size/active), (w["useful_GBps"], size/active),
                             (d["series_GBps"], size/series), (w["useful_series_GBps"], size/series),
                             (d["million_wrs_per_second"], wrs*1000/active),
                             (d["duty_cycle"], active/series), (w["all_process_fraction"], w["sdk_process_ns"][-1]/active)):
        same(actual, expected)
    fair = t.get("fair_batches", 0)
    require(fair == st["FAIR_SHARE"] * calls and t.get("early_credit_posts", 0) == st["EARLY_CREDIT"] * t["posts"],
            "treatment counters differ from policy")
    return dict(line=line, run=name, processes=procs, windows=c["windows"], requests=c["requests"], rows=c["rows"],
                burst=c["burst"], py=c["submitters"], cycle=c["cycle_windows"], budget=st["WR_BUDGET"],
                fair=st["FAIR_SHARE"], early=st["EARLY_CREDIT"], calls=calls, logical_batches=batches,
                rpc=t.get("read_rpc_calls", 0), rail0_B=rails[0], rail1_B=rails[1], peak_wr=max(p["peak_outstanding_wrs"] for p in peaks),
                active_ms=active/1e6, series_ms=series/1e6, timed_ms=timed/1e6, active_GBs=size/active,
                series_GBs=size/series, timed_GBs=size/timed, MWR_s=wrs*1000/active, all_busy=w["all_process_fraction"],
                p50_us=d["call_ns"]["p50"]/1000, p99_us=d["call_ns"]["p99"]/1000,
                batch_p99_us=d["batch_ns"]["p99"]/1000, window_p99_us=w["window_ns"]["p99"]/1000,
                queue_us=t.get("queue_wait_ns", 0)/calls/1000, read_us=t["read_ns"]/calls/1000,
                post_us=t["post_ns"]/calls/1000, wait_us=t["wait_ns"]/calls/1000,
                post_us_per_success=t["post_ns"]/t["posts"]/1000, stalls_per_post=t.get("credit_stalls", 0)/t["posts"],
                fair_limited=t.get("fair_limited_batches", 0), fair_depth=t["fair_depth_sum"]/fair if fair else None,
                D_timed_cores=sum(x["timed_series_cpu_ns"] for x in clocks)/timed)


def ds_results(blocks):
    rows, traces = [], {}
    for filename, (line, block) in blocks.items():
        match = re.fullmatch(r"ds/([a-z0-9-]+)-compact\.json", filename)
        if not match:
            continue
        d = json.loads(block)
        row = ds_row(match[1], line, d)
        shape = tuple(row[k] for k in ("processes", "requests", "rows", "burst", "cycle"))
        require(traces.setdefault(shape, d["trace_sha256"]) == d["trace_sha256"], "changed input")
        rows.append(row)
    require(len(rows) == 28 and len(traces) == 4, "missing DS runs")
    _, logs = blocks["ds/raw-logs.txt"]
    base = blocks["ds/base-matrix.log"][1]
    require(base in logs, "base matrix copies disagree")
    matched = 0
    for r in rows:
        if r["run"].startswith(("pt", "sw-abba")):
            continue
        fields = (r["active_GBs"], r["series_GBs"], r["active_GBs"], r["p50_us"], r["p99_us"], r["all_busy"])
        suffix = "status=pass useful_GBps=%.3f series=%.3f GBps=%.3f call_p50_us=%.0f call_p99_us=%.0f apf=%s" % fields
        require(logs.count(r["run"].split("-")[-1] + ".json " + suffix) == 1, "missing rounded counterpart")
        matched += 1
    require(matched == 18, "DS counterpart count")
    return rows


def sparse_row(row, c, r):
    p = r["perftest"]  # The archive used this name even for its first sparse stream.
    agg = r["aggregate"]
    require(all(p[k] == v for k, v in r["sparse"].items()), "sparse copies disagree")
    require(p["verified"] is True and p["backend"] == "urma" and p["trial"] == c["trial"]
            and p["op"] == c["op"] and p["row_bytes"] == c["bytes"], "probe mismatch")
    streams = len(c["paths"].split(","))
    require(streams == agg["streams"], "missing streams")
    n = c["steps"] * c["burst"]
    per = 4224 if c["gap"] else math.ceil(c["rows"]/c["group"])
    wrs = per*n
    useful = c["rows"] * c["bytes"] * n
    wire = useful + (3968*ROW*n if c["gap"] else 0)
    require(wrs == p["wrs"] == p["completed"] == p["cqes"] == sum(p["lane_wrs"])
            and p["posts"] == n * math.ceil(per/c["chain"]) == sum(p["lane_posts"])
            and p["bytes"] == wire and p["useful_bytes"] == useful, "WR or byte counts")
    active, series = p["active_ns"], p["series_ns"]
    require(0 < active <= series == p["end_monotonic_ns"] - p["begin_monotonic_ns"] <= p["verified_series_ns"]
            and p["all_lanes_ns"] <= active and 0 <= p["empty_polls"] < p["polls"], "probe clocks")
    for key, expected in (("GBps", wire/active), ("useful_GBps", useful/active),
                          ("series_GBps", wire/series), ("million_wrs_per_second", wrs*1000/active)):
        same(p[key], expected, 0.00000051)
    same(agg["million_wrs_per_second"] * useful / (1000*wrs), agg["useful_GBps"])
    same(agg["useful_GBps"] * agg["duty"], agg["series_GBps"])
    if streams == 1:
        same(agg["series_GBps"], useful/series)
        same(agg["duty"], active/series)
    if c["provider_perf"]:
        entries = p["provider"]["records"]
        for line in r["provider_perf"]:
            key, count, avg, *_ = line.split("|")
            require(entries[key.strip()]["samples"] == int(count) and entries[key.strip()]["avg_ns"] == int(avg),
                    "provider report differs")
        require(entries["UB_POLL_JFC"]["samples"] == p["polls"] + c["steps"] * c["jettys"]
                and entries["UB_JETTY_POST_SEND"]["samples"] == p["posts"], "provider coverage")
    row.update(active_GBs=agg["useful_GBps"], MWR_s=agg["million_wrs_per_second"],
               series_GBs=agg["series_GBps"], duty=agg["duty"], all_busy=agg["all_active_fraction"],
               all_wall=agg["duty"]*agg["all_active_fraction"], first_wire_GBs=wire/active, first_MWR_s=wrs*1000/active,
               first_p50_us=p["p50_ns"]/1000, first_p99_us=p["p99_ns"]/1000, first_cpu_ns_wr=p["issuer_cpu_ns"]/wrs,
               first_empty=p["empty_polls"]/p["polls"], first_all_lanes=p["all_lanes_ns"]/active,
               first_dispatch_fraction=p["dispatch_ns"]/active, first_prepare_ms=p["prepare_ns"]/1e6,
               first_active_ms=active/1e6, first_verify_ms=p["verify_ns"]/1e6, first_sync_ms=p["sync_ns"]/1e6)
    if c["trace"]:
        for key in ("post", "poll", "reap"):
            row[f"first_{key}_ns_wr"] = p[key+"_ns"]/wrs


def native_results(blocks):
    start, raw = blocks["native/native-raw-tables.txt"]
    header, data = blocks["native/native-results.json"]
    records = json.loads(data)
    by_trial = {}
    for r in records:
        trial = r["config"]["trial"]
        pair = by_trial.setdefault(trial, {})
        require(r["trial"] == f'{trial}-{r["side"]}' and r["status"] == "local_complete"
                and r["issuer"] == (r["side"] == ("A" if r["config"]["op"] == "read" else "B"))
                and r["issuer"] not in pair, "invalid endpoint")
        pair[r["issuer"]] = r
    require(len(records) == 56 and len(by_trial) == 52 and
            {i for i, pair in by_trial.items() if len(pair) == 2} == {1005, 1008, 1010, 1101}, "missing endpoint")
    rows = []
    for trial, pair in sorted(by_trial.items()):
        c = next(iter(pair.values()))["config"]
        require(all(r["config"] == c for r in pair.values()), "endpoint configs disagree")
        require(c["op"] in {"read", "write"} and c["tool"] in {"perftest", "sparse"} and
                set(c["paths"].split(",")) <= {"p0", "p1"}, "unexpected path")
        row = dict(trial=trial, line=header+1, evidence="pair" if len(pair) == 2 else "issuer" if True in pair else "peer",
                   op=c["op"], tool=c["tool"], paths=c["paths"].replace(",", "+"), jettys=c["jettys"],
                   bytes=c["bytes"], chain=c["chain"], jfs=c["jfs"], jfc=c["jfc"], Q=c["cq_mod"],
                   lock_free=int(c["lock_free"]))
        for key in ("iterations", "depth", "poll", "steps", "rows", "requests", "burst", "reuse", "group",
                    "gap", "split", "trace", "provider_perf"):
            if key in c:
                row[key] = int(c[key])
        if False in pair and c["tool"] == "sparse":
            peer = pair[False]["perftest"]
            require(peer["verified"] is True and peer["steps"] == c["steps"] and peer["trial"] == trial and
                    peer["role"] == ("source" if c["op"] == "read" else "destination"), "peer result")
        if True in pair:
            r = pair[True]
            if c["tool"] == "perftest":
                p = r["perftest"]
                gb = p["raw_MB_label"] * (1 << 20) / 1e9
                same(p["GBps"], gb)
                same(gb, p["Mpps"] * c["bytes"] / 1000, 0.000006 + c["bytes"] * 0.00000051 / 1000)
                require(p["reported_iterations"] == c["iterations"]*c["jettys"]
                        and p["chain"] == c["chain"] and p["row_bytes"] == c["bytes"], "perftest geometry")
                row.update(active_GBs=gb, MWR_s=p["Mpps"])
            else:
                sparse_row(row, c, r)
        rows.append(row)

    for num, text in enumerate(raw.splitlines(), start+1):
        match = re.match(r"t(\d+)(?:-[AB])? ", text)
        if not match or "issuer=False" in text:
            continue
        trial = int(match[1])
        fields = dict(re.findall(r"(\S+)=([^ ]+)", text))
        if fields.get("chain") == "1":
            rows.append(dict(trial=trial, line=num, evidence="table", op="read", tool="perftest",
                             chain=1, bytes=int(fields["bytes"]), active_GBs=float(fields["GBps"]), MWR_s=float(fields["Mpps"])))
            continue
        row = next(x for x in rows if x["trial"] == trial)
        row["table_line"] = num
        rate = float(fields.get("Mpps", fields.get("Mwrs")))
        value = float(fields.get("useful_GBps", fields["GBps"]))
        if row["evidence"] == "peer":
            row.update(evidence="peer+table", MWR_s=rate, active_GBs=value)
            if row["tool"] == "sparse":
                require(int(fields["completed"]) == int(fields["wrs"]) == int(fields["cqes"]), "table CQEs")
                row.update(first_p50_us=float(fields["p50_us"]), first_p99_us=float(fields["p99_us"]),
                           first_cpu_ns_wr=float(fields["cpu_ns/wr"]), first_empty=int(fields["empty"])/int(fields["polls"]),
                           series_GBs=float(fields["series_GBps"]))
        else:
            same(row["active_GBs"], value, .00501)
            same(row["MWR_s"], rate, .00501)
    require(len(rows) == 61, "unexpected trial table")
    return sorted(rows, key=lambda x: (x["trial"], x["chain"]))


def render(rows, destination):
    fields = list(dict.fromkeys(k for row in rows for k in row))
    out = csv.DictWriter(destination, fields, lineterminator="\n")
    out.writeheader()
    for row in rows:
        out.writerow({k: f"{v:.6f}" if isinstance(v, float) else v for k, v in row.items()})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--table", choices=("ds", "native"), default="ds")
    args = parser.parse_args()
    blocks, digest = read_archive(args.archive)
    ds = ds_results(blocks)
    native = native_results(blocks)
    require(digest == DIGEST, "archive changed since evidence review")
    render(ds if args.table == "ds" else native, sys.stdout)


if __name__ == "__main__":
    main()
