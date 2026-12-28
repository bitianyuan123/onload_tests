"""Cross-check the BW4 text archive. Parse only its numeric result files, never execute embedded code."""
import argparse
import csv
import hashlib
import json
import math
import re
import sys
from pathlib import Path


DIGEST = "b7befd4ecd43fcd9ff84830a2cf3fc2b80530f6bec61d3379d26c62acb076772"
ROW = 584
PAIRS = ("client-large", "worker-large", "client-small", "worker-small", "p8")
GAPS = ("g0-p0", "g584-p10", "g584-p25", "g584-p50", "g1168-p50")
ORDERS = {k: [k + "-" + tag for tag in ("a1", "b1", "b2", "a2")] for k in PAIRS}
ORDERS["gap-matrix"] = ["gap-lg-" + tag for tag in GAPS]
CONTROLS = {"gap-p4096-g0", "gap-p4096-g584p50"}


def check(ok, message):
    if not ok:
        raise ValueError(message)


def parse(path):
    text = path.read_text(encoding="utf-8")
    markers = list(re.finditer(r"(?m)^=== \./([^\n]+?) ===$", text))
    compact, summary, lines = {}, {}, {}
    for i, marker in enumerate(markers):
        match = re.fullmatch(r"results/bw4-([\w-]+)-(compact\.json|summary\.jsonl)", marker[1])
        if not match:
            continue
        name, kind = match.groups()
        stop = markers[i + 1].start() if i + 1 < len(markers) else len(text)
        block = text[marker.end():stop].strip()
        data = compact if kind == "compact.json" else summary
        check(name not in data, "duplicate archived result")
        data[name] = json.loads(block) if data is compact else [json.loads(line) for line in block.splitlines()]
        lines[name] = text.count("\n", 0, marker.start()) + 1
    check(set(compact) == {name for group in ORDERS.values() for name in group} | CONTROLS, "wrong arms")
    check(summary.keys() == ORDERS.keys(), "wrong groups")
    return compact, summary, lines


def clocks(r):
    c = r["clock"]
    times = c if isinstance(c, list) else [c]
    start = min(v["begin_monotonic_ns"] for v in times)
    wall = max(v["end_monotonic_ns"] for v in times) - start
    return start, wall, sum(v["timed_series_cpu_ns"] for v in times)


def check_group(group, compact, records):
    names = ORDERS[group]
    check(len(records) == len(names), "missing trial")
    check(len({compact[n]["trace_sha256"] for n in names}) == 1, "different traces")
    check(names == sorted(names, key=lambda n: clocks(compact[n])[0]), "unexpected measured order")
    for idx, (name, trial) in enumerate(zip(names, records)):
        r = compact[name]
        check(trial["trial"] == idx, "unexpected summary order")
        for key in r.keys() & trial.keys():
            check(r[key] == trial[key], f"{name}: differing {key}")
        check(trial["payload_bytes"] == r["totals"]["bytes"], "different transport bytes")
        _, wall, cpu = clocks(r)
        check(trial["timed_series_ns"] == wall and trial["timed_series_cpu_cores"] == cpu / wall,
              "timed clocks mismatch")
        check(trial["timed_series_useful_GBps"] == r["workload"]["batch_unique_bytes"] / wall,
              "bad timed bandwidth")
        for key in ("posts", "wrs", "batches", "bytes", "rpc_calls", "credit_stalls"):
            check(trial["per_batch"][key] * trial["logical_batches"] == r["totals"].get(key, 0),
                  "bad per-batch counter " + key)


def audit(name, line, r, trial):
    cfg, stats, work = r["config"], r["totals"], r["workload"]
    p = r.get("processes", 1)
    calls = stats["batches"]
    batches = p * cfg["windows"] * cfg["burst"]
    rows = batches * cfg["requests"] * cfg["rows"]
    per_call, rem = divmod(rows, calls)
    elapsed, series = r["elapsed_ns"], r["series_ns"]
    start, wall, cpu = clocks(r)
    check(0 < elapsed <= series <= wall and start > 0, "invalid clock")
    check(r["status"] == "pass" and cfg["pattern"] == "scatter" and cfg["layout"] == "interleaved",
          "unexpected replay")
    check(not rem and per_call == cfg["requests"] * cfg["rows"] // (4 if p == 8 else 1), "wrong plan split")
    check(cfg["mode"] == ("client" if name.startswith("client-") else "worker"), "wrong issuer")
    check(cfg["transport"] == "read" and cfg["verify_compact"] and cfg["chain"] == 32, "different route")
    check(stats.get("rpc_calls", 0) == (calls if cfg["mode"] == "worker" else 0), "wrong READ RPCs")
    check(not stats.get("binds") and not stats.get("refreshes"), "unexpected rebind")
    useful = rows * ROW
    check(useful == work["logical_bytes"] == work["batch_unique_bytes"] == work["unique_bytes"], "not unique")
    # Count two distance-2 pairs per page, excluding the pairs crossing the 64-row boundary.
    holes = 3968 if cfg["pages"] == 2048 and per_call == 8192 else 0
    saved = min(holes, per_call * cfg["extra_pct"] // 100) if cfg["gap"] else 0
    check(work["gap1"] == holes * calls and not work["gap2"], "unexpected scatter geometry")
    check(work["saved_intervals"] == saved * calls and work["extra_bytes"] == saved * calls * ROW,
          "bad amplification")
    wire = useful + work["extra_bytes"]
    check(wire == stats["bytes"] == work["transfer_bytes"] == 2 * stats["rail_0_bytes"]
          == 2 * stats["rail_1_bytes"], "incorrect rail totals")
    check(stats["intervals"] == rows - saved * calls and stats["intervals"] <= stats["wrs"]
          == stats["completed"] <= stats["posts"] * cfg["chain"], "bad completion counts")
    check(sum(work["sdk_process_ns"]) == elapsed and work["sdk_process_ns"][-1] / elapsed ==
          work["all_process_fraction"], "wrong SDK concurrency")
    for actual, expected in (
        (r["GBps"], wire / elapsed), (r["series_GBps"], wire / series),
        (work["useful_GBps"], useful / elapsed), (work["useful_series_GBps"], useful / series),
        (r["million_wrs_per_second"], stats["wrs"] * 1000 / elapsed),
        (r["duty_cycle"], elapsed / series),
    ):
        check(math.isclose(actual, expected, rel_tol=1e-12), "rate mismatch")
    settings = r["client_settings"]
    peaks = r["lifetime_peaks"] if p > 1 else [r["lifetime_peaks"]]
    check(len(peaks) == p and all(v["rails"] == 2 and v["peak_inflight"] == v["jetty_limit"] == 1
          and v["peak_depth"] == 8 and v["peak_outstanding_wrs"] == min(per_call, 512) for v in peaks),
          "wrong queue shape")
    check(settings["WR_BUDGET"] == 512 and not r["ports"], "changed physical evidence")
    plan = "".join(str(settings[k]) for k in ("RADIX_SORT", "DENSE_PLAN", "SPAN_VIEW"))
    sdk = trial["summed_sdk_ns"] if trial else {}
    return dict(
        arm=name, line=line, issuer=cfg["mode"], processes=p, windows=cfg["windows"], rows=cfg["rows"],
        requests=cfg["requests"], pages=cfg["pages"], burst=cfg["burst"], policy=plan, gap=cfg["gap"],
        pct=cfg["extra_pct"], calls=calls, rpc=stats.get("rpc_calls", 0), useful_B=useful, transfer_B=wire,
        rail0_B=stats["rail_0_bytes"], rail1_B=stats["rail_1_bytes"], intervals=stats["intervals"],
        wrs=stats["wrs"], posts=stats["posts"], credit_stalls=stats.get("credit_stalls", 0),
        credit_stalls_per_post=stats.get("credit_stalls", 0) / stats["posts"],
        active_ns=elapsed, series_ns=series, wall_ns=wall, duty=elapsed / series, MWR_s=stats["wrs"]*1000/elapsed,
        useful_GB_s=useful/elapsed, transfer_GB_s=wire/elapsed, series_useful_GB_s=useful/series,
        wall_useful_GB_s=useful/wall, all_process_fraction=work["all_process_fraction"],
        D_active_cores=r["process_cpu_ns"]/elapsed, D_wall_cores=cpu/wall,
        call_p50_us=r["call_ns"]["p50"]/1000, call_p99_us=r["call_ns"]["p99"]/1000,
        batch_p99_us=r["batch_ns"]["p99"]/1000, post_us_per_post=stats["post_ns"]/stats["posts"]/1000,
        queue_waits=stats.get("queue_waits", 0), queue_mean_us=stats.get("queue_wait_ns", 0)/calls/1000,
        **{k+"_mean_us": stats[k+"_ns"]/calls/1000 for k in ("read", "post", "wait")},
        **{k+"_mean_us": sdk["read_index_"+k+"_ns"]/calls/1000 if trial else ""
           for k in ("plan", "reserve", "native", "result")},
        prepare_us_per_call=trial["summed_prepare_ns"]/calls/1000 if trial else "",
        verify_release_us_per_call=trial["summed_verify_release_ns"]/calls/1000 if trial else "")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    compact, summary, lines = parse(args.archive)
    trials = {}
    for group, records in summary.items():
        check_group(group, compact, records)
        trials.update(zip(ORDERS[group], records))
    rows = [audit(n, lines[n], d, trials.get(n)) for n, d in sorted(compact.items(), key=lambda x: clocks(x[1])[0])]
    digest = hashlib.sha256(json.dumps([compact, summary], sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    check(digest == DIGEST, "unexpected result set, not the reviewed BW4 archive")
    writer = csv.DictWriter(sys.stdout, fieldnames=rows[0].keys(), lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow({k: f"{v:.6f}" if isinstance(v, float) else v for k, v in row.items()})


if __name__ == "__main__":
    main()
