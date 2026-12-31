"""Validate a BW28 notification diagnostic. Keep one issuer process per log."""

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import re


def check(value, reason):
    if not value:
        raise ValueError(reason)


def lane_audit(doc, notify, ticket):
    if doc.get("schema") == "bw20-linear-656":
        from bw20_linear import Shape, audit
        audit(doc, Shape(**doc["shape"]))
        cfg = doc["settings"]
        check(cfg.get("LANE_STATS") == cfg.get("OWNER_RETIRE") == 1 and cfg.get("LANE_NOTIFY") == notify
              and cfg.get("LANE_TICKET") == ticket, "wrong SDK lane configuration")
        s = Counter()
        for row in doc["samples"]:
            s.update(row["sdk"])
        check(s["read_index_async_calls"] == s["read_index_lane_retire_jobs"], "wrong SDK retirement count")
    else:
        s = doc.get("lane", doc.get("sdk", doc))
    keys = ("jobs", "retire_jobs", "notify_jobs", "ticket_jobs", "ticket_wakes", "wakes")
    lane = {k: s.get("read_index_lane_" + k) for k in keys}
    check(all(type(v) is int and v >= 0 for v in lane.values()), "missing or invalid lane counters")
    jobs = lane["jobs"]
    check(jobs == 2 * lane["retire_jobs"] and jobs > 0, "requires native reads and owner retirement")
    check(lane["ticket_jobs"] == ticket * jobs and lane["notify_jobs"] == notify * jobs,
          "requested lane policy did not run")
    check(lane["wakes"] <= jobs and lane["ticket_wakes"] <= lane["ticket_jobs"], "invalid wake counters")
    return lane


def parse(line, tag):
    pairs = re.findall(r"\b([a-z_]+)=(-?\d+)\b", line.partition(tag)[2])
    result = {k: int(v) for k, v in pairs}
    check(len(pairs) == len(result), "duplicate diagnostic field")
    return result


def issuer_audit(lines, rails, shards, idle_us, join=None):
    expected = {(r, q) for r in range(rails) for q in range(shards)}
    counters = ("thread_cpu_ns", "cqes", "rests", "idle_rests", "idle_ns", "futex_waits",
                "futex_timeouts", "futex_again", "idle_timeouts")
    config, series, ranks = {}, defaultdict(list), []
    for line in lines:
        check("[URMA_POLL_ERROR]" not in line, "poll error")
        if "[URMA_POLL_CONFIG]" in line:
            c = parse(line, "[URMA_POLL_CONFIG]")
            pair = (c["rail"], c["shard"])
            check(pair not in config and c["shards"] == shards and c["pin_ok"] == c["stats"] == 1
                  and c["cpu"] >= 0 and c["spin"] == 2 and c["idle_us"] == idle_us, "poll settings mismatch")
            config[pair] = c
        if "[URMA_POLL_PARK]" in line:
            r = parse(line, "[URMA_POLL_PARK]")
            check(r["poll_errors"] == 0, "polling errors recorded")
            series[r["rail"], r["shard"]].append(r)
        if join is not None and "[URMA_NATIVE_READ_TEAM_POOL]" in line:
            t = parse(line, "[URMA_NATIVE_READ_TEAM_POOL]")
            check(t["team_join"] == join, "team policy mismatch")
            ranks.append(t)
    check(config.keys() == series.keys() == expected, "missing/unexpected pollers")
    check(len({c["pid"] for c in config.values()}) == 1 and len({c["cpu"] for c in config.values()}) == len(config),
          "mixed processes or overlapping poller CPUs")
    if join is not None:
        check(ranks and any(t["dedicated"] > 0 for t in ranks), "dedicated issuer group never used")
    report = []
    for pair in sorted(series):
        rows = series[pair]
        check(len(rows) >= 2 and rows[0]["tid"] > 0, "need two snapshots per poller")
        for row in rows:
            check(row["tid"] == rows[0]["tid"] and row["pid"] == config[pair]["pid"] and row["pid"] > 0,
                  "mixed poller identities")
        for a, b in zip(rows, rows[1:]):
            d = {k: b[k] - a[k] for k in counters}
            check(b["stamp_ns"] > a["stamp_ns"] and min(d.values()) >= 0, "timestamp or counters reset")
            check(d["idle_timeouts"] <= d["idle_rests"] <= d["rests"]
                  and d["idle_timeouts"] <= d["futex_timeouts"]
                  and d["futex_timeouts"] + d["futex_again"] <= d["futex_waits"] <= d["rests"],
                  "inconsistent futex accounting")
        first, last = rows[0], rows[-1]
        total = {k: last[k] - first[k] for k in counters}
        report.append(dict(rail=pair[0], shard=pair[1], tid=first["tid"], cpu=config[pair]["cpu"],
                           begin_ns=first["stamp_ns"], end_ns=last["stamp_ns"], **total))
    check(sum(r["cqes"] for r in report) > 0 and sum(r["idle_rests"] for r in report) > 0,
          "need active READ and idle periods")
    return dict(pollers=report, max_team_sample=max(ranks, key=lambda t: t["calls"], default=None))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--lane-json", type=Path)
    p.add_argument("--notify", type=int, choices=(0, 1))
    p.add_argument("--ticket", type=int, choices=(0, 1))
    p.add_argument("--issuer-log", type=Path)
    p.add_argument("--rails", type=int, choices=range(1, 5))
    p.add_argument("--shards", type=int, choices=range(1, 9))
    p.add_argument("--idle-us", type=int)
    p.add_argument("--join", type=int, choices=(0, 1))
    a = p.parse_args()
    result = {}
    if a.lane_json:
        check(a.notify is not None and a.ticket is not None, "specify --notify and --ticket")
        result["lane"] = lane_audit(json.loads(a.lane_json.read_text()), a.notify, a.ticket)
    if a.issuer_log:
        check(a.rails and a.shards and a.idle_us is not None and 0 <= a.idle_us <= 1000,
              "specify --rails, --shards and --idle-us")
        with a.issuer_log.open() as lines:
            result.update(issuer_audit(lines, a.rails, a.shards, a.idle_us, a.join))
    check(result, "supply --lane-json and/or --issuer-log")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
