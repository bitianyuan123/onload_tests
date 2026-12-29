"""Capture a diagnostic replay with independent UMMU stat windows and paired UB port counts."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from collections import Counter
from threading import Event, Thread

from bw8_ports import active, digest, parse_ubctl
from urma_topology import check

EVENTS = dict(tbu_tlb_cache_hit_rate=0x20, tbu_plb_cache_hit_rate=0x21, tcu_tptw_cache_hit_rate=0x22,
              ummu_req_rate=0x4b, tbu_ptw_latency=0x6c, tcu_cntx_cache_miss_num=0x01, tcu_pptw_req_num=0x00,
              tcu_pptw_cache_hit_rate=0x23, tbu_ptw_pack_rate=0x4c, tbu_pptw_pack_rate=0x4d,
              ummu_req_average_latency=0x6b, tbu_pptw_latency=0x6d, tbu_rab_buf_use_rate=0x8e,
              tcu_tptw_req_latency=0x68, tcu_pptw_req_latency=0x69, ummu_rsp_rate=0x4e)
FIELDS = {"nl": ("rx_ctph", "tx_ctph", "rx_ntph", "tx_ntph"), "dl": ("rx_pkt", "tx_pkt", "rx_flit", "tx_flit")}
PHASES = ("idle_before", "workload", "idle_after")
NS = 10**9


def norm(label):
    return re.sub("[^a-z0-9]+", "_", label.lower()).strip("_")


def labels(module, custom=None):
    if custom is None:
        custom = {}
        for name in FIELDS[module]:
            direction, key = name.split("_")
            custom[name] = f"ub_umoc_{key}_cnt({direction})" if module == "nl" else name
    check(set(custom) == set(FIELDS[module]), "supply all four counter labels")
    mapping = {norm(v): k for k, v in custom.items()}
    check(len(mapping) == 4 and "" not in mapping, "duplicate or empty labels")
    return mapping


def fields(text):
    for m in re.finditer(r"^\s*([A-Za-z][a-zA-Z0-9_\- \t().\[\]]{0,95}?)\s*[:=]\s*(0[xX][a-fA-F0-9]+|\d+)[ \t]*\r?$",
                         text, re.M):
        key, value = m.groups()
        yield norm(key), int(value, 16 if value.lower().startswith("0x") else 10)


def counters(text, mapping):
    values = {}
    for field, value in fields(text):
        if field in mapping:
            name = mapping[field]
            check(name not in values, "duplicate counter label " + name)
            values[name] = value
    check(len(values) == len(mapping), "missing counter labels, inspect local ubctl output with fields")
    return values


def port_options(ports, module, full, ubctl_d="controller", selected=None):
    up = active(ports)
    check(ubctl_d in ("controller", "die"), "unknown ubctl -d selector")
    if selected is not None:
        check(selected and len(selected) == len(set(selected)) and set(selected) <= set(up),
              "select distinct UP ports by chip/die/port")
        up = sorted(selected)
    targets = {}
    for identity in up:
        chip, die, port = identity.split("/")
        selector = die if ubctl_d == "die" else str(ports[identity]["ubctl_id"])
        targets[identity] = ["-c", chip, "-d", selector, "-m", module, "-p", port]
        if not full:
            targets[identity].extend(["-f", "pkt_stats"])
    check(targets, "no up UB ports")
    return targets


def events(pmus, names, sysfs=Path("/sys/bus/event_source/devices")):
    ids = pmus.split(",")
    selection = names.split(",")
    check(all(re.fullmatch(r"0|[1-9][0-9]?", idx) for idx in ids) and len(ids) == len(set(ids)), "invalid PMCGs")
    check(0 < len(selection) <= 8 and len(set(selection)) == len(selection) and set(selection) <= EVENTS.keys(),
          "unsupported or duplicate UMMU events")
    result = {}
    for idx in ids:
        pmu = "ummu_pmcg_" + idx
        for event in selection:
            path = sysfs / pmu / "events" / event
            try:
                desc = path.read_text().strip()
            except OSError:
                desc = ""
            found = re.fullmatch(r"event=(0[xX][a-fA-F0-9]+|[0-9]+)", desc)
            result[f"{pmu}/{event}/"] = int(found[1],16 if found[1].lower().startswith("0x") else 10) if found else None
    return result


def read_stat(text, expected):
    result = {}
    for line in text.splitlines():
        parts = line.split(";")
        if len(parts) < 3:
            continue
        name = parts[2].strip()
        if name not in expected:
            continue
        check(name not in result and len(parts) >= 5, "duplicate or truncated PMU record")
        value, unit, elapsed, running = (parts[k].strip() for k in (0, 1, 3, 4))
        check(not unit and re.fullmatch(r"[0-9]+(?:\.0+)?",value), "UMMU event unavailable, scaled or not counted")
        raw = int(value.split(".")[0])
        check(elapsed.isdecimal() and int(elapsed) > 0 and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?",running)
              and float(running) == 100, "incomplete or multiplexed UMMU event")
        item = dict(raw=raw, run_ns=int(elapsed), running_pct=float(running))
        if name.split("/")[1].endswith("_hit_rate"):
            check(raw <= 100, "invalid UMMU hit rate")
            item.update(hit_pct=raw or None, zero_ambiguous=raw == 0)
        result[name] = item
    check(result and result.keys() == expected.keys(), "incomplete PMCG coverage")
    return result


def stamp():
    return [time.monotonic_ns(), time.time_ns()]


def query(command):
    p = subprocess.run(command, capture_output=True, text=True, timeout=10, env=dict(os.environ, LC_ALL="C"))
    if p.returncode:
        status = "permission denied" if "denied" in (p.stdout+p.stderr).lower() else "check local version and permissions"
        raise ValueError(f"ubctl query failed, rc={p.returncode}, {status}")
    return p.stdout


def snapshot(tool, targets, mapping):
    record = {}
    for key, argv in targets.items():
        begin = stamp()
        raw = query([tool, *argv])
        end = stamp()
        record[key] = dict(begin=begin, end=end, values=counters(raw, mapping),
                           sha256=hashlib.sha256(raw.encode()).hexdigest())
    return record


def perf_window(tool, requested, seconds):
    argv = [tool, "stat", "-x", ";", "--no-scale", "-a", "-e", ",".join(requested), "--", "sleep", str(seconds)]
    t0 = stamp()
    p = subprocess.run(argv, capture_output=True, text=True, timeout=seconds+10, env=dict(os.environ, LC_ALL="C"))
    t1 = stamp()
    if p.returncode:
        reason = "permission denied" if re.search("permission|not permitted|access denied",p.stderr,re.I) else "check event support"
        raise ValueError(f"perf stat failed, rc={p.returncode}, {reason}")
    return dict(begin=t0, end=t1, values=read_stat(p.stderr, requested))


def repeat_stat(stop, data, tool, requested, seconds):
    try:
        while not stop.is_set():
            check(len(data["samples"]) < 2000, "too many PMU samples, use longer sample windows")
            data["samples"].append(perf_window(tool, requested, seconds))
    except (ValueError, OSError, subprocess.TimeoutExpired) as exc:
        data["error"] = str(exc)


def interval(first, last, name, mode):
    count = last["values"][name]
    if mode == "cumulative":
        count -= first["values"][name]
    check(count >= 0, "counter decreased, reset, wrap or wrong semantics")
    low = last["begin"][0] - first["end"][0]
    high = last["end"][0] - first["begin"][0]
    check(0 < low <= high, "nonmonotonic counters")
    return dict(count=count, min_ns=low, max_ns=high)


def coverage(doc):
    selected = sorted(doc["port_options"])
    if doc["schema"] == 1:
        return dict(scope="legacy", selected=selected)
    check(doc["schema"] == 2, "unexpected counter schema")
    ports = doc["up_ports"]
    if doc["module"] == "none":
        check(not ports and not selected, "unexpected ports without module")
        return dict(scope="none")
    expected = port_options(ports, doc["module"], doc["full_nl"], doc["ubctl_d"], selected)
    check(expected == doc["port_options"] and active(ports) == sorted(ports), "inconsistent physical port selection")
    missing = sorted(set(ports) - set(selected))
    return dict(scope="partial" if missing else "all", selected=selected, excluded=missing, ubctl_d=doc["ubctl_d"])


def port_report(doc):
    options = doc["port_options"]
    if doc["module"] == "none":
        check(not options and not any(doc["snapshots"]), "unexpected port samples")
        return {}
    snaps = doc["snapshots"]
    check(len(snaps) == 4 and options and all(s.keys() == options.keys() for s in snaps),
          "missing ports or snapshots")
    check(doc["semantics"] in ("clear", "cumulative"), "unknown counter semantics")
    result = {}
    for key in options:
        samples = [s[key] for s in snaps]
        check(all(set(x["values"]) == set(FIELDS[doc["module"]]) and x["end"][0] >= x["begin"][0]
                  and all(type(v) is int and v >= 0 for v in x["values"].values()) for x in samples),
              "bad counter sample")
        check(samples[1]["end"][0] <= doc["begin"][0] < doc["end"][0] <= samples[2]["begin"][0],
              "port window does not enclose replay")
        port = result[key] = {}
        for name in FIELDS[doc["module"]]:
            spans = [interval(a, b, name, doc["semantics"]) for a,b in zip(samples, samples[1:])]
            before, work, after = spans
            idle = (before, after)
            floor = min(s["count"]/s["max_ns"] for s in idle)
            ceiling = max(s["count"]/s["min_ns"] for s in idle)
            port[name] = dict(zip(PHASES, spans))
            port[name].update(net_min=max(0, work["count"] - math.ceil(ceiling * work["max_ns"])),
                              net_max=max(0, work["count"] - math.floor(floor * work["min_ns"])))
    return result


def posted_wrs(results):
    total = Counter()
    for r in results:
        phases = dict(timed=r["steps"], warmup=r["warmup_steps"], postflight=r["postflight_steps"],
                      bank_validation=r.get("bank_validation_steps", 0))
        check(all(type(n) is int and n >= 0 for n in phases.values()) and phases["timed"] > 0
              and type(r["wrs"]) is int and r["wrs"] == r["completed"] > 0, "invalid replay work counts")
        per_step, remainder = divmod(r["wrs"], phases["timed"])
        check(not remainder, "inconsistent work per step")
        for phase, n in phases.items():
            total[phase] += n * per_step
    return dict(total, full=sum(total.values()))


def workload(path, trial, side, begin, end):
    data = path.read_bytes()
    summary = json.loads(data)
    c = summary["config"]
    assert_issuer = side == ("A" if c["op"] == "read" else "B")
    check(summary["status"] == "local_complete" and summary["side"] == side and c["trial"] == trial
          and c["tool"] == "sparse" and c["op"] in ("read","write") and summary["issuer"] == assert_issuer
          and digest(c) == summary["shape_sha256"], "wrong replay trial, config or issuer")
    results = summary["results"]
    check(len(results) == summary["flows"] == len(c["paths"].split(",")) and
          all(r["final_verified"] and r["trial"] == trial for r in results), "missing replay checks")
    result = dict(shape_sha256=digest(c), log_sha256=hashlib.sha256(data).hexdigest(), issuer=assert_issuer,
                  op=c["op"], row_bytes=c["bytes"], flows=len(results))
    if assert_issuer:
        windows = []
        for r in results:
            check(r["backend"] == "urma" and begin[0] <= r["begin_monotonic_ns"] < r["end_monotonic_ns"] <= end[0],
                  "require a contained real URMA window")
            windows.append(dict(begin=[r["begin_monotonic_ns"], r["begin_wall_ns"]],
                                end=[r["end_monotonic_ns"], r["end_wall_ns"]]))
        result["windows"] = windows
        result["posted_wrs"] = posted_wrs(results)
    return result


def sample_report(doc, windows, skew_ms):
    if not doc["pmu"]:
        return {}
    pmu = doc["pmu"]
    requested = pmu["events"]
    samples = pmu["samples"]
    check(len(samples) > 0 and not pmu.get("error"), "missing UMMU samples")
    previous = 0
    for sample in [pmu["idle_before"], *samples, pmu["idle_after"]]:
        elapsed = sample["end"][0] - sample["begin"][0]
        check(previous <= sample["begin"][0] and elapsed > 0 and sample["values"].keys() == requested.keys()
              and all(0 < obs["run_ns"] <= elapsed + 10**6 and obs["running_pct"] == 100
                      for obs in sample["values"].values()), "invalid PMU timing or event vector")
        previous = sample["end"][0]
    remote = not doc["workload"]["issuer"]
    if remote and skew_ms is None:
        return dict(status="clock_bound_required", total=len(samples), eligible=[])
    axis = int(remote)
    margin = int(math.ceil(skew_ms * 10**6)) if remote else 0
    def aligned(item):
        start,end = item["begin"],item["end"]
        return abs((end[1]-start[1]) - (end[0]-start[0])) <= 10**6
    if remote and not all(aligned(x) for x in [doc, *windows, *samples]):
        return dict(status="clock_discontinuity", total=len(samples), eligible=[])
    lo = max(w["begin"][axis] for w in windows) + margin
    hi = min(w["end"][axis] for w in windows) - margin
    eligible = [i for i,s in enumerate(samples) if lo <= s["begin"][axis] < s["end"][axis] <= hi]
    return dict(status="contained" if eligible else "no_contained_sample", total=len(samples), eligible=eligible,
                hit_pct={ev:[samples[i]["values"][ev]["hit_pct"] for i in eligible]
                         for ev in requested if ev.split("/")[1].endswith("_hit_rate")})


def compare(a, b, skew_ms=None, links=None):
    check(a["status"] == b["status"] == "complete" and a["side"] == "A" and b["side"] == "B"
          and all(a[k] == b[k] for k in ("trial","session","module","schema"))
          and a["workload"]["issuer"] != b["workload"]["issuer"]
          and a["workload"]["shape_sha256"] == b["workload"]["shape_sha256"], "unmatched endpoint captures")
    check(skew_ms is None or (math.isfinite(skew_ms) and skew_ms >= 0), "invalid wall clock skew bound")
    issuer = a if a["workload"]["issuer"] else b
    windows = issuer["workload"]["windows"]
    check(windows and (skew_ms is None or all(abs(d["end"][1]-d["begin"][1]-(d["end"][0]-d["begin"][0])) <= 10**6
                                              for d in (a,b))), "issuer timeline missing or clock discontinuity")
    summary = dict(trial=a["trial"], session=a["session"], module=a["module"], shape_sha256=a["workload"]["shape_sha256"],
                   summary_sha256={d["side"]:d["workload"]["log_sha256"] for d in (a,b)},
                   skew_ms=skew_ms, ummu={d["side"]:sample_report(d, windows, skew_ms) for d in (a,b)})
    if "posted_wrs" in issuer["workload"]:
        summary["posted_wrs"] = issuer["workload"]["posted_wrs"]
    summary["coverage"] = {d["side"]: coverage(d) for d in (a, b)}
    left,right = port_report(a),port_report(b)
    if not left:
        check(not links, "no port pairing without samples")
        return summary
    if links is not None:
        check(left.keys() == links.keys() and set(links.values()) == right.keys() and len(left) == len(right),
              "require a complete one-to-one calibrated A-port to B-port map")
    summary["observed"] = {
        side: {key: {name: [v["net_min"], v["net_max"]] for name, v in row.items()} for key, row in data.items()}
        for side, data in (("A", left), ("B", right))}
    partial = any(x["scope"] == "partial" for x in summary["coverage"].values())
    groups = {} if partial else {"all":(list(left),list(right))}
    for src,dest in (links or {}).items():
        groups[src+"="+dest] = ([src],[dest])
    summary["counts"] = {}
    for group,(a_ports,b_ports) in groups.items():
        items = summary["counts"][group] = {}
        for name in FIELDS[a["module"]]:
            direction, suffix = name.split("_")
            peer = ("rx_" if direction == "tx" else "tx_") + suffix
            def bounds(rows, keys, field):
                return [sum(rows[k][field][label] for k in keys) for label in ("net_min","net_max")]
            x, y = bounds(left,a_ports,name), bounds(right,b_ports,peer)
            gap = max(0, x[0]-y[1], y[0]-x[1])
            items[name] = dict(A=x, B=y, gap=gap, gap_fraction=gap/max(x[1],y[1]) if max(x[1],y[1]) else None)
    return summary


def capture(a):
    check(a.trial > 0 and a.session and re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", a.session),
          "set a shared non-sensitive SESSION alias and positive trial")
    check(0.1 <= a.idle <= 30 and 50 <= a.sample_ms <= 10000, "invalid sampling window")
    check(a.work[:1] == ["--"] and len(a.work) > 1, "provide -- followed by the replay command")
    check(not a.full_nl or a.module == "nl", "full NL requires --module nl")
    check(a.module != "none" or (a.labels is None and a.ports is None and a.ubctl_d is None),
          "labels, ports and -d selectors require a port module")
    check(a.module != "none" or not a.no_perf, "no counters selected")
    check(not a.run or not a.inventory, "offline inventory only allowed for a preview")
    check(a.module == "none" or (a.semantics and (not a.run or a.exclusive_counters)),
          "declare --semantics, and confirm exclusive read authority with --exclusive-counters before running")
    collect = not a.no_perf
    pmu = events(a.pmus, a.events) if collect else {}
    ports, targets, layout = {}, {}, {}
    if a.module != "none":
        ports = parse_ubctl(a.inventory.read_text() if a.inventory else query([a.ubctl,"ls"]))
        targets = port_options(ports, a.module, a.full_nl, a.ubctl_d or "controller", a.ports)
        layout = labels(a.module, json.loads(a.labels.read_text()) if a.labels else None)
    data = dict(schema=2, trial=a.trial, side=a.side, session=a.session, module=a.module, semantics=a.semantics,
                up_ports={k:ports[k] for k in active(ports)}, ubctl_d=a.ubctl_d or "controller", full_nl=a.full_nl,
                port_options=targets, labels=layout, sample_ms=a.sample_ms, idle_seconds=a.idle,
                pmu={"events":pmu,"samples":[]} if collect else {}, snapshots=[],
                command_sha256=digest(a.work[1:]), status="preview")
    data["coverage"] = coverage(data)
    if not a.run:
        print(json.dumps(data, separators=(",",":")))
        return
    check(a.raw_root and a.out, "set RAW or --raw-root and --out")
    folder = a.raw_root / f"t{a.trial}-{a.side}"
    check(not folder.exists(), "use a new trial")
    def read_ports():
        data["snapshots"].append(snapshot(a.ubctl,targets,layout))
    def baseline(phase):
        if collect:
            data["pmu"][phase] = perf_window(a.perf,pmu,a.idle)
        else:
            time.sleep(a.idle)
    with a.out.open("x") as dest:
        data["status"] = "failed"
        try:
            check(all(code == EVENTS[event.split("/")[1]] for event,code in pmu.items()),
                  "missing or different sysfs UMMU event ID, check release and --pmus or use --no-perf")
            read_ports()
            baseline("idle_before")
            read_ports()
            stop = Event()
            if collect:
                sampler = Thread(target=repeat_stat,args=(stop,data["pmu"],a.perf,pmu,a.sample_ms/1000))
                sampler.start()
            try:
                data["begin"] = stamp()
                data["returncode"] = subprocess.run(a.work[1:]).returncode
                data["end"] = stamp()
            finally:
                stop.set()
                if collect:
                    sampler.join()
            read_ports()
            baseline("idle_after")
            read_ports()
            if targets:
                check(parse_ubctl(query([a.ubctl,"ls"])) == ports, "port inventory changed during replay")
            data["ports"] = port_report(data)
            check(data["returncode"] == 0, "replay failed")
            data["workload"] = workload(folder/"summary.json",a.trial,a.side,data["begin"],data["end"])
            check(not data["pmu"].get("error") and (not collect or data["pmu"]["samples"]), "PMU sampler failed")
            if collect:
                sample_report(data, data["workload"].get("windows",[]), None)
            data["status"] = "complete"
        except (ValueError, OSError, subprocess.TimeoutExpired, KeyError, TypeError) as exc:
            data["error"] = str(exc) if isinstance(exc,ValueError) else type(exc).__name__
            raise
        finally:
            print(json.dumps(data,separators=(",",":"),allow_nan=False),file=dest)
    print(json.dumps(dict(status=data["status"], trial=a.trial, shape_sha256=data["workload"]["shape_sha256"],
                          snapshots=len(data["snapshots"]), pmu_windows=len(data["pmu"].get("samples",[])))))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command",required=True)
    p = commands.add_parser("capture",allow_abbrev=False)
    p.add_argument("--trial",type=int,required=True)
    p.add_argument("--session",default=os.getenv("SESSION"))
    p.add_argument("--side",choices=("A","B"),required=True)
    p.add_argument("--module",choices=("nl","dl","none"),default="nl")
    p.add_argument("--semantics",choices=("clear","cumulative"))
    p.add_argument("--full-nl",action="store_true",help="use ubctl -m nl without restricting to -f pkt_stats")
    p.add_argument("--labels",type=Path,help="local four-field label mapping for this release")
    p.add_argument("--ubctl",default="ubctl")
    p.add_argument("--ubctl-d", choices=("controller","die"),
                   help="local ubctl -d semantics, default controller. Calibrate separately, never retry read-clear queries")
    p.add_argument("--ports", type=lambda s:s.split(","),
                   help="explicit chip/die/port list, e.g. 0/1/4,0/1/5. Partial coverage disables all-port totals")
    p.add_argument("--inventory",type=Path,help="saved ubctl ls for preview")
    p.add_argument("--perf",default="perf")
    p.add_argument("--pmus",default="0,1")
    p.add_argument("--events",default="tbu_tlb_cache_hit_rate")
    p.add_argument("--no-perf",action="store_true")
    p.add_argument("--sample-ms",type=int,default=200)
    p.add_argument("--idle",type=float,default=1)
    p.add_argument("--out",type=Path)
    p.add_argument("--raw-root",type=Path,default=os.getenv("RAW"))
    p.add_argument("--run",action="store_true")
    p.add_argument("--exclusive-counters",action="store_true")
    p.add_argument("work",nargs=argparse.REMAINDER)
    p = commands.add_parser("fields")
    p.add_argument("input",type=Path)
    p = commands.add_parser("pair")
    p.add_argument("A",type=Path)
    p.add_argument("B",type=Path)
    p.add_argument("--skew-ms",type=float,help="verified bound on relative wall clock offset in ms")
    p.add_argument("--links",type=Path,help="calibrated A port key to B port key mapping")
    args = parser.parse_args(argv)
    if args.command == "capture":
        capture(args)
    elif args.command == "fields":
        keys = Counter(k for k,_ in fields(args.input.read_text()) if re.search(r"umoc|pkt|packet|flit", k))
        check(keys, "no complete numeric packet or flit field found")
        print(json.dumps(keys,sort_keys=True))
    else:
        result = compare(json.loads(args.A.read_text()),json.loads(args.B.read_text()),args.skew_ms,
                         json.loads(args.links.read_text()) if args.links else None)
        print(json.dumps(result, separators=(",",":"),allow_nan=False))


if __name__ == "__main__":
    os.umask(0o077)
    try:
        main()
    except (ValueError,OSError,subprocess.TimeoutExpired, KeyError, TypeError) as error:
        sys.exit(str(error))
