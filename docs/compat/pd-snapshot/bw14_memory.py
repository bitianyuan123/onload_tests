"""Attribute independent UMMU/CPU samples to a matched raw or indexed READ replay."""
import argparse
from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import re
from statistics import median
import subprocess
from threading import Event, Thread

import bw11_counters as hw
import bw17_vm as vm
from bw8_ports import digest
from bw5_native import thp_coverage
from urma_topology import check

NS = 10**9
HIT = "tbu_tlb_cache_hit_rate"
CPU_EVENTS = {"cycles", "instructions", "cache-references", "cache-misses", "branches",
              "branch-misses", "context-switches", "cpu-migrations", "page-faults", "dTLB-load-misses"}


def process(pid, root=Path("/proc")):
    folder = root / str(pid)
    start = int((folder/"stat").read_text().rsplit(")", 1)[1].split()[19])
    status = dict(s.split(":", 1) for s in (folder/"status").read_text().splitlines() if ":" in s)
    by_node = Counter()
    for line in (folder/"numa_maps").read_text().splitlines():
        size = re.search(r"\bkernelpagesize_kB=(\d+)", line)
        if size:
            for node, pages in re.findall(r"\bN(\d+)=(\d+)", line):
                by_node[node] += int(pages)*int(size[1])
    return dict(start_ticks=start, cpus=status["Cpus_allowed_list"].strip(),
                mems=status["Mems_allowed_list"].strip(), process_resident_kib=dict(by_node))


def cpu_scope(args):
    if args.pid is None and not args.cpus:
        return {}
    names = args.cpu_events.split(",")
    check(len(set(names)) == len(names) and set(names) <= CPU_EVENTS, "duplicate or invalid CPU events")
    if args.pid is not None:
        check(args.pid > 0, "expected a live local PID")
        return dict(kind="process", pid=args.pid, events=names)
    check(re.fullmatch(r"\d+(?:,\d+)*", args.cpus), "supply a comma-separated list of dedicated CPUs")
    cpus = list(map(int, args.cpus.split(",")))
    check(len(set(cpus)) == len(cpus) and set(cpus) <= os.sched_getaffinity(0),
          "duplicate CPU or outside collector affinity")
    return dict(kind="cpu_set", cpus=cpus, events=names)


def cpu_stat(text, names):
    events = {}
    for line in text.splitlines():
        fields = [s.strip() for s in line.split(";")]
        if len(fields) < 3 or fields[2] not in names:
            continue
        check(len(fields) >= 5, "truncated CPU record")
        value, unit, name, elapsed, running = fields[:5]
        check(not unit and name not in events and elapsed.isdecimal() and float(running) == 100,
              "duplicate, scaled or multiplexed CPU event")
        sleeping = value == "<not counted>" and int(elapsed) == 0
        check(sleeping or (value.isdecimal() and int(elapsed) > 0), "CPU event missing or unavailable")
        events[name] = dict(raw=None if sleeping else int(value), run_ns=int(elapsed), running_pct=100)
    check(set(events) == set(names), "incomplete CPU counters")
    return events


def counters(tool, scope, seconds):
    select = ["-p", str(scope["pid"])] if scope["kind"] == "process" else [
        "-a", "-C", ",".join(map(str, scope["cpus"]))]
    cmd = [tool, "stat", "-x", ";", "--no-scale", *select, "-e", ",".join(scope["events"]),
           "--", "sleep", str(seconds)]
    start = hw.stamp()
    run = subprocess.run(cmd, capture_output=True, text=True, env=dict(os.environ, LC_ALL="C"),
                         timeout=seconds+10)
    end = hw.stamp()
    check(run.returncode == 0, "CPU stat failed, check perf permissions, CPU mask and event support")
    values = cpu_stat(run.stderr, scope["events"])
    return dict(begin=start, end=end, values=values)


def observations(args):
    result = {}
    if not args.no_ummu:
        expected = hw.events(args.pmus, getattr(args,"ummu_events",HIT))
        check(not args.run or all(code == hw.EVENTS[k.split("/")[1]] for k,code in expected.items()),
              "missing or wrong PMCG hit event ID, try --no-ummu with --cpus")
        result["ummu"] = dict(events=expected, samples=[])
    scope = cpu_scope(args)
    if scope:
        result["cpu"] = dict(scope=scope, events=dict.fromkeys(scope["events"]), samples=[])
    check(result or getattr(args,"vm_ms",0), "select at least one PMU, CPU or VM sample series")
    return result


def monitor(stop, name, data, args):
    try:
        if name == "ummu":
            hw.repeat_stat(stop, data, args.perf, data["events"], args.sample_ms/1000)
        else:
            while not stop.is_set():
                check(len(data["samples"]) < 2000, "too many CPU samples, increase --sample-ms")
                data["samples"].append(counters(args.perf, data["scope"], args.sample_ms/1000))
    except (ValueError, OSError, subprocess.TimeoutExpired) as exc:
        data["error"] = str(exc)


def vm_monitor(stop, samples, period_ms):
    try:
        while not stop.wait(period_ms/1000):
            check(len(samples) < 4000, "too many VM samples, increase --vm-ms")
            samples.append(vm.snapshot())
    except (ValueError, OSError) as e:
        samples.append(dict(error=str(e)))


def within(doc, row):
    w = {k: [row[k+"_monotonic_ns"], row[k+"_wall_ns"]] for k in ("begin", "end")}
    check(doc["begin"][0] <= w["begin"][0] < w["end"][0] <= doc["end"][0],
          "result not contained in collector window")
    return w


def raw(doc, obj):
    c = obj["config"]
    issuer = doc["side"] == "A"
    runs = obj["results"]
    check(c["tool"] == "sparse" and c["op"] == "read" and obj["issuer"] is issuer and
          obj["side"] == doc["side"] and obj["status"] == "local_complete" and
          c["trial"] == doc["trial"] and obj["shape_sha256"] == digest(c) and
          len(runs) == obj["flows"] == len(c["paths"].split(",")) and c["memory"] and
          all(r["final_verified"] and r["trial"] == doc["trial"] for r in runs),
          "missing raw endpoint, matching READ shape, memory or verification")
    check(c["placement"] in ("bind", "first-touch"), "require observed raw placement")
    memories = [r["memory"] for r in runs]
    for m, plan in zip(memories, obj["path_placement"], strict=True):
        p = m["placement"]
        check(m["role"] == ("destination" if issuer else "source") and
              p["cpus"] == plan["cpus"] and p["target_node"] == plan["target_node"] and
              p["mode"] == c["placement"] and m["kernel_kib"] > 0 and m["plan_pages"] > 0,
              "wrong memory or CPU plan")
        check(c["placement"] != "bind" or
              (p["observed_node"] == p["target_node"] >= 0 and p["query_errno"] == 0),
              "mbind target unconfirmed")
    out = dict(shape=digest(c), config={k:v for k,v in c.items() if k != "trial"}, memory=memories,
               binary=obj["binary_sha256"], provider=obj.get("private_build"),
               process_model=obj.get("process_model", "per_flow"), device_groups=obj.get("device_groups"),
               priorities=[r["actual_priority"] for r in runs])
    if issuer:
        check(all(r["backend"] == "urma" and r["completed"] == r["wrs"] > 0 and
                  r["useful_bytes"] == c["bytes"]*c["rows"]*c["steps"]*c["burst"] for r in runs),
              "unexpected backend, READ bytes or completions")
        out.update(windows=[within(doc, r) for r in runs],
                   useful_B=sum(r["useful_bytes"] for r in runs))
        wrs = sum(r["wrs"] for r in runs)
        poll = sum(r["polls"] for r in runs)
        budget = len(runs)*c["depth"]
        wall = max(r["end_monotonic_ns"] for r in runs) - min(r["begin_monotonic_ns"] for r in runs)
        cpu = obj.get("joint_process_cpu_ns")
        if cpu is None and out["process_model"] == "per_flow" and all("process_cpu_ns" in r for r in runs):
            cpu = sum(r["process_cpu_ns"] for r in runs)
        cost = out["cost"] = dict(wrs=wrs, issuer_cpu_ns_per_wr=sum(r["issuer_cpu_ns"] for r in runs)/wrs,
                                  joint_process_cpu_ns_per_wr=None if cpu is None else cpu/wrs,
                                  cqes_per_poll=sum(r["cqes"] for r in runs)/poll,
                                  empty_poll_fraction=sum(r["empty_polls"] for r in runs)/poll)
        if c.get("queue_stats"):
            lanes = [s for r in runs for s in r["sq_timing"]]
            active = sum(s["active_ns"] for s in lanes)
            pending = sum(s["pending_wr_ns"] for s in lanes)
            check(len(lanes) == c["jettys"]*len(runs) and active > 0 and 0 < pending <= wall*budget,
                  "invalid queue integrals")
            cost.update(mean_unretired_wr=pending/wall, budget_fill=pending/(wall*budget),
                        starved_active_fraction=sum(s["starved_ns"] for s in lanes)/active)
    return out


def indexed(doc, obj):
    from compare_bandwidth import replay_input, summarize
    cfg = obj["config"]
    check(doc["side"] == "A" and obj["status"] == "pass" and cfg["transport"] == "read"
          and cfg["submitters"] == cfg["burst"] == obj.get("processes", 1) == 1
          and cfg["windows"] == len(obj["samples"]) > 0, "expected one indexed call per window")
    replay_input(obj)
    summarize(obj, {})
    window = within(doc, obj["clock"])
    intervals = []
    last = window["begin"][0]
    for row in obj["samples"]:
        start, elapsed = row["start_ns"], row["elapsed_ns"]
        check(row["call_ns"] == [elapsed] and 0 < elapsed and last <= start < start+elapsed <= window["end"][0],
              "overlapping or out-of-bounds SDK calls")
        last = start+elapsed
        intervals.append((start, last))
    wrs = sum(x["native"]["wrs"] for x in obj["samples"])
    check(wrs > 0, "no SDK READs")
    cost = dict(wrs=wrs, d_series_cpu_ns_per_wr=obj["clock"]["timed_series_cpu_ns"]/wrs)
    return dict(config=cfg, settings=obj["client_settings"], shape=obj["trace_sha256"], windows=[window],cost=cost,
                useful_B=sum(x["oracle"]["batch_unique_bytes"] for x in obj["samples"]), calls=intervals)


def replay(doc, obj):
    if doc["kind"] == "raw":
        return raw(doc, obj)
    if obj.get("experiment") != "prepared-abba":
        return indexed(doc, obj)
    blocks = [indexed(doc, item) for item in obj["blocks"]]
    check(obj["status"] == "pass" and
          [item["config"].get("prepared",False) for item in blocks] == [True,False,False,True] and
          len({item["shape"] for item in blocks}) == 1 and
          all(a["windows"][0]["end"][0] <= b["windows"][0]["begin"][0] for a,b in zip(blocks,blocks[1:])),
          "bad ABBA order, timing or trace")
    return dict(blocks=blocks)


def controls(path, raw=True):
    if not path:
        return None
    config = json.loads(Path(path).read_bytes())
    # path_nodes is checked against the live registration rather than treated as a constant.
    return digest({k:v for k,v in config.items() if not raw or k != "path_nodes"})


def capture(args):
    check(args.trial > 0 and re.fullmatch(r"[\w-]{1,64}", args.session or "", re.ASCII),
          "positive trial and shared session alias required")
    check(50 <= args.sample_ms <= 10000 and .1 <= args.idle <= 30, "invalid sample window")
    check(args.work[:1] == ["--"] and len(args.work) > 1, "provide -- followed by the command")
    vm_ms = getattr(args, "vm_ms", 0)
    check(vm_ms == 0 or 100 <= vm_ms <= 10000, "invalid VM sampling period")
    passive = args.kind == "ds" and args.side == "B"
    check(passive == (args.result is None), "supply --result except on a passive DS source")
    check(passive or not args.result.exists(), "use a new result path")
    inventory = args.inventory or os.getenv("CFG_RAW" if args.kind == "raw" else "CFG5")
    doc = dict(schema="memory-14", status="preview", side=args.side, session=args.session,
               trial=args.trial, kind=args.kind, sample_ms=args.sample_ms, cmd_sha256=digest(args.work[1:]),
               kernel=os.uname().release, controls=controls(inventory,args.kind=="raw"), counters=observations(args))
    if not args.run:
        pmu = doc["counters"].get("ummu")
        if pmu:
            doc["pmcg_ids_verified"] = all(v == hw.EVENTS[k.split("/")[1]] for k,v in pmu["events"].items())
        print(json.dumps(doc))
        return
    check(args.out != args.result, "write collector and workload evidence separately")
    with args.out.open("x") as out:
        doc["status"] = "failed"
        try:
            series = doc["counters"]
            if args.pid:
                doc["process_before"] = process(args.pid)
            def baseline(phase):
                for key, d in series.items():
                    d[phase] = (hw.perf_window(args.perf, d["events"], args.idle) if key == "ummu"
                                else counters(args.perf, d["scope"], args.idle))
            baseline("idle_before")
            stop = Event()
            threads = [Thread(target=monitor, args=(stop,k,d,args)) for k,d in series.items()]
            if vm_ms:
                doc["vm_ms"] = vm_ms
                doc["vm"] = [vm.snapshot()]
                threads.append(Thread(target=vm_monitor, args=(stop,doc["vm"],vm_ms)))
            for t in threads:
                t.start()
            try:
                doc["begin"] = hw.stamp()
                doc["returncode"] = subprocess.run(args.work[1:]).returncode
                doc["end"] = hw.stamp()
            finally:
                stop.set()
                for t in threads:
                    t.join()
            if vm_ms:
                doc["vm"].append(vm.snapshot())
                check(all("error" not in row for row in doc["vm"]), "VM sample failed")
            check(doc["returncode"] == 0, "workload failed")
            baseline("idle_after")
            if args.pid:
                doc["process_after"] = process(args.pid)
                check(doc["process_before"]["start_ticks"] == doc["process_after"]["start_ticks"],
                      "process replaced during capture")
            for data in series.values():
                check(data["samples"] and not data.get("error"), data.get("error") or "no PMU samples")
            check(doc["controls"] == controls(inventory,args.kind=="raw"), "inventory changed during capture")
            if not passive:
                payload = args.result.read_bytes()
                doc["result_sha256"] = hashlib.sha256(payload).hexdigest()
                doc["run"] = replay(doc, json.loads(payload))
            doc["status"] = "complete"
        except (ValueError, OSError, KeyError, TypeError, subprocess.TimeoutExpired) as err:
            doc["error"] = str(err) if isinstance(err,ValueError) else type(err).__name__
            raise
        finally:
            print(json.dumps(doc, allow_nan=False, separators=(",", ":")), file=out)
    print(json.dumps(dict(status=doc["status"], trial=args.trial,
                          samples={k:len(v["samples"]) for k,v in series.items()})))


def active_fraction(calls, sample):
    lo, hi = sample["begin"][0], sample["end"][0]
    return sum(max(0, min(hi, b) - max(lo, a)) for a,b in calls) / (hi-lo)


def metrics(doc, name, run, skew_ms):
    stream = doc["counters"][name]
    rows = stream["samples"]
    check(rows and stream["events"] and not stream.get("error"), "empty or failed counter collection")
    remote = doc["side"] == "B"
    clock = int(remote)
    previous = 0
    for sample in [stream["idle_before"], *rows, stream["idle_after"]]:
        m0, w0 = sample["begin"]
        m1, w1 = sample["end"]
        check(previous <= m0 < m1 and sample["values"].keys() == stream["events"].keys(),
              "invalid sample chronology or event list")
        for event, value in sample["values"].items():
            raw = value["raw"]
            if name == "cpu" and raw is None and value["run_ns"] == 0:
                continue
            check(type(raw) is int and raw >= 0 and value["running_pct"] == 100 and value["run_ns"] > 0,
                  "missing, scaled or multiplexed event")
            if name == "ummu":
                match = re.fullmatch(r"ummu_pmcg_[0-9]+/(\w+)/", event)
                check(match and match[1] in hw.EVENTS and stream["events"][event] == hw.EVENTS[match[1]]
                      and value["run_ns"] <= m1-m0+10**6, "invalid UMMU event or duration")
                if match[1].endswith("_hit_rate"):
                    check(raw <= 100 and value.get("hit_pct") == (raw or None), "invalid UMMU hit rate")
        previous = m1
    result = dict(status="clock_bound_required", total=len(rows), eligible=[],
                  idle_raw=[{k:v["raw"] for k,v in stream[x]["values"].items()}
                            for x in ("idle_before", "idle_after")])
    if remote and skew_ms is None:
        return result
    margin = math.ceil(skew_ms*10**6) if remote else 0
    windows = run["windows"]
    if remote:
        def drift(s):
            return abs((s["end"][1]-s["begin"][1])-(s["end"][0]-s["begin"][0]))
        if any(drift(s) > 10**6 for s in (doc, *windows, *rows)):
            result.update(status="clock_discontinuity")
            return result
    lo = max(w["begin"][clock] for w in windows) + margin
    hi = min(w["end"][clock] for w in windows) - margin
    selected = [i for i,s in enumerate(rows) if lo <= s["begin"][clock] < s["end"][clock] <= hi]
    if name == "cpu":
        result["not_counted"] = [i for i in selected if any(v["raw"] is None for v in rows[i]["values"].values())]
        selected = [i for i in selected if i not in result["not_counted"]]
    result.update(eligible=selected, status="ok" if len(selected) >= 3 else "insufficient_windows")
    if not remote and "calls" in run:
        result.update(sdk_duty_in_sample=[active_fraction(run["calls"], rows[i]) for i in selected])
    if name == "ummu":
        rates = {e:[rows[i]["values"][e]["hit_pct"] for i in selected] for e in stream["events"]
                 if e.endswith("_hit_rate/")}
        result["eligible_raw"] = {e:[rows[i]["values"][e]["raw"] for i in selected] for e in stream["events"]}
        result.update(hit_pct=rates, zero_ambiguous={e:v.count(None) for e,v in rates.items()},
                      median_pct={e:median(v) if len(v) >= 3 and None not in v else None for e,v in rates.items()})
    elif selected:
        counts = {e:sum(rows[i]["values"][e]["raw"] for i in selected) for e in stream["events"]}
        elapsed = sum(rows[i]["end"][0] - rows[i]["begin"][0] for i in selected)
        result.update(counts=counts, envelope_ns=elapsed,
                      per_envelope_s={e:n*NS/elapsed for e,n in counts.items()})
        for key, num, den, multiplier in (("ipc", "instructions", "cycles", 1),
                                          ("cache_mpki", "cache-misses", "instructions", 1000)):
            if num in counts and counts.get(den):
                result[key] = multiplier*counts[num]/counts[den]
    return result


def pair(a, b, skew_ms=None, block=None):
    check(a["side"] == "A" and b["side"] == "B" and a["schema"] == b["schema"] == "memory-14"
          and a["status"] == b["status"] == "complete" and a["returncode"] == b["returncode"] == 0
          and all(a[k] == b[k] for k in ("trial", "session", "kind", "sample_ms")),
          "mismatched run or failed collector")
    check(skew_ms is None or math.isfinite(skew_ms) and skew_ms >= 0, "invalid clock uncertainty")
    run = a["run"]
    check(("blocks" in run) == (block is not None), "select one --block 0..3 only for plan-abba")
    if block is not None:
        check(0 <= block < 4, "invalid ABBA index")
        run = run["blocks"][block]
    if skew_ms is not None:
        check(abs((a["end"][1]-a["begin"][1]) - (a["end"][0]-a["begin"][0])) <= 10**6,
              "issuer clock discontinuity")
    if a["kind"] == "raw":
        check(run["shape"] == b["run"]["shape"] and run["config"] == b["run"]["config"],
              "raw endpoint shapes differ")
    else:
        check(a["kind"] == "ds" and "run" not in b, "unexpected DS source")
    windows = run["windows"]
    elapsed = max(w["end"][0] for w in windows) - min(w["begin"][0] for w in windows)
    overlap = min(w["end"][0] for w in windows) - max(w["begin"][0] for w in windows)
    check(0 < overlap <= elapsed and run["useful_B"] > 0, "missing common flow activity")
    shape = dict(config=run["config"], settings=run.get("settings"), sample_ms=a["sample_ms"],
                 vm_ms=[d.get("vm_ms",0) for d in (a,b)])
    result = dict(schema="memory-14-pair", trial=a["trial"], session=a["session"], kind=a["kind"],
                  skew_ms=skew_ms, block=block, wall_ns=elapsed, intersection_fraction=overlap/elapsed,
                  useful_B=run["useful_B"], series_GBps=run["useful_B"]/elapsed,
                  config=shape, shape_sha256=run["shape"], endpoints={})
    result["cost"] = run["cost"]
    if a["kind"] == "ds":
        active = sum(y-x for x,y in run["calls"])
        result.update(sdk_GBps=run["useful_B"]/active, sdk_duty=active/elapsed)
    for doc in (a,b):
        side = doc["side"]
        ep = doc.get("run", {})
        scope = doc["counters"].get("cpu", {}).get("scope", {})
        cfg = shape[side] = dict(kernel=doc["kernel"], inventory=doc["controls"],
                                 events={k:v["events"] for k,v in doc["counters"].items()},
                                 scope={k:v for k,v in scope.items() if k != "pid"})
        cfg.update({k:ep[k] for k in ("binary","provider","process_model","device_groups","priorities") if k in ep})
        if ep.get("memory"):
            cfg["cpus"] = [m["placement"]["cpus"] for m in ep["memory"]]
            cfg["nodes"] = [m["placement"]["observed_node"] if not m["placement"]["query_errno"] else -1
                            for m in ep["memory"]]
            cfg["mapping"] = [[m[x] for x in ("kernel_kib", "mmu_kib", "hugetlb", "vma_anon_huge_kib", "buffer_bytes")]
                              for m in ep["memory"]]
        result["endpoints"][side] = dict(capture_sha256=digest(doc), result_sha256=doc.get("result_sha256"),
            memory=ep.get("memory"), process=[doc.get("process_before"), doc.get("process_after")],
            counters={k:metrics(doc,k,run,skew_ms) for k in doc["counters"]})
    return result


AXES = {"page_count":("config","page_count"), "page_order":("config","page_order"),
        "source_thp":("config","source_thp"), "dest_thp":("config","dest_thp"),
        "ds_rows":("settings","FAST_ROWS"), "src_numa":("B","nodes"), "dst_numa":("A","nodes"), "stride":("config","source_stride"),
        "rotate":("config","repeat_bank"), "source_huge":("config","source_huge_mib"),
        "dest_huge":("config","dest_huge_mib"), "shared_jfc":("config","shared_jfc"),
        "processes":(None,"process_model"), "ds_jfc":("settings","JFC_SHARDS"),
        "ds_plan":("config","prepared")}


def compare(x, y, axis):
    check(x["schema"] == y["schema"] == "memory-14-pair" and x["kind"] == y["kind"]
          and x["session"] == y["session"] and x["useful_B"] == y["useful_B"],
          "pair identity or payload changed")
    if x["trial"] == y["trial"]:
        check(axis == "ds_plan" and x["block"] is not None and x["block"] != y["block"]
              and all(x["endpoints"][s]["capture_sha256"] == y["endpoints"][s]["capture_sha256"]
                      for s in ("A","B")), "same trial needs two distinct blocks from the same capture")
    check((x["kind"] == "ds") == axis.startswith("ds_"), "axis not supported for these runs")
    if x["kind"] == "ds":
        check(x["shape_sha256"] == y["shape_sha256"], "indexed trace changed")
    def extract(row):
        check(row["wall_ns"] >= NS and row["intersection_fraction"] >= .8, "short or desynchronized trial")
        c = json.loads(json.dumps(row["config"]))
        for side in ("A","B"):
            check(c[side]["inventory"], "provide an endpoint calibration inventory for controlled comparison")
            if row["kind"] == "raw":
                if axis in ("source_thp","dest_thp","source_huge","dest_huge","page_count","page_order"):
                    for m in row["endpoints"][side]["memory"]:
                        if "thp_coverage" in m:
                            check(m["thp_coverage"] == thp_coverage(m) and
                                  m["thp_coverage"] in ("full","none","hugetlb"), "unknown or partial THP")
                check(min(c[side]["nodes"]) >= 0, "unobserved or mixed NUMA residency")
            check(row["endpoints"][side]["counters"], "VM-only capture, no PMU evidence for comparison")
            for data in row["endpoints"][side]["counters"].values():
                check(data["status"] == "ok", "need at least three contained windows per enabled counter group")
        field, key = AXES[axis]
        if axis == "processes":
            value = [c[side].pop(key) for side in ("A","B")]
            check(set(value) <= {"single","split"}, "use bw14_multi with confirmed process identities")
        else:
            value = c[field].pop(key, False)
        if axis in ("source_thp","dest_thp"):
            side = "B" if axis == "source_thp" else "A"
            fields = c[side]["mapping"]
            memory = row["endpoints"][side]["memory"]
            check(value in ("on","off") and len(memory) == len(fields) > 0
                  and all(m.get("thp_policy") == (2 if value == "on" else 1)
                          and m.get("thp_coverage") == thp_coverage(m) == ("full" if value=="on" else "none")
                          for m in memory), "THP treatment not observed across whole VMA")
            for m in fields:
                m[3] = None
        if axis in ("source_huge","dest_huge"):
            fields = c["B" if axis == "source_huge" else "A"]["mapping"]
            check(all((not ht if not value else ht and kib == value*1024) for kib,mmu,ht,anon,size in fields),
                  "unexpected actual HugeTLB pages")
            for m in fields:
                del m[:4]
        return c, value
    a, av = extract(x)
    b, bv = extract(y)
    check(a == b and av != bv and x["cost"]["wrs"] == y["cost"]["wrs"], "wanted one changed axis, check CPU masks, NUMA, buffers and queue settings")
    if axis == "processes":
        check(av[0] != bv[0], "issuer process count did not change")
    report = dict(axis=axis, levels=[av,bv], series_ratio=y["series_GBps"]/x["series_GBps"],
                  trial=[x["trial"],y["trial"]], blocks=[x["block"],y["block"]], cost=[x["cost"],y["cost"]],
                  pair_sha256=[digest(x),digest(y)], metrics={})
    if x["kind"] == "ds":
        report.update(sdk_ratio=y["sdk_GBps"]/x["sdk_GBps"])
    for side in ("A", "B"):
        report["metrics"][side] = []
        for record in (x,y):
            d = record["endpoints"][side]["counters"]
            ummu = d.get("ummu", {})
            report["metrics"][side].append(dict(hit_medians_pct=ummu.get("median_pct"),
                ambiguous_zero=ummu.get("zero_ambiguous"), ipc=d.get("cpu",{}).get("ipc"),
                cache_mpki=d.get("cpu",{}).get("cache_mpki")))
    return report


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="action", required=True)
    p = sub.add_parser("capture", allow_abbrev=False)
    p.add_argument("--side", choices=("A","B"), required=True)
    p.add_argument("--session", default=os.environ.get("SESSION"))
    p.add_argument("--trial", required=True, type=int)
    p.add_argument("--kind", choices=("raw","ds"), required=True)
    for key in ("result","inventory"):
        p.add_argument("--"+key, type=Path)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--perf", default="perf")
    p.add_argument("--sample-ms", type=int, default=200)
    p.add_argument("--idle", type=float, default=1)
    p.add_argument("--vm-ms", type=int, default=0, help="record per-node VM and page pool snapshots at >=100 ms")
    p.add_argument("--pmus", default="0,1")
    p.add_argument("--ummu-events", default=HIT, help="comma-separated, checked against UMMU sysfs event IDs")
    p.add_argument("--no-ummu", action="store_true")
    group = p.add_mutually_exclusive_group()
    group.add_argument("--cpus")
    group.add_argument("--pid", type=int)
    p.add_argument("--cpu-events", default="cycles,instructions,cache-misses")
    p.add_argument("--run", action="store_true")
    p.add_argument("work", nargs=argparse.REMAINDER)
    p = sub.add_parser("pair")
    p.add_argument("a", type=Path)
    p.add_argument("b", type=Path)
    p.add_argument("--skew-ms", type=float)
    p.add_argument("--block", type=int, choices=range(4))
    p = sub.add_parser("compare")
    p.add_argument("a", type=Path)
    p.add_argument("b", type=Path)
    p.add_argument("--axis", choices=AXES, required=True)
    args = ap.parse_args(argv)
    if args.action == "capture":
        capture(args)
        return
    a, b = [json.loads(s.read_bytes()) for s in (args.a, args.b)]
    output = pair(a,b,args.skew_ms,args.block) if args.action == "pair" else compare(a,b,args.axis)
    print(json.dumps(output, allow_nan=False, separators=(",",":")))


if __name__ == "__main__":
    os.umask(0o077)
    main()
