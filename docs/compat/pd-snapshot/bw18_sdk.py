"""Recompute the BW18 SDK evidence from the original SDK, issuer and URMA files."""
import hashlib
import json
from types import SimpleNamespace

import bw12_ds
import bw13_completion
import bw14_ladder
import bw14_memory
import bw14_scope
import bw18_audit
import bw18_pool
from bw5_native import check


def sha(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def fingerprint(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, allow_nan=False).encode()).hexdigest()


def shape(cfg):
    size = (cfg["requests"], cfg["rows"], cfg["pages"])
    names = [k for k, v in bw12_ds.SHAPES.items() if v == size]
    check(len(names) == 1, "unknown dataset")
    return names[0]


def lifecycle(data):
    from row_decode import LAYOUTS, check_admission
    blocks = data["blocks"] if data.get("experiment") == "prepared-abba" else [data]
    cfg = blocks[0]["config"]
    check_admission(dict(cfg, page_bytes=LAYOUTS[cfg["layout"]][1]), data["admission"])
    indexes = []
    for b in blocks:
        stage = b["index"]
        check(stage["materialized_pages"] == stage["indexed_pages"] == cfg["requests"] * cfg["pages"]
              and stage["index_slots"] == cfg["requests"] and stage["index_chunk_bytes"] > 0,
              "incomplete local replica or indexed table")
        for name in ("materialize","index_build","index_clear"):
            check(stage[name+"_ns"] > 0 and stage[name+"_cpu_ns"] >= 0, "missing index time")
        indexes.append(stage)
    return dict(admission=data["admission"], indexes=indexes)


def control(data):
    cfg = data["config"]
    check(cfg["verify_compact"] and cfg["inline"] and cfg["require_issuer_config"]
          and cfg["schedule"] == "batches" and cfg["transport"] == "read"
          and cfg["exact_rails"] >= 1, "need one verified inline batch")
    bounds = data["client_counter_bounds"]
    expected = int(cfg["mode"] == "worker")
    for s in data["samples"]:
        m = s["native"]
        check(len(s["call_ns"]) == m["batches"] == 1 and m["completed"] == m["wrs"] > 0
              and s["process_cpu_ns"] >= 0 and s["elapsed_ns"] > 0 and m.get("rpc_calls", 0) == expected
              and not any(m.get(k, 0) for k in ("binds", "refreshes", "rpc_write_batches")),
              "bad READ completion, control operation or CPU counter")
    for k in ("rpc_calls", "binds", "refreshes"):
        a, b = (bounds[pos].get(k) for pos in ("before", "after"))
        if k != "rpc_calls" and a is None and b is None:
            continue  # sparse counters can be absent until first use
        check(type(a) is int and type(b) is int and 0 <= a <= b and
              b-a == (expected * cfg["windows"] if k == "rpc_calls" else 0),
              f"missing or inconsistent {k} bounds")
    check(data["clock"]["client_pid"] > 0 and data["clock"]["timed_series_cpu_ns"] > 0
          and sum(s["process_cpu_ns"] for s in data["samples"]) > 0, "missing D CPU")


def plain(data):
    c, s = data["config"], data["client_settings"]
    check(not (c["traced"] or c["plan_trace"] or s.get("PROFILE") or s.get("SCOPE") or s.get("QUEUE_STATS")
               or s.get("URMA_POLL_STATS","0") != "0" or data["clock"].get("cpu_trial")),
          "use uninstrumented measurement for scoring")


def profile(data):
    c, s = data["config"], data["client_settings"]
    trace = {"PROFILE","SCOPE","PLAN_TRACE","QUEUE_STATS","URMA_POLL_STATS"}
    active = {k:v for k,v in s.items() if k not in trace}
    # Legacy BW18 used the default issuer switches unless explicitly overridden.
    issuer = data.get("bw18_issuer", {k:s.get(k.upper(),0) for k in
                       ("cqe_runs","chain_routes","wait_spin_us","lazy_wake","wr_template")})
    return fingerprint([data.get("bw14_match"), [c[k] for k in
                        ("mode","layout","pattern","seed","chain","depth","events","exact_rails","gap","extra_pct")],
                        active, issuer])


def identity(data):
    c = data["config"]
    return dict(mode=c["mode"], shape=shape(c), profile=profile(data), windows=c["windows"], pattern=c["pattern"], layout=c["layout"],
                seed=c["seed"], rails=c["exact_rails"], trace=data["trace_sha256"], cycle=c["cycle_windows"],
                stage="prepared" if c.get("prepared") else "indexed")


def metrics(data, scope):
    u = scope["measured_useful_B"]
    t = scope["measured_transfer_B"]
    total = data["totals"]
    check(0 < u <= t and 0 < scope["sdk_duty"] <= 1 and t == total["bytes"], "bad byte or wall accounting")
    rails = [total.get(f"rail_{i}_bytes", 0) for i in range(data["config"]["exact_rails"])]
    check(sum(rails) == t and min(rails) > 0, "not all requested rails transferred data")
    return dict(useful_B=u, transfer_B=t, amplification=t/u, rail_B=rails, wr=total["wrs"], post=total["posts"],
                completions=total["completed"], peak_wr=data["lifetime_peaks"].get("peak_outstanding_wrs"),
                **{k:scope[k] for k in ("calls", "d_process", "sdk_rpc_delta", "call_GBps",
                    "entire_harness_GBps", "sdk_duty", "time_outside_calls_us_per_window")})


def matched(paths, data):
    result, issuer, a, b = paths
    abba = data.get("experiment") == "prepared-abba"
    blocks = data["blocks"] if abba else [data]
    for x in blocks:
        control(x)
        plain(x)
    first = blocks[0]
    check(len({x["clock"]["client_pid"] for x in blocks}) == 1, "ABBA mixed D processes")
    pair = bw14_ladder.compare(SimpleNamespace(result=result, issuer_log=issuer, raw_a=a, raw_b=b))
    info = identity(first)
    check(info["shape"] in ("small", "large") and info["windows"] >= 64
          and (not abba or info["windows"] == 1024)
          and (abba or info["stage"] == "indexed"), "need indexed 64+ or 4x1024 ABBA")
    check(len({profile(b) for b in blocks}) == 1, "changed issuer policy within ABBA")
    geom = first["bw14_match"].split("/")[1]
    phase = "score" if abba else "rotate" if info["cycle"] > 1 else "screen"
    rates = pair["call_to_raw_active_fraction"]
    check(all(x > 0 for x in rates) and len(rates) == len(blocks), "invalid raw reference")
    views = pair["ds"]["blocks"] if abba else [pair["ds"]]
    stats = []
    for x, v, ratio, delta in zip(blocks, views, rates, pair["call_minus_raw_mean_us"], strict=True):
        t = x["totals"]
        check(v["sdk_rpc_delta"] is not None and 0 < v["sdk_duty"] <= 1, "missing RPC or wall measurement")
        stats.append(dict(stage=v["stage"], useful_B=t["bytes"], wr=t["wrs"], post=t["posts"],
                          matched_fraction=ratio, fraction_above_one=ratio > 1, minus_raw_us=delta,
                          **{k:v[k] for k in ("calls","d_process","sdk_rpc_delta","call_GBps","sdk_duty",
                                              "entire_harness_GBps")}))
    ds = pair["ds"]
    diff = {k:v for k,v in ds.items() if k != "blocks"} if abba else {}
    endpoints = [json.loads((end/"summary.json").read_bytes()) for end in (a,b)]
    raw_cfg = dict(endpoints[0]["config"])
    trial = raw_cfg.pop("trial")
    key = fingerprint([info["profile"], first["config"], first["client_settings"], first["bw14_match"],
                       info["trace"], data.get("admission",{}).get("input_sha256"), pair["logical_order"], raw_cfg,
                       [e["binary_sha256"] for e in endpoints]])
    return dict(info, phase=phase, geometry=geom, group=key, blocks=stats, plan=diff,
                d_session=fingerprint([first["clock"]["client_pid"], first["clock"]["begin_monotonic_ns"]]),
                d_pid_hash=fingerprint(first["clock"]["client_pid"]),
                raw_trial=trial, raw_log=sha(a/"local-0.log"),
                **{k:pair[k] for k in ("raw","raw_active_GBps","raw_series_GBps","raw_issuer_cpu_ns_per_wr")})


def diagnose(data, log):
    control(data)
    info = identity(data)
    s = data["client_settings"]
    check(s.get("PROFILE") and s.get("SCOPE") and info["windows"] >= 64 and info["cycle"] == 1,
          "need 64+ fixed diagnostic windows with PROFILE and SCOPE")
    scope = bw14_scope.summarize_scope(data, log, require_settle=True)
    polls = [bw13_completion.fields(line, "[URMA_POLL_CONFIG]")
             for line in log.splitlines() if "[URMA_POLL_CONFIG]" in line]
    if "bw18_issuer" in data:
        bw14_ladder.verify_issuer(data, polls)
    shards = {f["shards"] for f in polls}
    check(len(shards) == 1, "isolate one issuer configuration")
    q = bw13_completion.audit(data, log.splitlines(), shards.pop(), pinned=bool(s["SQ_PIPELINE"]))
    check(q["client_rpc_count_verified"] and scope["occupancy"]
          and {"submit_span", "cq_drain", "issuer_validate"} <= scope["additive"].keys()
          and "native_read" in scope["nested_do_not_sum"], "incomplete SDK/issuer coverage")
    if info["stage"] == "indexed":
        check(data["config"]["plan_trace"] and "sdk_plan" in scope["additive"]
              and "index_sort" in scope["nested_do_not_sum"], "missing indexed plan breakdown")
    if info["mode"] == "worker":
        check("worker_window" in scope["nested_do_not_sum"], "missing A Worker attribution")
    return dict(info, **metrics(data, scope), queue_GBps=scope["queue_GBps"], sq_wr=q["timed_wrs"], sq_posts=q["timed_posts"],
                **{k:scope[k] for k in ("additive","nested_do_not_sum","ranked_calls","worst_calls",
                   "occupancy","thread_totals_us_per_call_not_wall","settle_chain_totals_not_wall")})


def pressure(data):
    control(data)
    plain(data)
    i = identity(data)
    check(i["stage"] == "indexed" and i["cycle"] == 64 and i["windows"] >= 128,
          "need >=128 indexed calls with 64 changing templates")
    scope = bw14_scope.summarize_scope(data)
    return dict(i, **metrics(data, scope), overlap_groups=data["totals"].get("parallel_overlap_groups"),
                same_device_eids=data["client_settings"].get("URMA_PORT_EIDS"))


def routes(data, log):
    import bw12_routes
    control(data)
    i = identity(data)
    check(i["rails"] == 2 and i["stage"] == "indexed" and i["pattern"] == "scatter"
          and i["cycle"] == 64 and i["windows"] >= 128
          and data["client_settings"]["URMA_PORT_EIDS"] == "0", "need cross-device R2 trace")
    report = bw12_routes.audit(data, log.splitlines(), pinned=True)
    scope = bw14_scope.summarize_scope(data, log)
    m = metrics(data, scope)
    check(m["rail_B"] == report["bytes_by_context"], "per-context byte mismatch")
    return dict(i, **m, routes=report)


def pmu(paths, skew_ms):
    d, a, b = paths
    data = json.loads(d.read_bytes())
    control(data)
    i = identity(data)
    check(i["stage"] == "indexed" and i["shape"] == "large" and i["cycle"] == 1
          and i["windows"] == 1024 and skew_ms is not None and skew_ms > 0, "need 1024 fixed large indexed windows and clock bound")
    left, right = [json.loads(x.read_bytes()) for x in (a,b)]
    check(left["kind"] == "ds" and left["result_sha256"] == sha(d)
          and fingerprint(left["run"]) == fingerprint(bw14_memory.indexed(left, data)), "capture does not replay this SDK result")
    pair = bw14_memory.pair(left, right, skew_ms)
    ends = {}
    for side, endpoint in pair["endpoints"].items():
        u = endpoint["counters"]["ummu"]
        bw18_audit.counters(endpoint | {"counters":{"ummu":u, "cpu":None}}, sha(d) if side=="A" else None)
        ends[side] = {k:u[k] for k in ("median_pct","zero_ambiguous","eligible","eligible_raw")}
    return dict(i, pmcg=ends, sdk_GBps=pair["sdk_GBps"], sdk_duty=pair["sdk_duty"], skew_ms=skew_ms)


def pool(paths, role, expect, node, size, base, count):
    log, mapping = paths
    check(role in ("A","B","D") and expect and None not in (node,size,base), "missing pool target")
    with log.open(errors="replace") as f:
        p = bw18_pool.verify(f, "client" if role == "D" else "worker", size, expect, node, base,
                            json.loads(mapping.read_bytes()), count, "remote" if role == "B" else "local")
    check(p["ummu"]["leaf_verified"] or p["ummu"]["evidence"] == "shared_context_token",
          "unverified UMMU mapping")
    return dict(role=role, page=expect, size=size, node=node, ummu=p["ummu"], init=p["init"], numa=p["numa"])
