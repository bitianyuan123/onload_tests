"""Separate nested READ wall clocks, thread totals and queue occupancy for one isolated issuer."""
import argparse
from collections import defaultdict
from hashlib import sha256
import json
from math import ceil
from pathlib import Path

from bw5_native import check
from bw10_queues import parse
from bw13_completion import fields
from compare_bandwidth import replay_input, summarize

PHASES = "setup plan validate launch run report".split()
QUEUE = "submit_span cq_drain return".split()
UNIONS = "prepare event post provider wait reap busy overlap".split()
CLIENT = "build admit capacity proxy_rpc proxy_map direct_lookup direct_alloc direct_execute finish".split()
CPU = ("post_cpu", "wait_cpu", "post_call", "event_build", "event_index", "event_reap", "credit_wait", "prepare")


def distribution(values):
    v = sorted(values)
    n = len(v)
    return dict(n=n, mean_us=sum(v)/n/1000, p50_us=v[(n-1)//2]/1000,
                p99_us=v[ceil(n*.99)-1]/1000, max_us=v[-1]/1000)


def verify_scope(s, window):
    keys = PHASES + QUEUE + ["pre_post", "finish", "scope", "queue"]
    keys += [x + "_union" if x != "overlap" else x for x in UNIONS]
    check(s.keys() == {k+"_ns" for k in keys} | {"batch", "wrs", "posts"} and min(s.values()) >= 0,
          "partial or malformed scope")
    check(s["scope_ns"] == sum(s[k+"_ns"] for k in PHASES)
          and s["run_ns"] == s["pre_post_ns"] + window + s["finish_ns"]
          and s["queue_ns"] == window == sum(s[k+"_ns"] for k in QUEUE), "broken wall-clock boundaries")
    unions = [s[x+"_union_ns"] for x in UNIONS if x not in ("busy", "overlap", "provider")]
    check(s["provider_union_ns"] <= s["post_union_ns"] <= s["submit_span_ns"]
          and max(*unions, s["overlap_ns"]) <= s["busy_union_ns"] <= s["run_ns"]
          and sum(unions) >= s["busy_union_ns"], "invalid phase overlap")


def queue_windows(data, log):
    cfg = data["config"]
    check(cfg["traced"] == 1, "queue log needs a traced SDK run")
    by_seq, scopes = defaultdict(list), {}
    for line in log.splitlines():
        check(not any(f"[URMA_{tag}]" in line for tag in
                      ("NATIVE_READ_QUEUE_INCOMPLETE", "NATIVE_READ_SCOPE_INCOMPLETE", "POLL_ERROR")),
              "poll error or incomplete diagnostic trace")
        for tag in ("[URMA_NATIVE_READ_QUEUE]", "[URMA_NATIVE_READ_SCOPE]"):
            if tag not in line:
                continue
            item = fields(line, tag)
            key = item["batch"]
            if tag.endswith("QUEUE]"):
                by_seq[key].append((item, line))
            else:
                check(key not in scopes, "duplicate issuer scope")
                scopes[key] = item
    warm = cfg["warmup"]
    ids = sorted(by_seq)
    check(len(ids) == len(data["samples"])+warm and ids[-1]-ids[0]+1 == len(ids),
          "need a dedicated issuer log with all warmup and timed batches")
    if scopes or data["client_settings"].get("SCOPE"):
        check(set(ids) == scopes.keys(), "unpaired issuer scope")
    out, held, low, high, gap, lanes_ns = [], 0, 0, 0, 0, 0
    for idx, key in enumerate(ids):
        pairs = by_seq[key]
        rows = [r for r, _ in pairs]
        window = rows[0]["window_ns"]
        wrs, posts = [sum(r[k] for r in rows) for k in ("wrs", "posts")]
        parse([line for _, line in pairs], 1, wrs, posts, len(rows), rows[0]["pipeline"])
        s = scopes.get(key)
        if s:
            check((s["wrs"], s["posts"]) == (wrs, posts), "issuer queue count mismatch")
            verify_scope(s, window)
        if idx < warm:
            continue
        m = data["samples"][idx-warm]["native"]
        check((wrs, posts) == (m["wrs"], m["posts"]) and m.get("trace_batches") == 1, "SDK queue count mismatch")
        for r in rows:
            held += r["held_wr_ns"]
            low += r["cqe_lo_wr_ns"]
            high += r["cqe_hi_wr_ns"]
            gap += r["gap_ns"]
            lanes_ns += window
        out.append(s or {"batch": key, "queue_ns": window})
    wall = sum(s["queue_ns"] for s in out)
    return out, dict(mean_held_wr=held/wall, mean_cqe_pending_bounds_wr=[low/wall, high/wall],
                     active_sq_gap_fraction=gap/lanes_ns, first_batch=out[0]["batch"], last_batch=out[-1]["batch"])


def breakdown(sample, cfg, scope):
    """Only the first dict is additive. Compute residuals on the same call before taking quantiles."""
    m, sdk, call = sample["native"], sample["sdk_ns"], sample["elapsed_ns"]
    stages, nested = {}, {}
    check(sample["call_ns"] == [call] and m["batches"] == 1 and m["completed"] == m["wrs"],
          "unmatched call/WR count")
    enclosing = call
    if not cfg.get("prepared") and "read_index_native_ns" in sdk:
        for name in ("plan", "reserve", "result"):
            stages["sdk_"+name] = sdk["read_index_"+name+"_ns"]
        enclosing = sdk["read_index_native_ns"]
        stages["sdk_other"] = call - enclosing - sum(stages.values())
        nested["sdk_native"] = enclosing
        if cfg.get("plan_trace"):
            for k in ("copy", "select", "snapshot", "lock_wait", "dedup", "build", "sort", "merge"):
                nested["index_"+k] = sdk["read_index_"+k+"_ns"]
    if "client_total_ns" in m:
        client = {k: m.get("client_"+k+"_ns", 0) for k in CLIENT}
        check(m.get("profile_batches") == 1 and sum(client.values()) == m["client_total_ns"],
              "incomplete client stages")
        nested["client_total"] = m["client_total_ns"]
        stages["binding_and_lease_residual"] = enclosing - m["client_total_ns"]
        inner = "direct_execute" if cfg["mode"] == "client" else "proxy_rpc"
        enclosing = client.pop(inner)
        stages.update({"client_"+k: v for k, v in client.items()})
        nested["client_"+inner] = enclosing
    if m.get("trace_proxy_window_ns"):
        check(cfg["mode"] == "worker" and "read_ns" in m, "unexpected proxy window")
        window = m["trace_proxy_window_ns"]
        phases = {k:m.get("trace_proxy_"+k+"_ns", 0) for k in ("alloc", "assemble", "publish")}
        stages["outside_worker_window"] = enclosing - window
        nested["worker_window"] = window
        stages.update({"worker_"+k:v for k,v in phases.items()})
        enclosing = window - sum(phases.values())
    if "read_ns" in m:
        check(m["read_ns"] > 0, "empty native READ")
        stages["outside_read_in_innermost_parent"] = enclosing - m["read_ns"]
        enclosing = nested["native_read"] = m["read_ns"]
    if scope:
        nested["queue"] = scope["queue_ns"]
        if "scope_ns" in scope:
            stages["outside_issuer_scope"] = enclosing - scope["scope_ns"]
            stages.update({"issuer_"+k:scope[k+"_ns"] for k in PHASES if k != "run"})
            stages.update({k:scope[k+"_ns"] for k in ["pre_post", *QUEUE, "finish"]})
            nested.update({k[:-3]:v for k,v in scope.items() if k.endswith("_union_ns") or
                           k in ("scope_ns", "run_ns", "overlap_ns")})
            nested["uncaptured_in_run"] = scope["run_ns"] - scope["busy_union_ns"]
        else:
            stages.update(queue=scope["queue_ns"], outside_queue=enclosing-scope["queue_ns"])
    else:
        stages["inner_undivided"] = enclosing
    check(min(stages.values()) >= 0 and sum(stages.values()) == call, "non-nested timers or mixed runs")
    return stages, nested


def summarize_scope(data, log=None):
    cfg, samples = data["config"], data["samples"]
    check(data["status"] == "pass" and cfg["transport"] == "read" and cfg["mode"] in ("client", "worker")
          and data.get("processes", 1) == 1 and cfg["burst"] == cfg["submitters"] == 1
          and len(samples) == cfg["windows"] > 0, "one process and one READ call per window required")
    replay_input(data)
    summarize(data, {})
    settings = data["client_settings"]
    check(not settings.get("SCOPE") or log is not None, "scope requires dedicated issuer log")
    scopes, occupancy = queue_windows(data, log) if log is not None else ([None]*len(samples), None)
    stages, nested = defaultdict(list), defaultdict(list)
    for sample, scope in zip(samples, scopes, strict=True):
        check(not settings.get("PROFILE") or "client_total_ns" in sample["native"], "missing client profile")
        a, b = breakdown(sample, cfg, scope)
        for group, record in ((stages,a), (nested,b)):
            for k, v in record.items():
                group[k].append(v)
    check(all(len(v) == len(samples) for group in (stages, nested) for v in group.values()), "partial timing series")
    calls = [s["elapsed_ns"] for s in samples]
    useful = sum(s["oracle"]["batch_unique_bytes"] for s in samples)
    wall = data["clock"]["end_monotonic_ns"] - data["clock"]["begin_monotonic_ns"]
    active = sum(calls)
    result = dict(mode=cfg["mode"], stage="prepared" if cfg.get("prepared") else "indexed",
                  windows=len(calls), p99_is_max_rank=len(calls)<100,
                  trace_sha256=data["trace_sha256"], measured_useful_B=useful,
                  measured_transfer_B=sum(s["native"]["bytes"] for s in samples),
                  call_GBps=useful/active, entire_harness_GBps=useful/wall, sdk_duty=active/wall,
                  time_outside_calls_us_per_window=(wall-active)/len(calls)/1000,
                  sdk_rpc_delta=None, occupancy=occupancy, calls=distribution(calls),
                  additive={k:distribution(v) for k,v in stages.items()},
                  nested_do_not_sum={k:distribution(v) for k,v in nested.items()})
    outer = ("prepare", "pre_stats", "sync_ports", "dispatch", "join", "verify_release", "post_stats")
    harness = {key:sum(s[key+"_ns"] for s in samples) for key in outer}
    harness["other"] = wall - active - sum(harness.values())
    check(min(harness.values()) >= 0, "invalid outer replay timings")
    result["outside_calls_us_per_window"] = {key:v/len(calls)/1000 for key,v in harness.items()}
    result["within_verify_release_us_per_window"] = {
        key:sum(s[key+"_ns"] for s in samples)/len(calls)/1000 for key in ("verify", "release")}
    bounds = data.get("client_counter_bounds")
    if bounds is not None:
        a, b = [bounds[k].get("rpc_calls") for k in ("before", "after")]
        if None not in (a,b):
            check(b-a == sum(s["native"].get("rpc_calls",0) for s in samples), "RPC mismatch")
            result["sdk_rpc_delta"] = b-a
    for k in ("native_read", "queue"):
        if k in nested:
            result[k+"_GBps"] = useful/sum(nested[k])
    result["worst_calls"] = [dict(window_zero_based=i, call_us=calls[i]/1000,
                                  issuer_batch=scopes[i]["batch"] if scopes[i] else None,
                                  additive_us={k:v[i]/1000 for k,v in stages.items()},
                                  nested_us={k:v[i]/1000 for k,v in nested.items()})
                             for i in sorted(range(len(calls)),key=calls.__getitem__,reverse=True)[:5]]
    result["thread_totals_us_per_call_not_wall"] = {}
    for name in CPU:
        key = "trace_"+name+"_ns"
        if all(key in s["native"] for s in samples):
            result["thread_totals_us_per_call_not_wall"][name] = sum(s["native"][key] for s in samples)/1000/len(samples)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result", type=Path)
    parser.add_argument("--issuer-log", type=Path)
    args = parser.parse_args()
    inputs = args.result.read_bytes()
    log = args.issuer_log.read_bytes() if args.issuer_log else None
    out = summarize_scope(json.loads(inputs), None if log is None else log.decode(errors="replace"))
    out["input_sha256"] = sha256(inputs).hexdigest()
    if log is not None:
        out["log_sha256"] = sha256(log).hexdigest()
    print(json.dumps(out, ensure_ascii=False, indent=2, allow_nan=False))
