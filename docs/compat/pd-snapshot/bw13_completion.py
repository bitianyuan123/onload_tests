"""Correlate one B089 issuer's physical send queues with the JFC consumers."""
import argparse
from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path
import re

from bw5_native import check
from bw10_queues import parse as queue_totals
from bw12_routes import audit as audit_routes
from urma_topology import poll_deltas


def fields(line, tag):
    parts = re.findall(r"\b([a-z_][a-z0-9_]*)=(-?\d+)\b", line.partition(tag)[2])
    values = {k: int(v) for k, v in parts}
    check(len(values) == len(parts), "duplicate fields")
    return values


BW16_FACTORS = ("CHAIN_ROUTES", "WAIT_SPIN_US", "ROW_SORT")


def issuer_policy(result, configs, *, required=False, chain_routes=None, wait_spin_us=None):
    """D settings only describe the issuer in direct mode. Keep older captures readable as a pair."""
    settings = result["client_settings"]
    new_fields = ("chain_routes", "wait_spin_us", "pid")
    if not (required or chain_routes is not None or wait_spin_us is not None
            or any(k in settings for k in BW16_FACTORS) or any(k in c for c in configs for k in new_fields)):
        return {}
    check(all(k in settings for k in BW16_FACTORS) and all(k in c for c in configs for k in new_fields),
          "missing BW16 switches or old issuer binary")
    versions = {tuple(c[k] for k in new_fields) for c in configs}
    check(len(versions) == 1, "mixed issuer processes or completion policies")
    routes, wait, pid = versions.pop()
    check(routes in (0, 1) and 0 <= wait <= 1000 and pid > 0, "invalid issuer policy")
    client = result["config"]["mode"] == "client"
    client_pid = result.get("clock", {}).get("client_pid", 0)
    check(client_pid > 0 and (pid == client_pid) == client, "issuer PID does not match Client/Worker role")
    check((settings["CHAIN_ROUTES"], settings["WAIT_SPIN_US"]) == ((routes, wait) if client else (0, 0)),
          "completion switches must be applied on the issuer only")
    check((chain_routes is None or chain_routes == routes) and (wait_spin_us is None or wait_spin_us == wait),
          "unexpected issuer policy")
    return dict(chain_routes=routes, wait_spin_us=wait, issuer_pid=pid)


def poll_geometry(result, configs, shards):
    settings, cfg = result["client_settings"], result["config"]
    r = cfg["exact_rails"]
    keys = {(a, b) for a in range(r) for b in range(shards)}
    check(keys == configs.keys() and len({c["cpu"] for c in configs.values()}) == r * shards,
          "missing poller or shared poll CPU")
    shape = {(c["batch_override"], c["spin"], c["spin_us"], c["ordered"], c["stats"], c["cqe_runs"])
             for c in configs.values()}
    check(len(shape) == 1, "mixed poller settings")
    batch, spin, spin_us, ordered, stats, runs = shape.pop()
    policies = {c.get("order_bits", 7 if c["ordered"] else 0) for c in configs.values()}
    check(len(policies) == 1, "mixed WR policy")
    bits = policies.pop()
    check(0 <= bits <= 7 and (ordered or not bits), "invalid WR policy")
    if cfg["mode"] == "client":
        check(bits == settings.get("ORDER_BITS", 7 if ordered else 0), "issuer WR policy mismatch")
        check(runs == settings["CQE_RUNS"] and stats == int(settings["URMA_POLL_STATS"])
              and ordered == settings.get("ORDERED", 0), "D completion switches do not match issuer")
        check(batch == int(settings["URMA_POLL_BATCH"]) and spin == int(settings["URMA_POLL_SPIN"])
              and spin_us == int(settings.get("URMA_POLL_SPIN_US", 32)), "D settings do not match issuer")
    out = dict(poll_batch_override=batch, spin=spin, spin_us=spin_us, ordered=ordered, stats=stats, cqe_runs=runs)
    if "ORDER_BITS" in settings or any("order_bits" in c for c in configs.values()):
        out["order_bits"] = bits
    return out


def add_poller(configs, line, shards):
    c = fields(line, "[URMA_POLL_CONFIG]")
    key = c["rail"], c["shard"]
    check(c["shards"] == shards and c["cpu"] >= 0 and c["pin_ok"] == 1 and key not in configs,
          "unverified or repeated JFC poller")
    configs[key] = c


def audit(result, lines, shards, *, pinned=False, counters=False, chain_routes=None, wait_spin_us=None):
    cfg, settings = result["config"], result["client_settings"]
    r, j, pipe = cfg["exact_rails"], settings["JETTIES"], settings["SQ_PIPELINE"]
    check(result["status"] == "pass" and cfg["traced"] and settings["QUEUE_STATS"]
          and cfg["inline"] and cfg["transport"] == "read" and cfg["require_issuer_config"]
          and cfg["mode"] in ("client", "worker") and 1 <= shards <= j <= 8 and 1 <= r <= 4
          and cfg["burst"] == cfg["submitters"] == result.get("processes", 1) == 1,
          "expected one verified READ per window")
    if cfg["mode"] == "client":
        check(settings["JFC_SHARDS"] == shards, "D did not request this configuration")
    elif settings["JFC_SHARDS"] != 1:
        raise ValueError("proxy mode must leave the D pollers unchanged")
    check(pipe or not pinned, "dedicated issuers require independent pipelines")
    configs, batches, extra, totals = {}, defaultdict(list), [], []
    for line in lines:
        check("[URMA_NATIVE_READ_QUEUE_INCOMPLETE]" not in line and "[URMA_POLL_ERROR]" not in line,
              "incomplete capture or failed poll")
        if "[URMA_POLL_CONFIG]" in line:
            add_poller(configs, line, shards)
        elif "[URMA_POLL_TOTAL]" in line:
            totals.append(line)
        elif "[URMA_NATIVE_READ_QUEUE]" in line:
            q = fields(line, "[URMA_NATIVE_READ_QUEUE]")
            batches[q["batch"]].append((q, line))
            extra.append(line)
        elif "[URMA_NATIVE_READ_ROUTES]" in line:
            extra.append(line)
    keys = set(configs)
    shape = poll_geometry(result, configs, shards)
    policy = issuer_policy(result, configs.values(), chain_routes=chain_routes, wait_spin_us=wait_spin_us)
    check(not counters or shape["stats"], "poll statistics were disabled")
    warm = cfg["warmup"]
    n = cfg["windows"]
    check(len(result["samples"]) == n and n > 0 and len(batches) == warm+n
          and max(batches)-min(batches)+1 == len(batches), "mixed or missing batches")
    wrs, posts, placement = Counter(), Counter(), {}
    for pos, seq in enumerate(sorted(batches)):
        entries = batches[seq]
        rows = [q for q, _ in entries]
        load = Counter((q["rail"], q["shard"]) for q in rows)
        check(keys == set(load) and all(sum(load[a,b] for b in range(shards)) == j for a in range(r)),
              "missing SQ or inactive JFC")
        check(j != shards or max(load.values()) == 1, "not one JFC per SQ")
        for q in rows:
            pair = q["rail"], q["jetty"]
            check(placement.setdefault(pair,q["shard"]) == q["shard"], "a live SQ changed JFC")
        if pos < warm:
            continue
        s = result["samples"][pos-warm]
        m = s["native"]
        check(len(s["call_ns"]) == m["batches"] == 1 and m["wrs"] == m["completed"]
              and m.get("rpc_calls",0) == int(cfg["mode"]=="worker")
              and not any(m.get(k,0) for k in ("binds","refreshes","rpc_write_batches")), "unexpected control")
        queue_totals([line for _,line in entries], 1, m["wrs"], m["posts"], r*j, pipe)
        for q in rows:
            key = f'{q["rail"]}/{q["shard"]}'
            wrs[key] += q["wrs"]
            posts[key] += q["posts"]
    out = dict(contexts=r, jetties_per_context=j, shards_per_context=shards, windows=n,
               **shape, **policy,
               timed_wrs=wrs, timed_posts=posts, max_min_wr_ratio=max(wrs.values())/min(wrs.values()))
    bounds = result["client_counter_bounds"]
    before, after = bounds["before"], bounds["after"]
    check(before.keys() == after.keys() and "rpc_calls" in before, "missing client counters")
    observed = {}
    for key in before:
        a, b = before[key], after[key]
        if a is None or b is None:
            observed[key] = None
            continue
        change = sum(w["native"].get(key, 0) for w in result["samples"])
        check(0 <= a <= b and b-a == change, "SDK counters do not match the recorded windows")
        observed[key] = change
    out["client_counter_deltas"] = observed
    out["client_rpc_count_verified"] = observed["rpc_calls"] is not None
    if pipe:
        out["pipeline"] = audit_routes(result, extra, pinned)
    if counters:
        report = poll_deltas(totals)
        check(report["evidence"] == "poll_deltas" and report["rails"].keys() == wrs.keys(),
              "mismatched JFC totals")
        for entry in report["rails"].values():
            d = entry["delta"]
            check((shape["cqe_runs"] or not d["run_cqes"]) and d["cqes"] > 0 and 0 <= d["run_cqes"] <= d["cqes"], "no usable poll interval")
            entry.update(run_fraction=d["run_cqes"]/d["cqes"],
                         active_poll_ns_per_cr=d["active_poll_ns"]/d["cqes"],
                         dispatch_ns_per_cr=d["dispatch_ns"]/d["cqes"])
        out["process_snapshot_intervals_not_timed_windows"] = report["rails"]
    return out


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("result", type=Path)
    p.add_argument("log", type=Path)
    p.add_argument("--shards", required=True, type=int)
    p.add_argument("--pinned", action="store_true")
    p.add_argument("--counters", action="store_true")
    p.add_argument("--chain-routes", type=int, choices=(0, 1), help="expected on the issuing process")
    p.add_argument("--wait-spin-us", type=int, help="expected on the issuing process")
    args = p.parse_args()
    digest = sha256()

    def lines():
        with args.log.open("rb") as f:
            for line in f:
                digest.update(line)
                yield line.decode(errors="replace")
    data = args.result.read_bytes()
    summary = audit(json.loads(data), lines(), args.shards, pinned=args.pinned, counters=args.counters,
                    chain_routes=args.chain_routes, wait_spin_us=args.wait_spin_us)
    print(json.dumps(summary | dict(log_sha256=digest.hexdigest(), result_sha256=sha256(data).hexdigest()),
                     allow_nan=False))
