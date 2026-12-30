"""Match one endpoint's checked URMA reads to preplanned and complete indexed READ calls."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
from types import SimpleNamespace

from bw5_native import check
from bw6_evidence import collect
from bw12_ds import SHAPES
from bw13_completion import fields
from bw14_scope import distribution, summarize_scope

HERE = Path(__file__).resolve().parent
# SQ, submitters, WR/chain, global outstanding WR budget, JFS
CASES = {"q2": (2, 2, 128, 512, 4096), "q4": (4, 4, 128, 1024, 4096),
         "q4c64": (4, 4, 64, 1024, 4096), "q4c64w": (4, 4, 64, 512, 4096),
         "q4d384": (4, 4, 128, 1536, 4096), "q8": (8, 4, 128, 2048, 4096),
         "base": (1, 1, 32, 512, 4096), "long": (1, 1, 128, 512, 4096),
         "deep": (1, 1, 128, 2048, 4096), "j4": (4, 1, 128, 2048, 4096),
         "j8": (8, 1, 128, 2048, 4096), "p1t": (4, 2, 128, 2048, 4096)}


def command(a, env):
    j, t, chain, budget, jfs = CASES[a.geometry]
    alias = a.path
    check(re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]{0,19}", alias), "one endpoint alias required")
    ds = [sys.executable, "-B", str(HERE/"bw12_ds.py")]
    if a.action == "env":
        issuer = a.role == ("D" if a.mode == "client" else "A")
        cmd = ds + ["env", "--config", env["CFG_RAW"], "--paths", alias, "--mode", a.mode,
                    "--role", a.role, "--policy", "pinned" if t > 1 else "serial", "--queues", j,
                    "--threads", t, "--chain", chain, "--budget", budget, "--depth", budget//chain,
                    "--limit", budget//j, "--jfs", jfs, "--poll-batch", 64, "--poll-spin", 2,
                    "--jfc-shards", j, "--poll-cpus", a.poll_cpus]
        teams = getattr(a, "pipeline_teams", 1)
        check(teams == 1 or (t > 1 and issuer), "multiple teams require a pinned issuer")
        if t > 1 and issuer:
            cmd.extend(["--issue-cpus", a.issue_cpus, "--pipeline-teams", teams])
        for key in ("row_mask","bound_plan","auto_fused","fused_plan","fast_rows","row_sort","chain_routes","lazy_wake","wr_template","cqe_runs"):
            if getattr(a,key,False):
                cmd.append("--"+key.replace("_","-"))
        cmd.extend(["--wait-spin-us", getattr(a,"wait_spin_us",0)])
        if a.diag:
            cmd.extend(["--trace", "--poll-stats"])
        return list(map(str,cmd))

    requests, per, pages = SHAPES[a.shape]
    n = requests * per
    check(n >= j*chain and 2 <= a.windows <= (64 if a.rotating else 1024),
          "insufficient rows for selected SQ count, or invalid window count")
    if a.action == "raw":
        trial, side = a.trial, env["SIDE"]
        check(trial > 0 and side in ("A","B"), "positive trial and side A or B required")
        cmd = [sys.executable, "-B", str(HERE/"bw5_native.py"), "--binary", env["PROBE"],
               "--config", env["CFG_RAW"], "--port", env["PORT"], "--priority", env["PRIORITY"],
               "--side", side, "--paths", alias, "--trial", trial, "--route", "ctp",
               "--pattern", "sorted", "--requests", requests, "--pages", pages, "--rows", n,
               "--steps", a.windows, "--bytes", 584, "--jettys", j, "--issuers", t,
               "--depth", budget, "--chain", chain, "--jfs", jfs, "--jfc", a.jfc,
               "--poll", 64, "--placement", "first-touch", "--memory",
               "--out", Path(env["RAW"])/f"t{trial}-{side}"]
        if requests*pages*64*584 > 109051904:
            check(requests*pages*64*584 <= (1<<28), "raw sparse probe working set exceeds 256 MiB")
            cmd += ["--pool", 256 << 20]
        if not a.rotating:
            cmd.append("--reuse")
        if not a.stock:
            cmd.append("--ds-jfs")
        if not a.run:
            cmd.append("--plan-only")
        return list(map(str,cmd))
    check(env.get("BW14_MATCH") == alias+"/"+a.geometry, "source the matching D env")
    check(not a.rotating or a.stage == "indexed", "prebuilt plan requires a fixed input")
    check(a.stage != "plan-abba" or env.get("DS_NATIVE_READ_TRACE","0") == "0",
          "measure ABBA on uninstrumented endpoints")
    cmd = ds + [a.action, a.shape, "--windows", a.windows, "--cycle", a.windows if a.rotating else 1,
                "--stage", a.stage]
    for key in ("memory_mib", "template_mib"):
        if getattr(a, key, None):
            cmd.extend(["--"+key.replace("_","-"), getattr(a,key)])
    if a.action == "run":
        cmd.extend(["--out", a.out])
    return list(map(str,cmd))


def order_tag(cfg):
    import numpy as np
    from indexed_bandwidth import plans
    # Independently reconstruct wire order from the CPU oracle's verified compact spans.
    tag = 14695981039346656037
    for step in range(cfg["cycle_windows"]):
        [[task]] = plans(SimpleNamespace(**cfg), step, hashlib.sha256())
        loc = task.expected_spans.reshape(-1,2,3)[:,0,0]
        check(np.array_equal(np.sort(loc), np.arange(len(loc))*584), "non-bijective compact plan")
        for slot, pos, _ in task.rows[np.argsort(loc)].tolist():
            tag = ((tag ^ (slot*cfg["pages"]*64+pos))*1099511628211) & ((1<<64)-1)
    return f"{tag:016x}"


def verify_issuer(block, polls):
    from bw13_completion import issuer_policy
    expected = block["bw18_issuer"]
    issuer_policy(block, polls, required=True, chain_routes=expected["chain_routes"],
                  wait_spin_us=expected["wait_spin_us"])
    check(all(f["cqe_runs"] == expected["cqe_runs"] for f in polls), "issuer CQE policy mismatch")


def check_pair(raw, block, log):
    c, s, r = block["config"], block["client_settings"], raw["config"]
    j, t, chain, budget, jfs = CASES[block["bw14_match"].split("/")[1]]
    check(block["bw14_match"].split("/")[0] == r["paths"] and c["exact_rails"] == 1
          and c["transport"] == r["op"] == "read" and c["inline"] and c["verify_compact"]
          and c["require_issuer_config"] and c["schedule"] == "batches"
          and (c["layout"], c["pattern"], r["pattern"]) == ("interleaved","scatter","sorted")
          and r["tool"] == "sparse" and r["route"] == "ctp" and r.get("ds_jfs")
          and r["bytes"] == 584 and not (r["replay"] or r["split"] or r["gap"] or c["gap"])
          and r["burst"] == r["group"] == c["burst"] == 1
          and not (c["traced"] or c["adaptive"] or c["plan_trace"] or r["trace"] or r["provider_perf"]
                   or r.get("queue_stats") or s.get("PROFILE") or s.get("SCOPE") or s.get("ORDERED"))
          and r["perf"] == "off", "wrong endpoint, layout or instrumentation for matched run")
    check((r["requests"],r["rows"],r["pages"],r["steps"]) ==
          (c["requests"],c["requests"]*c["rows"],c["pages"],c["windows"])
          and c["cycle_windows"] == (1 if r["reuse"] else r["steps"]), "different input trace or rotation")
    check((r["jettys"], r["issuers"], r["chain"], r["depth"], r["jfs"]) ==
          (s["JETTIES"], s["SUBMITTERS"], c["chain"], s["WR_BUDGET"], s["JFS_DEPTH"]) ==
          (j, t, chain, budget, jfs) and s["SQ_WR_LIMIT"] == budget//j and c["depth"] == budget//chain
          and r["poll"] == 64 and c["events"] == 3, "different submission geometry")
    counts = raw["aggregate"]["totals"]
    check(all(counts[k] == block["totals"][k] for k in ("bytes", "wrs", "posts"))
          and counts["wrs"] == r["rows"] * r["steps"] and counts["posts"]*chain == counts["wrs"]
          and counts["useful_bytes"] == counts["bytes"] == 584*counts["wrs"]
          and all(x["native"]["wrs"] == r["rows"] and x["native"]["posts"]*chain == r["rows"]
                  and x["native"].get("observed_jetty_sum") == j for x in block["samples"]),
          "different effective WR, post, SQ or useful byte counts")
    sq = [fields(line, "[URMA_NATIVE_READ_JFS]") for line in log.splitlines() if "[URMA_NATIVE_READ_JFS]" in line]
    polls = [fields(line, "[URMA_POLL_CONFIG]") for line in log.splitlines() if "[URMA_POLL_CONFIG]" in line]
    expected = block.get("bw18_issuer")
    if expected is not None:
        verify_issuer(block, polls)
    record, = raw["A"]["results"]
    check({f["shard"] for f in sq} == {f["shard"] for f in polls} == set(range(j))
          and record["actual_priority"] == r["priority"] and record["jfs_depth"] == jfs
          and record["jfc_depth"] == r["jfc"] and s["JFC_SHARDS"] == (j if c["mode"] == "client" else 1)
          and len(polls) == j
          and all(f["jfs"] == record["jfs_depth"] and f["jfc"] == record["jfc_depth"]
                  and f["priority"] == record["actual_priority"] and f["max_sge"] == 13
                  and f["bound"] == f["multi_path"] == f["rm"] == 1
                  and f["err_timeout"] == f["lock_free"] == 0 and f["ordered"] == record.get("resources", {}).get("order_type", 0) for f in sq)
          and all(f["shards"] == j and f["batch_override"] == 64 and f["pin_ok"] == 1
                  and f["rail"] == 0 and f["spin"] == 2 and f["stats"] == 0 and f["cqe_runs"] == (expected["cqe_runs"] if expected else s.get("CQE_RUNS",0)) for f in polls),
          "confirm actual JFS/JFC/priority, poll CPU binding and batch in the isolated issuer startup log")
    return order_tag(c)


def abba(data):
    blocks = data["blocks"]
    check(data["status"]=="pass" and data["experiment"]=="prepared-abba"
          and len(blocks) == 4 and data["admission"]["calls"]["prebind"] == blocks[0]["config"]["requests"] and
          [b["config"].get("prepared",False) for b in blocks] == [True, False, False, True],
          "incomplete one-session plan crossover")
    first = blocks[0]
    last = 0
    reports = []
    for block in blocks:
        cfg = block["config"]
        check(cfg["cycle_windows"] == 1 and not cfg["traced"] and not block["client_settings"].get("PROFILE")
              and (cfg | {"prepared":False}) == (first["config"] | {"prepared":False})
              and block["client_settings"] == first["client_settings"]
              and block["trace_sha256"] == first["trace_sha256"] and block.get("bw14_match")==first.get("bw14_match")
              and block["clock"]["begin_monotonic_ns"] >= last
              and all(block["totals"].get(k) == first["totals"].get(k) for k in ("bytes","wrs","posts","completed")),
              "trace, timing or submission changed within ABBA")
        last = block["clock"]["end_monotonic_ns"]
        reports.append(summarize_scope(block))
    a, b, c, d = [r["calls"]["mean_us"] for r in reports]
    cpu = [r["d_process"]["dispatch_to_join"]["mean_us"] for r in reports]
    return dict(blocks=[{k:r[k] for k in ("stage","call_GBps","calls","sdk_rpc_delta","d_process",
                                          "entire_harness_GBps","sdk_duty")} for r in reports],
                indexed_minus_prepared_d_cpu_us=[cpu[1]-cpu[0],cpu[2]-cpu[3]],
                indexed_minus_prepared_us=[b-a,c-d], mean_delta_us=(b+c-a-d)/2,
                one_time_plan_us=[blocks[i]["clock"]["one_time_plan_ns"]/1000 for i in (0,3)])


def compare(a):
    data = json.loads(a.result.read_bytes())
    if data.get("experiment") == "prepared-abba":
        result = abba(data)
        blocks = data["blocks"]
    else:
        diagnostic = data["client_settings"].get("SCOPE")
        log = a.issuer_log.read_text(errors="replace") if diagnostic and a.issuer_log else None
        result = summarize_scope(data, log)
        blocks = [data]
    if not a.raw_a:
        return result
    check(a.raw_b and a.issuer_log, "both raw endpoints and DS JFS audit required")
    raw = collect(a.raw_a, a.raw_b, 0, 0)
    log = a.issuer_log.read_text(errors="replace")
    tags = [check_pair(raw,b,log) for b in blocks]
    for path in (a.raw_a, a.raw_b):
        text = (path/"local-0.log").read_text(errors="replace")
        check(re.findall(r"^SPARSE_DS_ORDER ([0-9a-f]{16})$", text, re.M) == [tags[0]], "different row order")
    check(len(set(tags)) == 1, "block input drift")
    times = raw["A"]["streams"][0]["elapsed_ns"]
    avg = sum(times)/len(times)
    views = result["blocks"] if "blocks" in result else [result]
    raw_rate = raw["aggregate"]["useful_GBps"]
    ratios = [v["call_GBps"]/raw_rate for v in views]
    return dict(raw_issuer_cpu_ns_per_wr=raw["aggregate"]["cpu_ns_per_wr"],
                call_to_raw_active_fraction=ratios,
                logical_order=tags[0], raw_shape=raw["shape_sha256"],
                raw=distribution(times), raw_active_GBps=raw["aggregate"]["useful_GBps"],
                raw_series_GBps=raw["aggregate"]["series_GBps"], ds=result,
                call_minus_raw_mean_us=[(b["elapsed_ns"]/len(times)-avg)/1000 for b in blocks],
                limitations="same logical offsets and enqueue geometry; separate allocations and completion scheduling")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for op in ("env","raw","plan","run"):
        q = sub.add_parser(op)
        q.add_argument("path")
        q.add_argument("geometry", choices=CASES)
        if op == "env":
            q.add_argument("mode", choices=("client","worker"))
            q.add_argument("role", choices=("A","B","D"))
            q.add_argument("--poll-cpus", required=True)
            q.add_argument("--issue-cpus", default="")
            q.add_argument("--pipeline-teams", type=int, default=1, help="issuer only, CPU order is team then rank")
            q.add_argument("--diag", action="store_true")
            q.add_argument("--wait-spin-us",type=int,default=0)
            for name in ("row-mask","bound-plan","auto-fused","fused-plan","fast-rows","row-sort","chain-routes","lazy-wake","wr-template","cqe-runs"):
                q.add_argument("--"+name,action="store_true")
            continue
        q.add_argument("shape", choices=("small","medium","large","half","fixed4","fixed16","fixed32","fixed64") if op=="raw" else SHAPES)
        q.add_argument("--windows", type=int, default=64)
        q.add_argument("--rotating", action="store_true")
        if op == "raw":
            q.add_argument("trial", type=int)
            q.add_argument("--jfc", type=int, required=True)
            q.add_argument("--stock", action="store_true")
            q.add_argument("--run", action="store_true")
        else:
            q.add_argument("--memory-mib", type=int)
            q.add_argument("--template-mib", type=int)
            q.add_argument("--stage", choices=("indexed","prepared","plan-abba"), default="indexed")
        if op == "run":
            q.add_argument("--out", type=Path, required=True)
    q = sub.add_parser("compare")
    q.add_argument("result", type=Path)
    q.add_argument("--raw-a", type=Path)
    q.add_argument("--raw-b", type=Path)
    q.add_argument("--issuer-log", type=Path)
    a = parser.parse_args()
    if a.action == "compare":
        print(json.dumps(compare(a), indent=2, allow_nan=False))
        return
    cmd = command(a,os.environ)
    if a.action == "env":
        print(subprocess.check_output(cmd, text=True), end="")
        policy = dict(cqe_runs=int(a.cqe_runs), chain_routes=int(a.chain_routes), wait_spin_us=a.wait_spin_us,
                      lazy_wake=int(a.lazy_wake), wr_template=int(a.wr_template))
        print("export BW18_ISSUER=" + shlex.quote(json.dumps(policy, sort_keys=True)))
        print("export DS_NATIVE_READ_JFS_AUDIT=1 BW14_MATCH=" + shlex.quote(a.path+"/"+a.geometry))
        print("export DS_NATIVE_READ_PROFILE={0} DS_NATIVE_READ_SCOPE={0}".format(int(a.diag)))
    else:
        if getattr(a, "stage", None) == "prepared":
            os.environ["DS_NATIVE_READ_PLAN_TRACE"] = "0"
        os.execv(cmd[0], cmd)


if __name__ == "__main__":
    main()
