"""Plan, register and replay BW18 B089 application evidence. Only local paths go in the ledger."""
import argparse
from collections import defaultdict
import json
import os
from pathlib import Path
import re
import sys

import bw18_sdk as sdk
from bw5_native import check

INPUTS = {"match":"D.json issuer.log raw-A-dir raw-B-dir", "diag":"D.json issuer.log",
          "batch":"D.json", "routes":"D.json issuer.log", "pool":"startup.log map.json", "cpu":"D.json A.cpu B.cpu",
          "pmu":"D.json A.cap B.cap", "rows":"rows-dir", "extent":"extent.json",
          "adapter":"one or three mode-N.json", "fault":"fault.json"}
MANUAL = ["loaded_versions_and_pool_identity", "physical_port_attribution", "partial_delayed_disconnect_recovery",
          "perf_spe_bpf_ftrace", "optimization_holdout_and_regressions"]


def plan():
    yield "fault/client/untrusted", 1
    for role in "ABD":
        for page in ("base","huge:2","huge:1024"):
            yield f"pool/{role}/{page}", 1
    for mode in ("worker","client"):
        for g in ("deep","long","p1t","multi"):
            yield f"screen/{mode}/large/{g}", 1
        yield f"screen/{mode}/small/any", 1
        for shape in ("small","large"):
            yield f"rotate/{mode}/{shape}", 1
            yield f"score/{mode}/{shape}", 3
            for stage in ("indexed","prepared"):
                yield f"diag/{mode}/{shape}/{stage}", 1
            yield f"cpu/{mode}/{shape}", 1
        yield f"pmu/{mode}/large", 1
        for shape in ("small","medium","batch","capacity80"):
            for pattern in ("scatter","random","hot","mixed"):
                yield f"batch/{mode}/{shape}/{pattern}", 1
        for shape in ("small","capacity80"):
            yield f"holdout/{mode}/{shape}", 1
        for group in ("same","cross"):
            yield f"rails/{mode}/batch/{group}", 1
        yield f"routes/{mode}/batch", 1
        for layout, pattern, n in (("interleaved","scatter",8),("interleaved","scatter",512),
                                   ("c4","scatter",512),("interleaved","hot",512),("interleaved","mixed",512)):
            yield f"rows/{mode}/{layout}/{pattern}/{n}", 1
        for size, concurrent, pattern in ((64,2,"mixed"),(640,2,"cold"),(10240,1,"mixed")):
            yield f"extent/{mode}/{size}/{concurrent}/{pattern}/normal", 1
        if mode == "client":
            yield "extent/client/64/2/mixed/commit-bind", 1
        for fault in ("stale","revoked"):
            yield f"fault/{mode}/{fault}", 1
        yield f"adapter/{mode}/sdk/probe/none", 1
        for framework in ("vllm","sglang"):
            for phase, write in (("smoke","append"),("paired","append"),("paired","frozen"),("rollover","append")):
                yield f"adapter/{mode}/{framework}/{phase}/{write}", 1


def classify(kind, row):
    if kind == "pool":
        return f"pool/{row['role']}/{row['page']}"
    key = f"{kind}/{row['mode']}"
    if kind == "fault":
        return f"{key}/{row['case']}"
    if kind == "rows":
        return f"{key}/{row['layout']}/{row['pattern']}/{row['cycles']}"
    if kind == "adapter":
        return f"{key}/{row['framework']}/{row['phase']}/{row['writeback']}"
    if kind == "extent":
        check(row["steps"] >= 128 and row["extent_pages"] == 64, "need 128 steps across two seals with extent 64")
        suffix = "commit-bind" if row["commit_bind"] else "normal"
        return f"{key}/{row['mib']}/{row['concurrency']}/{row['pattern']}/{suffix}"
    mode, shape = row["mode"], row["shape"]
    if kind == "match":
        phase, g = row["phase"], row["geometry"]
        if phase == "screen":
            group = "any" if shape == "small" else "multi" if g in ("q4","q4d384","q8") else g
            return f"screen/{mode}/{shape}/{group}"
        return f"{phase}/{mode}/{shape}"
    if kind == "batch":
        check(row["layout"] == "interleaved", "use row_decode for split C4")
        if row["rails"] > 1:
            check(row["pattern"] == "scatter" and row["seed"] == 2026, "use matched scatter for R2")
            check(row["rails"] == 2 and row["same_device_eids"] in ("0","1"), "need R2 EID policy")
            group = "same" if row["same_device_eids"] == "1" else "cross"
            return f"rails/{mode}/{shape}/{group}"
        if row["seed"] != 2026:
            check(row["pattern"] == "random" and row["windows"] == 1024, "use random 1024 for holdout")
            return f"holdout/{mode}/{shape}"
        return f"batch/{mode}/{shape}/{row['pattern']}"
    if kind == "diag":
        return f"{key}/{shape}/{row['stage']}"
    if kind == "cpu":
        check(row["stage"] == "indexed" and row["windows"] == 1024, "need 1024 indexed CPU windows")
    return f"{key}/{shape}"


def inspect(item):
    kind = item["kind"]
    paths = [Path(x) for x in item["inputs"]]
    check(kind in INPUTS and (len(paths) in (1,3) if kind == "adapter"
          else len(paths) == len(INPUTS[kind].split())), "wrong input count")
    if kind == "pool":
        row = sdk.pool(paths, **item["target"])
    elif kind in ("fault","adapter","rows","extent"):
        import bw18_flow
        row = bw18_flow.inspect(kind, paths)
    elif kind == "pmu":
        row = sdk.pmu(paths, item["skew_ms"])
    else:
        data = json.loads(paths[0].read_bytes())
        if kind == "cpu":
            import bw18_cpu
            sdk.control(data)
            row = bw18_cpu.inspect(paths)
            row.update(profile=sdk.profile(data), trace=data["trace_sha256"])
        elif kind == "match":
            row = sdk.matched(paths, data)
        elif kind == "routes":
            row = sdk.routes(data, paths[1].read_text(errors="replace"))
        elif kind == "diag":
            row = sdk.diagnose(data, paths[1].read_text(errors="replace"))
        else:
            row = sdk.pressure(data)
    if kind in ("match","diag","batch","routes"):
        row.update(sdk.lifecycle(data))
    case = classify(kind, row)
    files = paths
    if kind == "rows":
        files = [paths[0]/order/(arm+".json") for order in ("ab","ba") for arm in ("native_rows","indexed")]
    if kind == "match":
        files = paths[:2] + [root/name for root in paths[2:] for name in ("summary.json","local-0.log")]
    hashes = [sdk.sha(p) for p in files]
    check(len(set(hashes)) == len(hashes), "reused file within one trial")
    result = dict(case=case, kind=kind, sha256=hashes, metrics=row)
    if kind == "pool":
        result["map_source"] = sdk.fingerprint(str(paths[1].resolve()))
    return result


def register(root, label, item):
    check(re.fullmatch("[A-Za-z0-9][A-Za-z0-9_.-]{0,62}", label), "use a non-sensitive trial alias")
    row = inspect(item)
    root.mkdir(parents=True, exist_ok=True)
    with (root/(label+".json")).open("x") as f:
        json.dump(dict(item, sha256=row["sha256"]), f, allow_nan=False)
    return dict(trial=label, case=row["case"], required=row["case"] in dict(plan()))


def keys(row):
    kind, r = row["kind"], row["metrics"]
    for digest in row["sha256"] if kind in ("rows","adapter","cpu","pmu") else row["sha256"][:1]:
        yield "file", digest
    if kind == "match":
        for field in ("raw_trial","raw_log","d_session"):
            yield field, r[field]
    if kind == "pool":
        yield "map_file", row["map_source"]
    if kind == "cpu":
        yield "cpu_trial", r["trial"]


def comparison(records, trials, cases, mode, shape):
    first = records[trials[0]]["metrics"]
    out = dict(mode=mode, shape=shape, trials=trials, geometry=first["geometry"], profile=first["profile"], paired=[],
               cpu=[], diagnostic=[])
    for t in trials:
        r = records[t]["metrics"]
        out["paired"].append(dict(trial=t, raw_GBps=r["raw_active_GBps"],
            indexed_minus_prepared_us=r["plan"]["mean_delta_us"],
            call_GBps=[b["call_GBps"] for b in r["blocks"]],
            call_p99_us=[b["calls"]["p99_us"] for b in r["blocks"]],
            fraction_of_matched_raw=[b["matched_fraction"] for b in r["blocks"]]))
    for t in cases[f"cpu/{mode}/{shape}"]:
        r = records[t]["metrics"]
        if (r["profile"], r["trace"]) == (first["profile"], first["trace"]):
            out["cpu"].append(dict(trial=t, **{k:r["cpu"][k] for k in
                ("ns_per_useful_row","ns_per_useful_row_bounds","idle_cores","excess_ns_per_useful_row")}))
    for stage in ("indexed","prepared"):
        for t in cases[f"diag/{mode}/{shape}/{stage}"]:
            r = records[t]["metrics"]
            if r["profile"] == first["profile"]:
                out["diagnostic"].append(dict(trial=t, stage=stage, queue_GBps=r["queue_GBps"],
                    rpc=r["sdk_rpc_delta"], mean_us={k:v["mean_us"] for k,v in r["additive"].items()}))
    return out


def coverage(records, rejected):
    cases = defaultdict(list)
    used = {}
    for trial, row in records.items():
        conflict = next((used[k] for k in keys(row) if k in used), None)
        if conflict is not None:
            rejected.append(dict(trial=trial, reason="duplicate evidence", previous=conflict))
            continue
        used.update({k:trial for k in keys(row)})
        cases[row["case"]].append(trial)
    missing, counts, scores = {}, {}, {}
    mandatory = dict(plan())
    for case, needed in mandatory.items():
        ids = cases[case]
        n = len(ids)
        if case.startswith("score/"):
            groups = defaultdict(dict)
            for t in ids:
                r = records[t]["metrics"]
                groups[r["group"]][r["d_pid_hash"]] = t
            n = max((len(x) for x in groups.values()), default=0)
            scores[case] = [list(x.values()) for x in groups.values()]
        counts[case] = n
        if n < needed:
            missing[case] = needed - n
    links, cards = [], []
    for case, groups in scores.items():
        _, mode, shape = case.split("/")
        if counts[case] < 3:
            continue
        cards.extend(comparison(records,g,cases,mode,shape) for g in groups if len(g) >= 3)
        candidates = [records[g[0]]["metrics"] for g in groups if len(g) >= 3]
        for label in (f"cpu/{mode}/{shape}", f"diag/{mode}/{shape}/indexed", f"diag/{mode}/{shape}/prepared"):
            if not cases[label]:
                continue
            compatible = [r for r in candidates if any(
                r["profile"] == records[t]["metrics"]["profile"] and
                (not label.startswith("cpu/") or r["trace"] == records[t]["metrics"]["trace"]) for t in cases[label])]
            if not compatible:
                links.append(dict(score=case, unmatched=label))
            else:
                candidates = compatible
    for mode in ("client","worker"):
        base = f"batch/{mode}/batch/scatter"
        for wide in (f"rails/{mode}/batch/same", f"rails/{mode}/batch/cross", f"routes/{mode}/batch"):
            if cases[base] and cases[wide] and not {records[t]["metrics"]["trace"] for t in cases[base]}.intersection(
                    records[t]["metrics"]["trace"] for t in cases[wide]):
                links.append(dict(score=base, unmatched=wide))
    for case in mandatory:
        if not case.startswith("adapter/worker/") or "/sdk/" in case:
            continue
        peer = case.replace("/worker/","/client/")
        if cases[case] and cases[peer]:
            hashes = {records[t]["metrics"]["output_sha256"] for t in cases[case]+cases[peer]}
            if len(hashes) != 1:
                links.append(dict(score=case, unmatched=peer, reason="different GPU output"))
    return dict(scope="B089_application_evidence", required_cases=len(mandatory), minimum_runs=sum(mandatory.values()),
                missing=missing, rejected=rejected, unmatched=links, counts=counts, score_groups=scores, comparisons=cards,
                matrix_complete=not (missing or rejected or links), manual_review=MANUAL,
                extra_cases=sorted(set(cases)-mandatory.keys()), records=records)


def audit(root):
    records, rejected = {}, []
    for path in sorted(root.glob("*.json")):
        try:
            item = json.loads(path.read_bytes())
            row = inspect(item)
            check(row["sha256"] == item["sha256"], "evidence changed after registration")
            json.dumps(row, allow_nan=False)
            records[path.stem] = row
        except (ValueError, OSError, KeyError, IndexError, TypeError, AttributeError, ArithmeticError,
                AssertionError, RuntimeError, StopIteration) as exc:
            reason = str(exc) if isinstance(exc, ValueError) and "/" not in str(exc) else type(exc).__name__
            rejected.append(dict(trial=path.stem, reason=reason[:180]))
    return coverage(records, rejected)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="op", required=True)
    sub.add_parser("plan")
    add = sub.add_parser("add")
    add.add_argument("ledger", type=Path)
    add.add_argument("trial")
    add.add_argument("kind", choices=INPUTS)
    add.add_argument("files", nargs="+", type=Path)
    add.add_argument("--skew-ms", type=float)
    for k in ("role","expect","node","size","base","count"):
        add.add_argument("--"+k, type=str if k in ("role","expect") else int, default=1 if k=="count" else None)
    end = sub.add_parser("audit")
    end.add_argument("ledger", type=Path)
    end.add_argument("--details", type=Path)
    a = p.parse_args()
    if a.op == "plan":
        out = dict(required=dict(plan()), inputs=INPUTS, manual_review=MANUAL)
    elif a.op == "add":
        item = dict(kind=a.kind, inputs=[str(p.resolve(strict=True)) for p in a.files], skew_ms=a.skew_ms,
                    target={k:getattr(a,k) for k in ("role","expect","node","size","base","count")})
        out = register(a.ledger, a.trial, item)
    else:
        out = audit(a.ledger)
        records = out.pop("records")
        if a.details:
            with a.details.open("x") as f:
                for k,row in records.items():
                    print(json.dumps(dict(trial=k, **row), allow_nan=False), file=f)
    print(json.dumps(out, indent=2, allow_nan=False))
    return 0 if out.get("matrix_complete", True) else 2


if __name__ == "__main__":
    os.umask(0o077)
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, TypeError, AttributeError, ArithmeticError, AssertionError, RuntimeError) as e:
        sys.exit(f"rejected: {e}")
