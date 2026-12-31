"""Rebuild BW26 site verdicts from local ledgers. A missing observation never becomes a zero."""
import argparse
import json
from pathlib import Path
from types import SimpleNamespace

from bw23_review import digest
import bw25_closeout as previous
import bw26_shape
import bw26_topdown as td
from probe_pd import require


def shapes(root):
    checks = []
    for pattern, batch in (("scatter", 4), ("reuse90", 64), ("scatter", 64)):
        data = bw26_shape.audit(root / f"{pattern}-{batch}")
        require(data["transport"] == "URMA" and data["origin"] == "logical"
                and (data["pattern"], data["batch"]) == (pattern, batch)
                and data["steps"] == 128, "wrong workload or synthetic transport")
        if batch == 4:
            require(data["windows_over_256"] > 0, "missing hot extent coverage")
        checks.append(dict(shape=[pattern, batch], digest=data["digest"], windows=data["windows"],
                           over=data["windows_over_256"], ratios=data["ratios"]))
    return checks


def captured(root, pattern, batch=64):
    reports = list((root / "runtime").glob("*.json"))
    require(len(reports) == 1, "need one original Runtime capture")
    doc = json.loads(reports[0].read_text())
    case = bw26_shape.Case(**doc["case"])
    require((case.batch, case.pattern, case.context, case.seed) == (batch, pattern, 16384, 2027),
            "wrong Runtime workload")
    manifest = bw26_shape.inspect(root / "pairs.npz", case, doc)
    replay = root / "replay"
    require(manifest == json.loads((replay / "input.json").read_text()), "Runtime trace changed")
    result = bw26_shape.audit(replay)
    require(result["transport"] == "URMA" and result["origin"] == "runtime",
            "missing real SDK replay of the Runtime capture")
    return {k: result[k] for k in ("pattern", "batch", "digest", "windows", "differing_steps", "ratios")}


def extra_runtime(root, retained):
    cfg = json.loads((root / "pair.json").read_text())
    pair = root / "pair"
    if not retained and not (pair / "extra").exists():
        return {"required": False}
    def read(label):
        return previous.runtime.round_report(pair, cfg["group"], cfg["index"], cfg["variant"], label)
    hold, extra = read("hold"), read("extra")
    require(extra["policy"] == hold["policy"] and extra["runs"][0]["start"] > hold["runs"][-1]["stop"],
            "extra Runtime round must use the frozen profiles after the holdout")
    return {k: extra[k] for k in ("seed", "active", "ratios")}


def extra_sdk(root):
    base = root / "sdk"
    saved = json.loads((base / "decision.json").read_text())
    for batch in saved["batches"].values():
        require([r["seed"] for r in batch["runs"]] == [2027, 2027, 2027, 3037], "wrong SDK seeds")
    if not saved["retain_all"] and not (root / "extra").exists():
        return {"required": False}
    legs = ("a1", "b1", "b2", "a2")
    result = previous.sdk.sdk(SimpleNamespace(
        round=[[base / name / leg for leg in legs] for name in previous.runtime.ROUND[:3]],
        holdout=[root / "extra" / "r1" / leg for leg in legs], profiles=saved["profiles"],
        batch=[int(b) for b in saved["batches"]], windows=128, context=131072))
    for batch in result["batches"].values():
        require(batch["runs"][-1]["seed"] == 4109, "unexpected extra SDK workload")
    return dict(seed=4109, within_limits=result["retain_all"], sha=digest(result))


def check(args):
    report = previous.check_site(args)
    failures = report["missing"]

    def run(name, fn):
        try:
            report["checks"][name] = fn()
        except (OSError, KeyError, ValueError, RuntimeError, TypeError, IndexError, ArithmeticError) as err:
            reason = str(err)[:180] if isinstance(err, RuntimeError) else type(err).__name__
            failures.append(dict(section=name, reason=reason))

    def diagnostics(name, directories, mode, case, kinds):
        data = td.audit(directories, "runtime" if mode else "sdk", case, kinds)
        if mode:
            require(data["shape"]["mode"] == mode, "wrong diagnostic placement")
        if data["status"] != "pass":
            failures.append(dict(section=name, reason={k: data[k] for k in ("missing","gaps","limited_symbols")}))
        return dict(sha=digest(data), shape=data["shape"], coverage=data["status"])

    electric = args.site == "electric"
    run("topdown", lambda: diagnostics("topdown", args.diag, "remote" if electric else None,
                                      args.case, previous.system.DEFAULT.split(",")))
    if electric:
        def paired_cpu():
            common = ["threads", "stat", "cpu", "cache"]
            local = diagnostics("local", args.local, "local", args.local_case, common)
            pinned = diagnostics("pinned", args.pinned, "pinned", args.pinned_case, common)
            a, b = local["shape"], pinned["shape"]
            require(all(a[k] == b[k] for k in ("batch", "topk", "hot_rows", "pattern", "seed",
                                                "steps", "context", "row_bytes")), "unpaired CPU traces")
            return dict(local=local, pinned=pinned)

        def physical_limit():
            cfg = json.loads((args.root / "capacity-config.json").read_text())
            require(cfg.get("control") == 26 and cfg.get("allocator") == "vllm" and cfg["limit_mib"] == 16384,
                    "need vLLM allocator and BW26 external memory controller at 16 GiB")
            return dict(controller=26, allocator="vllm")

        def matrix():
            data = previous.runtime.matrix(args.root / "final", ["smoke", "batch", "mixed", "pressure", "boundary"])
            require(data["count"] == 54, "incomplete matrix")
            for x in data["rows"]:
                require(len(x["outliers"]) == 6 and x["cpu_total_ns"] > 0 and x["onload_total_ns"] > 0,
                        "missing step, CPU or onload timing")
                if x["mode"] == "remote" and x["pattern"] != "seal":
                    require(x["read_bytes"] and x["wrs"] and x["posts"] and
                            not (x["binds"] or x["refreshes"] or x["bind_rpc_calls"] or x["read_rpc_calls"]),
                            "incomplete or cold READ")
                    require(x["evidence"]["index_before"].get("client_ranges"), "missing physical interval policy")
                if x["batch"] >= 64 and x["pattern"] != "seal":
                    require(not x["evidence"]["inactive"], "inactive large batch path")
            return dict(checked=len(data["rows"]), sha=digest(data))

        run("extra", lambda: extra_runtime(args.root, report["checks"]["pair"]["retain"]))
        run("capture_focus", lambda: captured(args.root / "actual-focus-15", "reuse90"))
        run("capture_pressure", lambda: captured(args.root / "actual-pressure-5", "scatter"))
        run("cpu_pair", paired_cpu)
        run("capacity_policy", physical_limit)
        run("runtime_checks", matrix)
    else:
        run("extra", lambda: extra_sdk(args.root))
        run("shape", lambda: shapes(args.root / "shape"))
    report.update(schema="bw26", status="gap" if failures else "verified")
    return report


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("site", choices=["optical", "electric"])
    p.add_argument("root", type=Path)
    p.add_argument("--case", required=True, type=int)
    p.add_argument("--diag", required=True, nargs="+", type=Path)
    for target, number in (("local", 2512), ("pinned", 2513)):
        p.add_argument("--" + target, nargs="+", type=Path, default=[])
        p.add_argument("--" + target + "-case", default=number, type=int)
    verdict = check(p.parse_args())
    print(json.dumps(verdict, allow_nan=False))
    raise SystemExit(int(bool(verdict["missing"])))
