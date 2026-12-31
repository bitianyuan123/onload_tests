"""Recompute the minimum field evidence per site. Preserve negative decisions and disclose missing work."""

import argparse
import json
from pathlib import Path
from types import SimpleNamespace

import bw24_accept as sdk
import bw24_flight as flight
import bw25_accept as runtime
import bw25_capacity as capacity
import bw25_system as system
from bw23_review import digest
from probe_pd import require


def sdk_pair(path):
    saved = json.loads((path / "decision.json").read_text())
    groups = [[path / r / leg for leg in ("a1", "b1", "b2", "a2")] for r in runtime.ROUND]
    cfg = SimpleNamespace(
        round=groups[:3],
        holdout=groups[3],
        profiles=saved["profiles"],
        batch=[int(b) for b in saved["batches"]],
        windows=128,
        context=saved["context"],
    )
    require(256 in cfg.batch and cfg.context == 131072 and saved["windows"] == 128, "missing large-batch SDK")
    result = json.loads(json.dumps(sdk.sdk(cfg), allow_nan=False))
    require(digest(saved) == digest(result), "SDK report differs from source data")
    return dict(context=cfg.context, profiles=cfg.profiles, sha=digest(result), retained=result["retain_all"])


def flights(path):
    rows = []
    previous = 0
    identity = None
    for ring in (0, 1):
        root = path / str(ring)
        doc = json.loads((root / "b256.json").read_text())
        require(doc["shape"] == dict(batch=256, context=131072, seed=2027, windows=128, chunk=4096),
                "wrong flight shape")
        require(previous < doc["start"] < doc["stop"], "overlapping SQ traces")
        previous = doc["stop"]
        sdk.check_profile(doc, "compact+wide+scope" + ("+ring" if ring else ""))
        settings = dict(doc["settings"])
        del settings["SQ_RING"]
        signature = digest([doc["trace"], doc["builds"], settings])
        require(identity in (None, signature), "mismatched flight configuration")
        identity = signature
        with (root / "issuer.log").open(errors="replace") as log:
            result = flight.analyze(log, ring=ring, **flight.from_sdk(doc))
        require(len(result["queues"]) == 4 and len({q["rail"] for q in result["queues"]}) == 1,
                "expected one rail and four active SQs")
        rows.append(result)
    return dict(sha=identity, runs=rows)


def check_site(args):
    checks, missing = {}, []

    def run(name, fn):
        try:
            checks[name] = fn()
        except (OSError, KeyError, ValueError, RuntimeError, TypeError, IndexError, ArithmeticError) as exc:
            missing.append(
                dict(
                    section=name,
                    reason=(str(exc)[:256] if isinstance(exc, RuntimeError) else type(exc).__name__),
                )
            )

    scope = "sdk" if args.site == "optical" else "runtime"

    def sensors():
        data = system.audit(args.diag, scope, args.case, system.DEFAULT.split(","))
        if data["missing"]:
            missing.append(dict(section="system", reason=data["missing"]))
        return dict(sha=digest(data), limited=data["limited_symbols"], required=data["required"])

    run("system", sensors)
    if args.site == "optical":
        run("sdk", lambda: sdk_pair(args.root / "sdk"))
        run("flight", lambda: flights(args.root / "flight"))
    else:

        def curves():
            summary = runtime.matrix(args.root / "final", ["smoke", "batch", "mixed", "pressure", "boundary"])
            missing_paths = []
            for row in summary["rows"]:
                if row["batch"] >= 64 and row["pattern"] != "seal":
                    for reason in row["evidence"]["inactive"]:
                        if reason in (
                            "no concurrent writes observed",
                            "no native writes",
                            "unproven direct pinned descriptors",
                        ):
                            missing_paths.append((row["mode"], row["batch"], reason))
            if missing_paths:
                missing.append(dict(section="activation", reason=missing_paths))
            return dict(sha=digest(summary), count=summary["count"], inactive=summary["inactive"])

        def limit():
            cfg = json.loads((args.root / "capacity-config.json").read_text())
            data = capacity.audit(SimpleNamespace(out=args.root / "capacity", **cfg))
            return dict(sha=digest(data), limit_mib=data["limit_mib"])

        def pair():
            cfg = json.loads((args.root / "pair.json").read_text())
            require(cfg["variant"] in ("write", "read", "local", "combined"), "unsupported variant")
            rows = [
                runtime.round_report(args.root / "pair", cfg["group"], cfg["index"], cfg["variant"], k)
                for k in runtime.ROUND
            ]
            result = runtime.decision(rows)
            return dict(
                sha=digest(result), retain=result["retain"], train=result["train"], hold=result["hold"]
            )

        run("pair", pair)
        run("matrix", curves)
        run("capacity", limit)
    return dict(status="gap" if missing else "verified", site=args.site, missing=missing, checks=checks)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("site", choices=["electric", "optical"])
    p.add_argument("root", type=Path)
    p.add_argument("--case", type=int, required=True)
    p.add_argument("--diag", nargs="+", required=True, type=Path)
    result = check_site(p.parse_args())
    print(json.dumps(result, allow_nan=False))
    raise SystemExit(bool(result["missing"]))
