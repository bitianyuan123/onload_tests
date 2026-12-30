"""Recompute the core optical campaign from the original site ledgers, offline."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import bw23_system
import bw24_accept as gate
import bw24_flight
import bw24_topdown
from probe_pd import require


def read(path):
    return json.loads(path.read_bytes())


def replay(root):
    with (root / "table.csv").open() as f:
        table = list(csv.DictReader(f))
    with (root / "ring.csv").open() as f:
        ring = list(csv.DictReader(f))
    expected = {(str(i), a, str(c)) for i in range(1, 5) for c in (16384, 131072)
                for a in ("base", "compact", "wide", "both", "align", "align_wide", "batch", "shared")}
    require(len(table) == len(expected) and {(r["leg"], r["arm"], r["context"]) for r in table} == expected,
            "missing table replay")
    for r in table:
        require(int(r["checked_grants"]) > 0 and int(r["storage_bytes"]) > 0 and float(r["both_p50_us"]) > 0,
                "empty index")
        if r["arm"] in ("compact", "both", "batch", "shared"):
            require(r["compact"] == "1" and int(r["two_run"]) > 0 and not int(r["dense"]), "dense history")
    shapes = {(b, w) for b in (16, 64, 256) for w in (584, 656)}
    require(len(ring) == len(shapes) and {(int(r["batch"]), int(r["bytes"])) for r in ring} == shapes,
            "missing ring replay")
    for r in ring:
        n = int(r["batch"]) * 64 * 128
        require(int(r["verified_rows"]) == n == 2 * int(r["wrs_per_arm"])
                and (n <= 131072 or int(r["ring_refills"]) > 0), "missing SHM reads or refills")
    for owner in (0, 1):
        jobs = read(root / f"windows-{owner}.json")
        require(jobs["backend"] == "MAP_SHARED" and jobs["owner_retire"] == owner and jobs["jobs"] == 256
                and jobs["steps"] == 128 and jobs["verified_bytes"] == 128 * 4 * 64 * 656, "incomplete jobs")
    lines = (root / "faults.txt").read_text().splitlines()
    require(all(f"PASS owner_retire {i}" in lines for i in (0, 1)), "fault matrix incomplete")
    return dict(table=len(table), ring=len(ring), jobs=512)


def pair(root, context):
    path = root / f"final-{context}"
    saved = read(path / "decision.json")
    groups = [[path / label / leg for leg in ("a1", "b1", "b2", "a2")]
              for label in ("r1", "r2", "r3", "hold")]
    require(saved["profiles"][0] == "base", "wrong reference")
    verdict = gate.sdk(SimpleNamespace(round=groups[:3], holdout=groups[-1], profiles=saved["profiles"],
                                       context=context, windows=128, batch=[64, 256]))
    require(json.loads(json.dumps(verdict, allow_nan=False)) == saved, "decision differs from ledgers")
    return dict(profiles=saved["profiles"], retain={b: row["retain"] for b, row in saved["batches"].items()})


def capture(root, io):
    folder = root / f"sys-{io}"
    files = sorted(folder.glob("*/obs/summary.json"))
    result = bw23_system.audit(files, "D", 2401 + io, bw23_system.KINDS, True, True)
    require(not result["missing"], "missing observers: " + ",".join(result["missing"]))
    identities = set()
    evidence = {}
    for path in files:
        data = read(path)
        if data["status"] != "pass":
            continue
        doc = read(path.parent.parent / "linear/b256.json")
        require(doc["diag_io_only"] == io and doc["diag_seconds"] > 0 and doc["observed"]
                and doc["shape"]["context"] == 131072 and doc["shape"]["windows"] == len(doc["samples"]) == 128,
                "mismatched observation window")
        metrics = bw24_topdown.system(path, *map(int, (folder/"geometry.txt").read_text().split()))
        require(sum(metrics["phase_ns"][k] for k in ("read", "release")) > 0, "no overlap with SDK work")
        evidence[data["kind"]] = "footprint_gap" not in metrics
        identities.add(signature(doc))
    require(evidence.get("spe"), "missing CPU memory footprint")
    require(len(identities) == 1, "system runs differ")
    return dict(signature=identities.pop(), kinds=len(result["found"]), gaps=len(result["gaps"]))


def signature(doc, *exclude):
    settings = {k: v for k, v in doc["settings"].items() if k not in exclude}
    return hashlib.sha256(json.dumps([doc["builds"], settings, doc["trace"], doc["shape"]],
                                     sort_keys=True).encode()).hexdigest()


def flight(root, ring):
    folder = root / f"flight-{ring}"
    doc = read(folder / "b256.json")
    require(doc["settings"]["SQ_RING"] == ring and doc["shape"]["context"] == 131072
            and doc["shape"]["batch"] == 256 and doc["shape"]["windows"] == 128, "unexpected flight shape")
    with (folder / "issuer.log").open(errors="replace") as f:
        measured = bw24_flight.analyze(f, ring=ring, **bw24_flight.from_sdk(doc))
    return dict(signature=signature(doc, "SQ_RING"), **measured)


def closeout(root):
    results, missing = {}, []
    probe = root / "probe"
    checks = dict(replay=lambda: replay(root),
                  probe=lambda: gate.probe(SimpleNamespace(check=probe / "sdk-check", scan=probe / "sdk-scan",
                                                          arm="index", windows=128)))
    for context in (16384, 131072):
        checks[f"final-{context}"] = lambda c=context: pair(root, c)
    for i in (0, 1):
        checks[f"flight-{i}"] = lambda k=i: flight(root, k)
        checks[f"sys-{i}"] = lambda k=i: capture(root, k)
    for name, run in checks.items():
        try:
            results[name] = run()
            if results[name].get("status") == "gap":
                missing.append(name)
        except gate.ERRORS as exc:
            missing.append(name)
            results[name] = dict(error=type(exc).__name__, reason=str(exc) if isinstance(exc, RuntimeError) else "")
    for kind in ("sys", "flight"):
        if not any(f"{kind}-{i}" in missing for i in (0, 1)):
            if results[f"{kind}-0"]["signature"] != results[f"{kind}-1"]["signature"]:
                missing.append(f"{kind} unmatched")
    return dict(status="gap" if missing else "pass", missing=missing, results=results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    a = parser.parse_args()
    result = closeout(a.root)
    with a.out.open("x") as output:
        json.dump(result, output, allow_nan=False)
    print(result["status"], result["missing"])
    raise SystemExit(bool(result["missing"]))
