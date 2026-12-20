"""Compare one matched B089 bond vs explicit-rail case per JSONL input.

Use --template for the normalized record or from_sweep() with a sweep recipe
and a measured row. common_sha256 covers the shared environment, CPU budget,
workload settings and code except the transport under test. build_sha256
identifies the loaded provider. CPU values are whole-window process/thread CPU
totals excluding warmup, in ns. Collect lower post counts and *net* delivered
bytes per physical link in a separate diagnostic replay. tx_bytes (B) and
rx_bytes (A) are hardware deltas converted to bytes, not payload counters.
A null observer means unavailable. Physical path attestation is independent.
"""

import argparse
from collections import defaultdict
from itertools import combinations
import json
from pathlib import Path
import re
from statistics import median

from . import r9_aggregation_sweep as sweep


_ARMS = ("bond-stock", "bond-list", "rail-1", "rail-2")
_CASE = ("common_sha256", "workload_sha256", "route", "target", "strategy",
         "total_depth", "post_chain", "max_sge", "cq_batch", "max_wr_bytes")
_WINDOW = ("samples", "warmup", "payload_bytes", "output_sha256")
_POST = ("post_calls", "wrs", "sges", "cqes", "copy_bytes")
_PORT = ("tx_bytes", "rx_bytes", "payload_bytes", "lower_posts")
_TRANSPORT = ("bond_batch", "bond_sge", "batch_routing", "stripe_threshold_bytes")
_CPU = ("cpu_a_ns", "cpu_b_ns")


def template():
    return dict(arm="bond-stock", phase="diag", round=1, status=None, build_sha256=None,
                **dict.fromkeys((*_CASE, *_WINDOW, *_POST, *_CPU, *_TRANSPORT)), fallbacks=None, p99_ns=None,
                ports={link: dict.fromkeys(_PORT) for link in ("p0", "p1")}, doorbells=None, retries=None)


def _check(condition, message):
    if not condition:
        raise ValueError(message)


def _count(value, minimum=0, maximum=2**64 - 1):
    return type(value) is int and minimum <= value <= maximum


def from_sweep(recipe, row, *, arm, phase, common_sha256, build_sha256, batch_routing,
               stripe_threshold_bytes, bond_batch=0, bond_sge=0, cpu_a_ns=None,
               cpu_b_ns=None, ports=None, doorbells=None, retries=None):
    """Join one r9_aggregation_sweep run to independent, same-window site evidence."""
    spec = sweep.plan(**recipe["options"])
    _check("status" not in row and recipe["plan"] == row["plan"] == sweep._id(spec)
           and _count(row["cell"], 0, len(spec["cells"]) - 1)
           and _count(row["round"], 1, spec["rounds"]), "sweep plan or round mismatch")
    cell = spec["cells"][row["cell"]]
    _check(cell["rails"] == (2 if arm == "rail-2" else 1), "logical rail count differs from arm")
    sweep._verify(row, spec, cell)
    result, counts = row["result"], row["native"]
    if phase == "diag" and "doorbells" in counts:
        _check(doorbells is None or doorbells == counts["doorbells"], "inconsistent doorbell sources")
        doorbells = counts["doorbells"]
    workload = {key: result[key] for key in ("workload", "source_sha256", "pattern", "layout",
                                             "source_bytes", "destination_bytes")}
    return dict(arm=arm, phase=phase, round=row["round"], status=result["status"],
                common_sha256=common_sha256, build_sha256=build_sha256,
                workload_sha256=sweep._id(workload), output_sha256=result["output_sha256"],
                bond_batch=bond_batch, bond_sge=bond_sge, batch_routing=batch_routing,
                stripe_threshold_bytes=stripe_threshold_bytes, target=result["target"], samples=result["iterations"], warmup=result["warmup"],
                **{k: v for k, v in cell.items() if k in _CASE},
                **{k: counts[k] for k in ("post_calls", "sges", "cqes", "copy_bytes", "payload_bytes", "fallbacks")},
                wrs=counts[cell["route"] + "_wrs"], p99_ns=result[f"session_{cell['route']}_ns"]["p99"],
                cpu_a_ns=cpu_a_ns, cpu_b_ns=cpu_b_ns, ports=ports, doorbells=doorbells, retries=retries)


def _validate(r):
    _check(r["arm"] in _ARMS and r["phase"] in ("diag", "clean") and _count(r["round"], 1),
           "invalid arm, phase or round")
    _check(r["status"] == "VERIFIED" and _count(r["fallbacks"], 0, 0), "failed or fallback run")
    for key in ("common_sha256", "workload_sha256", "output_sha256", "build_sha256"):
        _check(isinstance(r[key], str) and re.fullmatch("[0-9a-f]{64}", r[key]), "invalid " + key)
    _check(r["route"] in ("read", "write") and r["target"] in ("host", "gpu")
           and r["strategy"] in ("zero-copy", "pack"), "invalid route, target or copy policy")
    patched = r["arm"] == "bond-list"
    _check(_count(r["bond_batch"], int(patched), 32 if patched else 0)
           and _count(r["bond_sge"], 0, 13 if patched else 0)
           and r["batch_routing"] in ("legacy", "contiguous") and _count(r["stripe_threshold_bytes"], 1),
           "invalid transport settings")
    rails = 2 if r["arm"] == "rail-2" else 1
    _check(_count(r["total_depth"], 1, 65536) and r["total_depth"] % rails == 0
           and _count(r["post_chain"], 1, 32) and _count(r["max_wr_bytes"], 1, 2**32 - 1)
           and _count(r["max_sge"], 1, 6 if r["route"] == "read" else 13)
           and _count(r["cq_batch"], 1, 64), "invalid queue limits")
    _check(_count(r["samples"], 1) and _count(r["warmup"]) and _count(r["payload_bytes"], 1)
           and all(_count(r[k]) for k in _POST), "invalid measured counts")
    _check(0 < r["post_calls"] <= r["wrs"] == r["cqes"] <= r["sges"] <= r["payload_bytes"]
           and r["wrs"] <= r["post_calls"] * min(r["post_chain"], r["total_depth"] // rails)
           and r["sges"] <= min(r["wrs"] * r["max_sge"], 256 * r["post_calls"])
           and r["payload_bytes"] <= r["wrs"] * r["max_wr_bytes"]
           and (r["copy_bytes"] == 0) == (r["strategy"] == "zero-copy"), "inconsistent delivery")
    _check(all(r.get(k) is None or _count(r[k]) for k in _CPU), "invalid CPU time")
    if r["phase"] == "clean":
        _check(_count(r["p99_ns"], 1) and all(r.get(k) is None for k in ("ports", "doorbells", "retries")),
               "clean timing requires a positive p99 without diagnostic data")


def _physical(r):
    ports = {} if r.get("ports") is None else r["ports"]
    _check(isinstance(ports, dict) and set(ports) <= {"p0", "p1"}, "use physical link aliases p0 and p1")
    _check(all(r.get(k) is None or _count(r[k]) for k in ("doorbells", "retries")), "invalid provider counts")
    gaps, observed = [], {}
    for link, port in sorted(ports.items()):
        _check(isinstance(port, dict) and all(port.get(k) is None or _count(port[k]) for k in _PORT),
               "invalid physical counters")
        observed[link] = {k: port.get(k) for k in _PORT}
        gaps.extend(f"{link}.{k}" for k in _PORT if port.get(k) is None)
        tx, rx, payload, posts = observed[link].values()
        if payload is not None:
            _check(all(n is None or n >= payload for n in (tx, rx)), "physical traffic below delivered bytes")
            _check(posts is None or not payload or posts > 0, "payload without provider posts")
    expected = 1 if r["arm"] == "rail-1" else 2
    if len(ports) < expected:
        gaps.append("missing physical link")
    payloads = [p["payload_bytes"] for p in observed.values()]
    if None not in payloads and len(ports) >= expected:
        _check(sum(payloads) == r["payload_bytes"], "physical payload mismatch")
        if sum(n > 0 for n in payloads) != expected:
            gaps.append("unexpected active link count")
    posts = [p["lower_posts"] for p in observed.values()]
    lower = sum(posts) if None not in posts and len(ports) >= expected else None
    if r.get("retries") != 0:
        gaps.append("unknown or nonzero retries")
    elif lower is not None:
        _check(r["post_calls"] <= lower <= r["wrs"], "invalid lower post count")
    return dict(round=r["round"], ports=observed, lower_posts=lower, doorbells=r.get("doorbells"),
                wrs_per_post=r["wrs"] / r["post_calls"], sges_per_wr=r["sges"] / r["wrs"],
                wrs_per_lower_post=None if gaps else r["wrs"] / lower,
                retries=r.get("retries"), gaps=gaps, **{k: r[k] for k in _POST})


def _ratios(control, candidate):
    if any(x is None for x in control + candidate) or 0 in control:
        return None
    ratios = [t / c for c, t in zip(control, candidate, strict=True)]
    return dict(ratios=ratios, median=median(ratios), wins=sum(x < 1 for x in ratios))


def compare(records):
    groups = {"clean": defaultdict(dict), "diag": defaultdict(dict)}
    case, windows, builds, bond_work = {}, {}, {}, {}
    settings = {}
    for r in records:
        _validate(r)
        arm, phase, number = r["arm"], r["phase"], r["round"]
        options = {k: r[k] for k in _TRANSPORT}
        _check(settings.setdefault(arm, options) == options, "mixed per-arm transport settings")
        for k in _CASE:
            _check(case.setdefault(k, r[k]) == r[k], "mixed case: " + k)
        for k in _WINDOW:
            _check(windows.setdefault(phase, {}).setdefault(k, r[k]) == r[k], "unmatched " + k)
        _check(builds.setdefault((phase, arm), r["build_sha256"]) == r["build_sha256"], "provider changed")
        if arm.startswith("bond-"):
            work = tuple(r[k] for k in _POST)
            _check(bond_work.setdefault((phase, number), work) == work, "logical work differs across bond versions")
        bucket = groups[phase][arm]
        _check(number not in bucket, "duplicate round")
        bucket[number] = r
    clean, diag = groups["clean"], groups["diag"]
    arms = [arm for arm in _ARMS if arm in clean]
    _check(len(arms) >= 2 and diag.keys() <= clean.keys(), "need at least two clean arms matching diagnostics")
    rounds = sorted(clean[arms[0]])
    _check(rounds == list(range(1, len(rounds) + 1)) and all(sorted(clean[a]) == rounds for a in arms),
           "incomplete paired rounds")
    measurements = {}
    for arm in arms:
        rows = [clean[arm][n] for n in rounds]
        values = {k: [r.get(k) for r in rows] for k in ("p99_ns", *_CPU, *_POST)}
        values["cpu_total_ns"] = [sum(r[k] for k in _CPU) if all(r.get(k) is not None for k in _CPU) else None
                                  for r in rows]
        measurements[arm] = dict(clean=values, settings=settings[arm],
                                 diag=[_physical(r) for _, r in sorted(diag[arm].items())],
                                 build_sha256={p: builds.get((p, arm)) for p in groups})
    paired = []
    for base, candidate in combinations(arms, 2):
        control, trial = measurements[base], measurements[candidate]
        ratios = {k: _ratios(control["clean"][k], trial["clean"][k]) for k in ("p99_ns", *_CPU, "cpu_total_ns")}
        valid = (control["diag"] and [r["round"] for r in control["diag"]] == [r["round"] for r in trial["diag"]]
                 and all(not d["gaps"] for d in control["diag"] + trial["diag"]))
        ratios["lower_posts"] = (_ratios([r["lower_posts"] for r in control["diag"]],
                                         [r["lower_posts"] for r in trial["diag"]]) if valid else None)
        paired.append(dict(control=base, candidate=candidate, candidate_over_control=ratios))
    return dict(case=case, windows=windows, rounds=rounds, arms=measurements, paired=paired,
                exploratory=len(rounds) < 3 or windows["clean"]["samples"] < 1000,
                physical_path_verified=False)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--template", action="store_true")
    parser.add_argument("--runs", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if args.template:
        print(json.dumps(template()))
        return 0
    if not args.runs or not args.output:
        parser.error("provide --runs and --output or use --template")
    try:
        with args.runs.open() as stream:
            report = compare(json.loads(line) for line in stream)
        with args.output.open("x") as stream:
            json.dump(report, stream, indent=2, allow_nan=False)
            stream.write("\n")
        return 0
    except (KeyError, TypeError, ValueError, OSError) as exc:
        parser.error(f"invalid evidence: {exc}")


if __name__ == "__main__":
    raise SystemExit(main())
