"""Run independent Worker replays and compare matched trajectories, resampling whole pairs."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
from random import Random
from statistics import mean
import subprocess
import sys

import numpy as np

from . import lab_review
from .owner_hint_bench import _latency


def cases():
    result = {"hbm": ("hbm", "memory"), "native": ("native", "memory"),
              "pinned": ("pinned", "memory"), "mapped": ("mapped", "memory")}
    for place in ("local", "remote"):
        for method in ("page", "exact"):
            for width in (2, 28):
                result[f"{place}-{method}-{width}"] = (
                    method, place, "--standard", "--acquire", str(width), "--submit", str(width))
    for name, arm in (("local", "local-direct"), ("read", "urma-read"), ("write", "urma-write"),
                      ("loop-read", "urma-read"), ("loop-write", "urma-write")):
        base = (arm, "local" if name == "local" or name.startswith("loop-") else "remote")
        result[name] = base
        for policy in ("adaptive", "scale-span"):
            result[name + "-" + policy] = (*base, "--direct-policy", policy)
        for variant, extra in (("mapped", ("--mapped",)), ("event", ("--pipeline", "event")),
                               ("tiles", ("--pipeline", "tiled")), ("async", ("--tail", "private", "--seal-every", "1")),
                               ("private", ("--tail", "private")), ("checkpoints", ("--tail", "private", "--seal-every", "4")),
                               ("combined", ("--tail", "private", "--seal-every", "4", "--pipeline", "event", "--mapped"))):
            result[name + "-" + variant] = (*base, *extra)
    return result


def plan(names, rounds, *, known=None):
    known = cases() if known is None else known
    if not 1 <= rounds <= 100 or not names or len(names) != len(set(names)) or set(names) - known.keys():
        raise ValueError("select distinct listed cases and 1..100 rounds")
    return [[*names] if i % 2 == 0 else list(reversed(names)) for i in range(rounds)]


def args_for(a, name, out, env):
    arm, place, *flags = cases()[name]
    if a.sequence == "second" and "--tail" in flags:
        raise ValueError("private snapshot variants require decode")
    args = ["--worker", "--sequence", a.sequence, "--steps", str(a.steps), "--warmup", str(a.warmup),
            "--iterations", str(a.iterations), "--arm", arm, "--tile-pages", str(a.tile_pages),
            "--lab-root", env["LAB"], "--vllm-root", env["VLLM"], "--out", str(out)]
    if a.fixture:
        if arm.startswith("urma-") or place == "remote" or arm in ("mapped", "native") or "--mapped" in flags:
            raise ValueError("CPU fixture only supports host baselines and local SDK")
    else:
        args.extend(["--device", "cuda", "--resolver-lib", env["RESOLVER_LIB"],
                     "--attention-lib", env["ATTENTION_LIB"]])
        if place != "memory":
            args.extend(["--config", env["DS_BASE"], "--consumer-id", env["A_ID"], "--owner-id", env["B_ID"],
                         "--placement", place])
        if arm.startswith("urma-"):
            args.extend(["--direct-config", env["DIRECT_LOOP" if place == "local" else "DIRECT_A"]])
    if place != "memory":
        args.extend(["--verify-reclaim", "--window-bytes", str(68 * 37440)])
    if a.diagnose:
        args.append("--diagnose")
    if a.fence:
        args.append("--fence")
    if arm in ("local-direct", "urma-read", "urma-write") and "--direct-policy" not in flags:
        args.extend(["--direct-policy", a.policy])
    return args + flags


def paired(baseline, candidate, draws=2000):
    if len(baseline) != len(candidate) or not candidate:
        raise ValueError("incomplete or empty pairs")
    out = {}
    for key in baseline[0]:
        diff = [b[key] - a[key] for a, b in zip(baseline, candidate, strict=True)]
        result = dict(mean_delta_ns=mean(diff), improved_pairs=sum(x < 0 for x in diff))
        if len(diff) >= 8:
            rng = Random(4090)
            sample = sorted(mean(rng.choices(diff, k=len(diff))) for _ in range(draws))
            result["paired_ci95_ns"] = [sample[draws // 40], sample[-1-draws // 40]]
        out[key] = result
    return out


def measurements(path):
    key, data = lab_review.inspect(path)
    active = data["active"]
    timings = active["timings"]
    metrics = dict(onload_p50=timings["onload_ns"]["p50"], onload_p99=timings["onload_ns"]["p99"],
                   wall_p99=timings["wall_ns"]["p99"], cpu_mean=timings["thread_cpu_ns"]["mean"],
                   with_write_p99=data["step_including_write_ns"]["p99"],
                   sequence_per_step=data["critical_path_ns"] / data["samples"])
    steps = [r for r in lab_review._load(path / "steps.jsonl") if not r["warmup"]]
    rows = steps[-active["samples"]:]
    return key, data, metrics, np.asarray([[r["onload_ns"], r["wall_ns"],
                                           r["wall_ns"] + r["incremental_write_ns"]] for r in rows], dtype=np.int64)


def pooled(base, candidate, draws=2000):
    """Resample matched sequences with replacement, retaining the step order within each sequence."""
    a, b = np.asarray(base), np.asarray(candidate)
    if a.shape != b.shape or a.ndim != 3 or a.shape[2] != 3 or min(a.shape) == 0:
        raise ValueError("missing paired steps")
    n = a.shape[0] * a.shape[1]
    k = (n*99-1)//100

    def p99(x):
        return np.partition(x.reshape(n, 3), k, axis=0)[k]

    first, second = p99(a), p99(b)
    result = {}
    ci = None
    if len(a) >= 8 and n >= 1000:
        rng = np.random.default_rng(4090)
        deltas = [p99(b[idx]) - p99(a[idx]) for idx in rng.integers(len(a), size=(draws, len(a)))]
        ci = np.sort(deltas, axis=0)
    for i, key in enumerate(("onload", "wall", "with_write")):
        result[key] = dict(baseline_ns=int(first[i]), candidate_ns=int(second[i]), delta_ns=int(second[i]-first[i]),
                           paired_ci95_ns=None if ci is None else [int(ci[draws//40, i]), int(ci[-1-draws//40, i])])
    return result


def report(root, orders):
    series, matches, keys, samples = {}, {}, set(), {}
    for r, order in enumerate(orders):
        paths = [root / f"r{r:03d}" / name for name in order]
        for name, path in zip(order, paths, strict=True):
            key, data, metrics, selected = measurements(path)
            samples.setdefault(name, []).append(selected)
            keys.add(key)
            if data["arm"] in lab_review._RESIDENT and data["active"]["totals"].get("read_native_calls"):
                raise ValueError("unexpected SDK lookup")
            entry = series.setdefault(name, dict(rounds=[], active_steps=0))
            entry["rounds"].append(metrics)
            entry["active_steps"] += data["active"]["samples"]
        if len(keys) != 1:
            raise ValueError("different inputs, instrumentation, Worker or output")
    first = orders[0][0]
    for name, entry in series.items():
        entry["summary_ns"] = {k: _latency([m[k] for m in entry["rounds"]]) for k in entry["rounds"][0]}
        entry["exploratory"] = entry["active_steps"] < 1000 or len(entry["rounds"]) < 8
        if name != first:
            matches[name] = dict(per_run=paired(series[first]["rounds"], entry["rounds"]),
                                 pooled_p99=pooled(samples[first], samples[name]))
    return dict(workload=keys.pop(), baseline=first, candidate_minus_baseline=matches,
                statistic="whole-run pairs; pooled nearest-rank p99 with paired cluster bootstrap", cases=series)


def child_env(env):
    settings = dict(env)
    inherit = settings.get("HISPARSE_LAB_MULTI_OMP", "0")
    if inherit not in ("0", "1"):
        raise ValueError("HISPARSE_LAB_MULTI_OMP must be 0 or 1")
    if inherit == "0":
        settings.update(OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1")
    return settings


_ABLATIONS = {
    "shape": ("HISPARSE_LAB_HOIST_SHAPE", "0", "1"),
    "planner": ("HISPARSE_LAB_PLAN", "python", "native"),
    "tiles": ("HISPARSE_LAB_FUSED_TILES", "0", "1"),
    "h2d": ("HISPARSE_LAB_FUSE_H2D", "0", "1"),
    "local-bindings": ("HISPARSE_LAB_LOCAL_BINDINGS", "0", "8"),
}


def _variants(a):
    if not a.ablate:
        return {name: (name, {}) for name in a.cases}
    if len(a.cases) != 1:
        raise ValueError("a paired ablation requires a single case")
    case = a.cases[0]
    arm, _, *flags = cases()[case]
    if arm not in ("local-direct", "urma-read", "urma-write"):
        raise ValueError("select a resident C4 case")
    if a.ablate == "local-bindings" and arm != "local-direct":
        raise ValueError("local binding comparison requires local lease mode")
    if a.ablate == "h2d" and (a.fixture or "--mapped" in flags):
        raise ValueError("fused H2D requires a non-mapped CUDA case")
    if a.ablate == "tiles" and "tiled" not in flags:
        raise ValueError("select a tiled case to compare native splitting")
    common = {"HISPARSE_LAB_PLAN": "native"} if a.ablate == "tiles" else {}
    if a.ablate == "planner":
        common["HISPARSE_LAB_FUSED_TILES"] = "0"
    key, off, on = _ABLATIONS[a.ablate]
    return {"control": (case, {**common, key: off}), "candidate": (case, {**common, key: on})}


def _confirm_variant(run, switches):
    if not switches:
        return
    if any(run["runtime"]["flags"].get(key) != value for key, value in switches.items()):
        raise ValueError("ablation settings were not propagated")
    if "HISPARSE_LAB_FUSED_TILES" in switches:
        expected = switches["HISPARSE_LAB_FUSED_TILES"] == "1"
        if bool(run["active"]["totals"].get("read_direct_native_tiles")) != expected:
            raise ValueError("unexpected native splitting path")
    if "HISPARSE_LAB_PLAN" in switches and run["direct_options"]["planner"] != switches["HISPARSE_LAB_PLAN"]:
        raise ValueError("unexpected planning backend")
    if "HISPARSE_LAB_LOCAL_BINDINGS" in switches:
        if run["direct_options"]["binding_cache_entries"] != int(switches["HISPARSE_LAB_LOCAL_BINDINGS"]):
            raise ValueError("unexpected local bindings configuration")
        totals = run["active"]["totals"]
        bindings = sum(totals.get("direct_binding_cache_" + k, 0) for k in ("hits", "misses"))
        if not bindings or bindings != totals["direct_transfers"]:
            raise ValueError("local native binding path was not exercised")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--cases", nargs="+", required=True, choices=sorted(cases()))
    p.add_argument("--ablate", choices=sorted(_ABLATIONS))
    p.add_argument("--rounds", type=int, default=1)
    p.add_argument("--steps", type=int, default=128)
    p.add_argument("--iterations", type=int, default=1024)
    p.add_argument("--warmup", type=int, default=32)
    p.add_argument("--tile-pages", type=int, default=8)
    p.add_argument("--policy", choices=("exact", "adaptive", "scale-span"), default="exact")
    p.add_argument("--sequence", choices=("decode", "second"), default="decode")
    p.add_argument("--out", type=Path, required=True)
    for k in ("dry-run", "fixture", "diagnose", "fence"):
        p.add_argument("--" + k, action="store_true")
    a = p.parse_args(argv)
    if len(set(a.cases)) != len(a.cases):
        p.error("select distinct cases")
    variants = _variants(a)
    orders = plan(list(variants), a.rounds, known=variants if a.ablate else None)
    paths = [case for case, _ in variants.values()]
    if any("--tail" in cases()[n] for n in a.cases) and a.sequence != "decode":
        p.error("select decode for tail variants")
    manifest = dict(orders=orders, owner_sessions=sum(cases()[n][0].startswith("urma-") for n in paths)*a.rounds,
                    fixture=a.fixture, sequence=a.sequence, policy=a.policy, steps=a.steps,
                    tile_pages=a.tile_pages, iterations=a.iterations, warmup=a.warmup, diagnose=a.diagnose,
                    fence=a.fence, flags={name: cases()[case] for name, (case, _) in variants.items()},
                    ablate=a.ablate, variants=variants)
    local = sum(n.startswith("loop-") for n in paths) * a.rounds
    manifest.update(local_owner_sessions=local, remote_owner_sessions=manifest["owner_sessions"] - local)
    print(json.dumps(manifest), flush=True)
    if a.dry_run:
        return
    env = child_env(os.environ)
    for name in a.cases:
        args_for(a, name, a.out, env)
    a.out.mkdir(mode=0o700, exist_ok=False, parents=True)
    manifest["driver_sha256"] = sha256(Path(__file__).read_bytes()).hexdigest()
    (a.out / "schedule.json").write_text(json.dumps(manifest, indent=2) + "\n")
    for r, order in enumerate(orders):
        root = a.out / f"r{r:03d}"
        for name in order:
            case, overrides = variants[name]
            cmd = [sys.executable, "-B", "-m", "onload_tests.lab_staged", *args_for(a, case, root/name, env)]
            subprocess.run(cmd, check=True, env={**env, **overrides})
        data = lab_review.compare([root / name for name in order])
        for name, run in zip(order, data["runs"], strict=True):
            _confirm_variant(run, variants[name][1])
        (root / "comparison.json").write_text(json.dumps(data, allow_nan=False) + "\n")
    result = report(a.out, orders)
    (a.out / "paired.json").write_text(json.dumps(result, allow_nan=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
