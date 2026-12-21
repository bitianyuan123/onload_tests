"""Run independent Worker replays and compare matched trajectories, resampling whole pairs."""

import argparse
from collections import Counter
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


_ISSUERS = {"queue": (0, 0), "early": (1, 0), "issuer": (0, 1), "overlap": (1, 1)}
_SEALS = {"async": "1", "checkpoints": "4", "private": "0"}


def _issuer(name):
    parts = name.removesuffix("-receipt").removesuffix("-base").split("-")
    return _ISSUERS.get(parts[-2] if len(parts) > 2 and parts[-1] in _SEALS else parts[-1])


def cases():
    result = {"hbm": ("hbm", "memory"), "native": ("native", "memory"),
              "pinned": ("pinned", "memory"), "mapped": ("mapped", "memory")}
    result["native-graph"] = result["native"]
    for place in ("local", "remote"):
        for method in ("page", "exact"):
            for width in (2, 28):
                result[f"{place}-{method}-{width}"] = (
                    method, place, "--standard", "--acquire", str(width), "--submit", str(width))
    for name, arm in (("local", "local-direct"), ("read", "urma-read"), ("write", "urma-write"),
                      ("loop-read", "urma-read"), ("loop-write", "urma-write"),
                      ("pool-read", "urma-read"), ("loop-pool-read", "urma-read")):
        base = (arm, "local" if name == "local" or name.startswith("loop-") else "remote")
        result[name] = base
        if arm != "urma-write":
            result[name + "-gpu"] = base
            result[name + "-gpu-keep"] = base
            result[name + "-gpu-graph"] = base
            result[name + "-v8"] = base
            result[name + "-v8-base"] = base
            for suffix in _ISSUERS:
                result[f"{name}-{suffix}"] = base
                result[f"{name}-{suffix}-base"] = base
                for policy, every in _SEALS.items():
                    result[f"{name}-{suffix}-{policy}"] = (*base, "--tail", "private", "--seal-every", every)
            result[name + "-s256"] = (*base, "--row-cache-bytes", "262144")
            if arm == "urma-read":
                result[name + "-d256"] = (*base, "--row-cache-bytes", "262144", "--mapped", "--row-cache-direct-fill")
        for policy in ("adaptive", "scale-span"):
            result[name + "-" + policy] = (*base, "--direct-policy", policy)
        for variant, extra in (("mapped", ("--mapped",)), ("event", ("--pipeline", "event")),
                               ("tiles", ("--pipeline", "tiled")), ("async", ("--tail", "private", "--seal-every", "1")),
                               ("private", ("--tail", "private")), ("checkpoints", ("--tail", "private", "--seal-every", "4")),
                               ("combined", ("--tail", "private", "--seal-every", "4", "--pipeline", "event", "--mapped"))):
            result[name + "-" + variant] = (*base, *extra)
    result.update({name + "-receipt": spec for name, spec in result.items()
                   if name.endswith(("-v8", "-v8-base", "-overlap", "-overlap-base", "-overlap-async"))})
    return result


def plan(names, rounds, *, known=None):
    known = cases() if known is None else known
    if not 1 <= rounds <= 100 or not names or len(names) != len(set(names)) or set(names) - known.keys():
        raise ValueError("select distinct listed cases and 1..100 rounds")
    return [[*names] if i % 2 == 0 else list(reversed(names)) for i in range(rounds)]


def _config_key(case, chunk=False):
    if chunk:
        return "DIRECT_LOOP_CHUNK" if case.startswith("loop-") else "DIRECT_CHUNK_A"
    if case.startswith("loop-"):
        return "DIRECT_LOOP_POOL" if case.startswith("loop-pool-") else "DIRECT_LOOP"
    return "DIRECT_POOL_A" if case.startswith("pool-") else "DIRECT_A"


def args_for(a, name, out, env, *, direct_key=None):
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
            args.extend(["--direct-config", env[direct_key or _config_key(name)]])
    if place != "memory":
        args.extend(["--verify-reclaim", "--window-bytes", str(68 * 37440)])
    if a.diagnose:
        args.append("--diagnose")
    if a.fence:
        args.append("--fence")
    if arm in ("local-direct", "urma-read", "urma-write") and "--direct-policy" not in flags:
        exact = _issuer(name) is not None or name.endswith(("-gpu", "-gpu-keep", "-gpu-graph", "-queue", "-d256", "-s256"))
        args.extend(["--direct-policy", "exact" if exact else a.policy])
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
            if data["arm"] in lab_review._DIRECT:
                entry.setdefault("setup_rounds_ns", []).append(dict(
                    open=data["direct_open_ns"], prepare=data["direct_prepare_ns"],
                    owner_acquire=data["direct_initial"]["direct_owner_acquire_ns"],
                    owner_install=data["direct_initial"]["direct_owner_install_ns"], release=data["release_ns"]))
                entry.setdefault("source_rounds", []).append(data["source_accounting"])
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
            if "setup_rounds_ns" in entry and "setup_rounds_ns" in series[first]:
                matches[name]["setup_per_run"] = paired(series[first]["setup_rounds_ns"], entry["setup_rounds_ns"])
    return dict(workload=keys.pop(), baseline=first, candidate_minus_baseline=matches,
                statistic="whole-run pairs; pooled nearest-rank p99 with paired cluster bootstrap", cases=series)


def child_env(env):
    settings = dict(env)
    for switch in ("HISPARSE_LAB_GPU_HITS", "HISPARSE_LAB_KEEP_NEWEST",
                   "HISPARSE_LAB_MISS_QUEUE", "HISPARSE_LAB_GRAPH",
                   "HISPARSE_LAB_QUEUE_EARLY", "HISPARSE_LAB_QUEUE_NATIVE", "HISPARSE_LAB_WRITE_BASE_BYTES",
                   "HISPARSE_PRIVATE_DATA_RECEIPT"):
        settings.pop(switch, None)
    inherit = settings.get("HISPARSE_LAB_MULTI_OMP", "0")
    if inherit not in ("0", "1"):
        raise ValueError("HISPARSE_LAB_MULTI_OMP must be 0 or 1")
    if inherit == "0":
        settings.update(OMP_NUM_THREADS="1", OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1")
    return settings


_ABLATIONS = {
    "fast-bindings": ("HISPARSE_LAB_FAST_BINDINGS", "0", "1"),
    "keep-newest": ("HISPARSE_LAB_KEEP_NEWEST", "0", "1"),
    "gpu-hits": ("HISPARSE_LAB_GPU_HITS", "0", "1"),
    "worker-plan": ("HISPARSE_LAB_WORKER_SLOTS", "0", "1"),
    "shape": ("HISPARSE_LAB_HOIST_SHAPE", "0", "1"),
    "planner": ("HISPARSE_LAB_PLAN", "python", "native"),
    "tiles": ("HISPARSE_LAB_FUSED_TILES", "0", "1"),
    "h2d": ("HISPARSE_LAB_FUSE_H2D", "0", "1"),
    "local-bindings": ("HISPARSE_LAB_LOCAL_BINDINGS", "0", "8"),
}


def _variants(a):
    if not a.ablate:
        def switches(name):
            if name.endswith("-receipt"):
                return dict(switches(name.removesuffix("-receipt")), HISPARSE_PRIVATE_DATA_RECEIPT="1")
            if name.endswith("-base"):
                if a.sequence != "decode":
                    raise ValueError("write base requires incremental decode")
                return dict(switches(name.removesuffix("-base")), HISPARSE_LAB_WRITE_BASE_BYTES="37440")
            if name == "native-graph":
                return {"HISPARSE_LAB_GRAPH": "1"}
            mode = _issuer(name)
            if (mode or name.endswith(("-gpu", "-gpu-keep", "-gpu-graph", "-s256", "-d256", "-v8"))) and a.policy != "exact":
                raise ValueError("the fixed C4 cache cases require exact reads")
            if name.endswith("-v8"):
                return {"HISPARSE_LAB_WORKER_SLOTS": "1", "HISPARSE_LAB_JOIN_NEWEST": str(int(a.sequence=="decode")),
                        "HISPARSE_LAB_ROW_FILL": "packed"}
            if mode or name.endswith("-gpu-graph"):
                queue = mode is not None
                if a.fixture and not queue:
                    raise ValueError("graph control requires CUDA")
                return {"HISPARSE_LAB_GPU_HITS": "1", "HISPARSE_LAB_KEEP_NEWEST": str(int(a.sequence == "decode")),
                        "HISPARSE_LAB_MISS_QUEUE": str(int(queue)), "HISPARSE_LAB_GRAPH": str(int(not a.fixture)),
                        "HISPARSE_LAB_QUEUE_EARLY": str(mode[0] if mode else 0),
                        "HISPARSE_LAB_QUEUE_NATIVE": str(mode[1] if mode else 0),
                        "HISPARSE_LAB_JOIN_NEWEST": "0"}
            if name.endswith(("-s256", "-d256")):
                return {"HISPARSE_LAB_ROW_ENGINE": "native", "HISPARSE_LAB_HYBRID": "0"}
            if name.endswith("-gpu-keep"):
                if a.sequence != "decode":
                    raise ValueError("keeping newest requires decode")
                return {"HISPARSE_LAB_GPU_HITS": "1", "HISPARSE_LAB_KEEP_NEWEST": "1"}
            return {"HISPARSE_LAB_GPU_HITS": "1"} if name.endswith("-gpu") else {}
        return {name: (name, switches(name)) for name in a.cases}
    if len(a.cases) != 1:
        raise ValueError("a paired ablation requires a single case")
    case = a.cases[0]
    arm, _, *flags = cases()[case]
    if _issuer(case) or case.endswith(("-receipt", "-base", "-gpu", "-gpu-keep", "-graph", "-v8", "-s256", "-d256")):
        raise ValueError("use a base case and --ablate gpu-hits")
    if a.ablate == "keep-newest" and a.sequence != "decode":
        raise ValueError("keeping newest requires decode")
    if a.ablate in ("gpu-hits", "keep-newest") and (arm not in ("local-direct", "urma-read") or flags or a.policy != "exact"):
        raise ValueError("GPU hits require unmodified exact local or READ")
    if a.ablate == "pool-chunk":
        if a.fixture or not case.startswith(("pool-read", "loop-pool-read")):
            raise ValueError("pool-chunk ablation requires pool-read or loop-pool-read, optionally with a suffix")
        return {"control": (case, {}), "candidate": (case, {})}
    if a.ablate == "source":
        if a.fixture or arm != "urma-read" or "pool-" in case:
            raise ValueError("source ablation requires read or loop-read, optionally with a suffix")
        return {"control": (case, {}), "candidate": (case.replace("read", "pool-read", 1), {})}
    if arm not in ("local-direct", "urma-read", "urma-write"):
        raise ValueError("select a resident C4 case")
    if a.ablate == "fast-bindings" and (arm != "urma-read" or a.fixture):
        raise ValueError("fast bindings require a compact URMA READ")
    if a.ablate == "local-bindings" and arm != "local-direct":
        raise ValueError("local binding comparison requires local lease mode")
    if a.ablate == "h2d" and (a.fixture or "--mapped" in flags):
        raise ValueError("fused H2D requires a non-mapped CUDA case")
    if a.ablate == "tiles" and "tiled" not in flags:
        raise ValueError("select a tiled case to compare native splitting")
    common = {"HISPARSE_LAB_PLAN": "native"} if a.ablate in ("tiles", "worker-plan") else {}
    if a.ablate == "keep-newest":
        common["HISPARSE_LAB_GPU_HITS"] = "1"
    if a.ablate == "planner":
        common["HISPARSE_LAB_FUSED_TILES"] = "0"
    key, off, on = _ABLATIONS[a.ablate]
    return {"control": (case, {**common, key: off}), "candidate": (case, {**common, key: on})}


def _check_source_configs(paths, env, *, chunk=False):
    from hisparse_onload.lab_direct import settings

    base, pool = (json.loads(Path(env[_config_key(name, chunk and i == 1)]).read_bytes())
                  for i, name in enumerate(paths))
    if (base.get("source") != ("pool" if chunk else "arena") or pool.get("source") != "pool"
            or base.get("owner_id") != pool.get("owner_id")
            or base.get("port") == pool.get("port")):
        raise ValueError("source comparison requires matching sources on distinct control ports of the same owner")
    for key in ("device", "eid_index", "library", "coherent_host", "host", "binding_cache_entries"):
        if base.get(key) != pool.get(key):
            raise ValueError(f"source comparison changed {key}")
    a, b = settings(base), settings(pool)
    if chunk and (a["pool_chunk_bytes"] != 0 or not b["pool_chunk_bytes"]):
        raise ValueError("pool-chunk requires a whole mapping baseline and positive candidate window")
    allowed = {"pool_chunk_bytes", "pool_split_bindings", "version"}
    if not chunk:
        allowed.update(("source", "pool_bytes", "pool_isolated"))
    if any(a.get(k) != b.get(k) for k in (a.keys() | b.keys()) - allowed):
        raise ValueError("source comparison changed transport parameters")


def _confirm_source(case, run, ablate, variant=None):
    if case.startswith(("pool-", "loop-pool-")):
        if run["arm"] != "urma-read" or run["direct_options"]["source"] != "pool":
            raise ValueError("pool READ path was not exercised")
        opts = run["direct_options"]
        split = opts.get("pool_split_bindings", False)
        if type(split) is not bool or opts.get("version", 3) != (4 if split else 3):
            raise ValueError("pool protocol does not match the binding mode")
        if split and not opts.get("pool_chunk_bytes"):
            raise ValueError("split pool requires a chunk window")
        if ablate == "pool-chunk":
            chunk = opts["pool_chunk_bytes"]
            if (variant == "candidate") != (chunk > 0):
                raise ValueError("pool window setting was not propagated")
    elif ablate == "source" and run["direct_options"]["source"] != "arena":
        raise ValueError("source comparison needs an arena baseline")


def _confirm_variant(run, switches):
    if not switches:
        return
    if any(run["runtime"]["flags"].get(key) != value for key, value in switches.items()):
        raise ValueError("ablation settings were not propagated")
    for key, field in (("HISPARSE_LAB_GRAPH", "cuda_graph"), ("HISPARSE_LAB_MISS_QUEUE", "miss_queue")):
        if key in switches and bool(run.get(field)) != (switches[key] == "1"):
            raise ValueError("missing active graph or queue evidence")
    if switches.get("HISPARSE_LAB_MISS_QUEUE") == "1":
        q = run["miss_queue"]
        for field in ("native", "early"):
            if q.get(field, False) != (switches.get("HISPARSE_LAB_QUEUE_" + field.upper()) == "1"):
                raise ValueError("issuer dispatch mode was not exercised")
    if "HISPARSE_PRIVATE_DATA_RECEIPT" in switches and not run["reclaim"].get("data_receipt"):
        raise ValueError("private data receipt not exercised")
    if "HISPARSE_LAB_WRITE_BASE_BYTES" in switches:
        writes = run["write_profile"]
        count = writes.get("commits", 0)
        if (count < 2 or writes.get("write_base_cache_hits") != count-1
                or writes.get("write_base_read_bytes", 0) or writes.get("write_base_cache_hit_bytes") != (count-1)*37440):
            raise ValueError("write-base control did not avoid all private prefix re-reads")
    if "HISPARSE_LAB_ROW_ENGINE" in switches:
        cache = run.get("row_cache", {})
        if (cache.get("capacity_rows") != 262144 // 584 or cache.get("engine") != "native"
                or cache.get("policy") != "segmented" or bool(run.get("mapped_confirmed")) != cache.get("direct_fill")):
            raise ValueError("missing native fixed C4 cache evidence")
    if "HISPARSE_LAB_GPU_HITS" in switches:
        if bool(run.get("gpu_directory")) != (switches["HISPARSE_LAB_GPU_HITS"] == "1"):
            raise ValueError("GPU directory not exercised")
    if "HISPARSE_LAB_FAST_BINDINGS" in switches:
        enabled = int(switches["HISPARSE_LAB_FAST_BINDINGS"])
        final = run["direct_final"]
        if (not run["direct_options"]["compact_io"] or final["direct_fast_bindings"] != enabled
                or not final["direct_transfers"]
                or final["direct_fast_read_calls"] != enabled * final["direct_transfers"]):
            raise ValueError("fast READ bindings not exercised")
    if "HISPARSE_LAB_WORKER_SLOTS" in switches:
        used = run["active"]["totals"].get("read_worker_slot_batches", 0)
        if bool(used) != (switches["HISPARSE_LAB_WORKER_SLOTS"] == "1"):
            raise ValueError("Worker slot planner was not exercised")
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
    p.add_argument("--ablate", choices=sorted([*_ABLATIONS, "source", "pool-chunk"]))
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
    direct_keys = {name: _config_key(case, a.ablate == "pool-chunk" and name == "candidate")
                   for name, (case, _) in variants.items() if cases()[case][0].startswith("urma-")}
    sessions = Counter(direct_keys.values())
    manifest.update(local_owner_sessions=local, remote_owner_sessions=manifest["owner_sessions"] - local,
                    direct_configs=direct_keys,
                    owner_sessions_by_config={k: v * a.rounds for k, v in sessions.items()})
    print(json.dumps(manifest), flush=True)
    if a.dry_run:
        return
    env = child_env(os.environ)
    for name, (case, _) in variants.items():
        args_for(a, case, a.out, env, direct_key=direct_keys.get(name))
    if a.ablate in ("source", "pool-chunk"):
        _check_source_configs(paths, env, chunk=a.ablate == "pool-chunk")
    a.out.mkdir(mode=0o700, exist_ok=False, parents=True)
    manifest["driver_sha256"] = sha256(Path(__file__).read_bytes()).hexdigest()
    (a.out / "schedule.json").write_text(json.dumps(manifest, indent=2) + "\n")
    for r, order in enumerate(orders):
        root = a.out / f"r{r:03d}"
        for name in order:
            case, overrides = variants[name]
            args = args_for(a, case, root/name, env, direct_key=direct_keys.get(name))
            cmd = [sys.executable, "-B", "-m", "onload_tests.lab_staged", *args]
            subprocess.run(cmd, check=True, env={**env, **overrides})
        data = lab_review.compare([root / name for name in order])
        for name, run in zip(order, data["runs"], strict=True):
            _confirm_source(variants[name][0], run, a.ablate, name)
            _confirm_variant(run, variants[name][1])
        (root / "comparison.json").write_text(json.dumps(data, allow_nan=False) + "\n")
    result = report(a.out, orders)
    (a.out / "paired.json").write_text(json.dumps(result, allow_nan=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
