"""Compare C4 row caches in independent Worker processes. Print the schedule unless --run is supplied."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
from statistics import mean
import subprocess
import sys

from hisparse_onload.lab_row_auto import CACHED, routes as auto_routes
from onload_tests import lab_campaign as suite, lab_review, lab_staged


_SWITCHES = {
    "engine": ("HISPARSE_LAB_ROW_ENGINE", "python", "native"),
    "fill": ("HISPARSE_LAB_ROW_FILL", "interleaved", "packed"),
    "templates": ("HISPARSE_LAB_ROW_TEMPLATES", "0", "1"),
    "hybrid": ("HISPARSE_LAB_HYBRID", "0", "1"),
    "reuse": ("HISPARSE_LAB_ROW_REUSE", "0", "1"),
    "slots": ("HISPARSE_LAB_WORKER_SLOTS", "0", "1"),
    "join": ("HISPARSE_LAB_JOIN_NEWEST", "0", "1"),
    "fast": ("HISPARSE_LAB_ROW_FAST", "0", "1"),
    "overlap": ("HISPARSE_LAB_ROW_OVERLAP_MIN", "0", "1"),
}
_EFFECTIVE = {"engine": "engine", "fill": "fill", "templates": "templates_enabled",
              "hybrid": "hybrid", "reuse": "reuse_enabled", "fast": "fast_enabled",
              "overlap": "overlap_min", "join": "join_enabled"}
_AUTO_FLAGS = dict(HISPARSE_LAB_ROW_ENGINE="native", HISPARSE_LAB_ROW_FILL="interleaved",
                   HISPARSE_LAB_HYBRID="0", HISPARSE_LAB_ROW_REUSE="1", HISPARSE_LAB_ROW_TEMPLATES="1")
_AUTO_TILES = {r: f"row_auto_{r}_tiles" for r in ("off", *CACHED)}


def variant(name):
    if name in ("off", "m0"):
        return 0, name == "m0", False, 1, "segmented"
    match = re.fullmatch(r"([smlbda])([1-9][0-9]{0,4})", name)
    if not match:
        raise ValueError("use off, m0, s128, l256, b256, m256, d256, a256 etc.")
    tag, kib = match.groups()
    return int(kib) * 1024, tag in "md", tag == "d", 2 if tag == "b" else 1, "lru" if tag == "l" else "segmented"


def _expected_routes(a):
    placement = "fixture" if a.fixture else suite.cases()[a.case][1]
    return list(auto_routes(placement, a.row_routes, not a.fixture))


def _auto_options(a):
    if not any(name.startswith("a") for name in a.variants):
        if a.row_epoch is not None or a.row_routes is not None:
            raise ValueError("--row-epoch and --row-routes require an aK variant")
        return
    if a.ablate or a.compare_defaults:
        raise ValueError("compare aK with fixed variants, not a switch ablation")
    if all(name.startswith("a") for name in a.variants):
        for key, (flag, _, _) in _SWITCHES.items():
            if key != "slots" and getattr(a, key) not in (None, _AUTO_FLAGS.get(flag), "auto"):
                raise ValueError(f"--{key} conflicts with aK, use --row-routes to select candidates")
    if os.getenv("HISPARSE_LAB_PLAN") == "python":
        raise ValueError("automatic routing requires the native C4 planner")
    if a.row_epoch is None:
        a.row_epoch = 16
    if not 4 <= a.row_epoch <= 256:
        raise ValueError("--row-epoch must be in 4..256")
    _expected_routes(a)


def _cases(a):
    _auto_options(a)
    common = {}
    if a.compare_defaults:
        if (a.ablate or len(a.variants) != 1 or not a.variants[0].startswith("s")
                or any(getattr(a, key) is not None for key in _SWITCHES)):
            raise ValueError("--compare-defaults requires a single sK and no switch overrides")
        if os.getenv("HISPARSE_LAB_PLAN") == "python":
            raise ValueError("comparing cache defaults requires the native C4 planner")
        variant(a.variants[0])
        return {label: (a.variants[0], {spec[0]: flags[key] for key, spec in _SWITCHES.items() if key in flags})
                for label, flags in (
                    ("control", dict(engine="python", templates="1", reuse="0", hybrid="0", fill="interleaved")),
                    ("candidate", dict(engine="native", templates="1", reuse="1", hybrid="0", fill="interleaved")))}
    fixed = {"fast": {"engine": "native"}, "overlap": {"engine": "native", "fast": "1", "hybrid": "0"},
             "engine": {"fill": "interleaved", "templates": "0", "reuse": "0", "fast": "0"},
             "fill": {"engine": "native"}, "reuse": {"engine": "native"},
             "templates": {"engine": a.engine or "python", "reuse": "0"}}.get(a.ablate, {})
    for key, (flag, off, on) in _SWITCHES.items():
        value = getattr(a, key)
        if key == a.ablate:
            if value is not None:
                raise ValueError(f"--ablate {key} already selects both settings")
            continue
        if key in fixed and value is not None and value != fixed[key]:
            raise ValueError(f"--ablate {a.ablate} requires --{key} {fixed[key]}")
        value = fixed.get(key, value if value is not None else os.environ.get(flag))
        if value is not None:
            extra = ((key == "overlap" and value.isdecimal() and 0 <= int(value) <= 512)
                     or (key == "engine" and value == "auto"))
            if value not in (off, on) and not extra:
                raise ValueError(f"unexpected setting for {flag}")
            common[flag] = value
    if a.ablate:
        if len(a.variants) != 1 or not variant(a.variants[0])[0]:
            raise ValueError("an ablation requires exactly one cache-enabled variant")
        flag, control, candidate = _SWITCHES[a.ablate]
        cases = {k: (a.variants[0], {**common, flag: setting})
                 for k, setting in (("control", control), ("candidate", candidate))}
    else:
        if len(set(a.variants)) != len(a.variants):
            raise ValueError("choose distinct variants")
        cases = {name: (name, common.copy()) for name in a.variants}
    if (a.ablate == "fill" or a.fill == "packed") and not any(variant(name)[2] for name in a.variants):
        raise ValueError("packed fill requires a dK variant")
    for name, switches in cases.values():
        budget, mapped, direct, _, _ = variant(name)
        if name.startswith("a"):
            switches.update(_AUTO_FLAGS)
            continue
        if not budget and a.hybrid is None:
            switches["HISPARSE_LAB_HYBRID"] = "0"
        if switches.get("HISPARSE_LAB_ROW_FAST") == "1":
            if switches.get("HISPARSE_LAB_ROW_ENGINE") == "python":
                raise ValueError("direct descriptor output requires a native row cache")
            switches["HISPARSE_LAB_ROW_ENGINE"] = "native"
        if switches.get("HISPARSE_LAB_HYBRID") == "1" and (not budget or not mapped or direct):
            raise ValueError("hybrid requires an mK variant with K > 0")
        if switches.get("HISPARSE_LAB_ROW_REUSE") == "1":
            if not budget or mapped or switches.get("HISPARSE_LAB_ROW_ENGINE") == "python":
                raise ValueError("reuse requires a native compact cache (sK, bK, lK)")
            switches["HISPARSE_LAB_ROW_ENGINE"] = "native"
        if not direct:
            switches["HISPARSE_LAB_ROW_FILL"] = "interleaved"
        if switches.get("HISPARSE_LAB_ROW_FILL") == "packed":
            if switches.get("HISPARSE_LAB_ROW_ENGINE") == "python":
                raise ValueError("packed fill requires native row engine")
            switches["HISPARSE_LAB_ROW_ENGINE"] = "native"
        if switches.get("HISPARSE_LAB_ROW_ENGINE") == "native" and os.getenv("HISPARSE_LAB_PLAN") == "python":
            raise ValueError("native row engine needs a native C4 planner")
    return cases


def command(a, name, out, env):
    budget, mapped, direct, hits, policy = variant(name)
    if mapped and a.fixture:
        raise ValueError("mapped needs CUDA")
    args = suite.args_for(a, a.case, out, env)
    args += ["--row-cache-bytes", str(budget), "--row-cache-policy", policy,
             "--admission-hits", str(hits), "--pipeline", a.pipeline]
    if name.startswith("a"):
        args += ["--row-auto", "--row-epoch", str(a.row_epoch)]
        if a.row_routes is not None:
            args += ["--row-routes", a.row_routes]
    if mapped:
        args.append("--mapped")
    if direct:
        args.append("--row-cache-direct-fill")
    if a.tail == "private":
        args += ["--tail", "private", "--seal-every", str(a.seal_every)]
    with lab_staged.settings({k: env[k] for k, *_ in _SWITCHES.values() if k in env}):
        lab_staged._options(lab_staged.arguments(args))
    return [sys.executable, "-B", "-m", "onload_tests.lab_staged", *args]


def _verify_switches(cache, totals, switches):
    for key, field in _EFFECTIVE.items():
        requested = switches.get(_SWITCHES[key][0])
        if requested is not None and requested != "auto":
            expected = (requested == "1") if key in ("templates", "hybrid", "reuse", "fast", "join") else requested
            if key == "overlap":
                expected = int(requested)
            if cache.get(field, 0 if key in ("fast", "overlap") else None) != expected:
                raise ValueError(f"row cache did not activate {key}={requested}")
    if cache.get("engine") not in ("native", "python") or cache.get("fill") not in ("interleaved", "packed"):
        raise ValueError("missing engine or fill path evidence")
    if cache["fill"] == "packed" and (not cache["direct_fill"] or cache["engine"] != "native"):
        raise ValueError("packed fill without native direct placement")
    reuse = totals.get("row_cache_plan_reuses", 0) + totals.get("row_cache_shape_reuses", 0)
    if not cache["templates_enabled"] and reuse:
        raise ValueError("template reuse while disabled")
    if not cache["reuse_enabled"] and totals.get("row_cache_reused_bytes", 0):
        raise ValueError("scratch reuse while disabled")
    hybrid = cache["hybrid"]
    for count, expected in (("read_lab_hybrid_calls", "direct_transfers"),
                            ("read_lab_hybrid_cold_bytes", "direct_bytes"),
                            ("read_lab_hybrid_tiles", "row_cache_tiles")):
        if totals.get(count, 0) != (totals.get(expected, 0) if hybrid else 0):
            raise ValueError("inconsistent hybrid counters")
    if hybrid and (totals.get("read_direct_h2d_calls", 0) != totals.get("direct_transfers", 0)
                   or totals.get("read_direct_h2d_bytes", 0) != totals.get("direct_bytes", 0)):
        raise ValueError("hybrid H2D did not match cold rows")


def _verify_auto(a, s, budget):
    auto = s.get("row_auto")
    if (not isinstance(auto, dict) or auto.get("budget_bytes") != budget or auto.get("epoch") != a.row_epoch
            or not isinstance(auto.get("decisions"), list)):
        raise ValueError("missing or mismatched automatic row policy")
    routes = auto.get("routes")
    if routes != _expected_routes(a) or auto.get("current") not in routes:
        raise ValueError("unapproved or invalid automatic row routes")
    counts = {r: s["totals"].get(k, 0) for r, k in _AUTO_TILES.items()}
    if not sum(counts.values()) or any(v < 0 or (v and r not in routes) for r, v in counts.items()):
        raise ValueError("missing or unapproved automatic row traffic")
    cache = s.get("row_cache")
    if cache is not None and (cache.get("capacity_rows") != budget // 584
                              or cache.get("engine") != "native" or cache.get("held_rows") != 0):
        raise ValueError("automatic cache capacity, engine or outstanding rows mismatch")


def verify(a, name, path, switches):
    s = json.loads((path / "summary.json").read_text())
    budget, mapped, direct, hits, policy = variant(name)
    opts = s["direct_options"]
    if any(s["runtime"]["flags"].get(k) != v for k, v in switches.items()):
        raise ValueError("Worker environment differs from the requested settings")
    target = "pool" if a.case == "pool-read" else "local-lease" if a.case == "local" else "arena"
    expected_arm, placement = suite.cases()[a.case]
    if (s["arm"] != expected_arm or opts["source"] != target or s["direct_policy"] != "exact"
            or s["placement"] != ("fixture" if a.fixture else placement)
            or s["sequence"] != a.sequence or s["tile_pages"] != a.tile_pages
            or s["samples"] != (a.steps if a.sequence == "decode" else a.iterations)
            or (not name.startswith("a") and bool(s.get("mapped_confirmed")) != mapped)
            or s["pipeline"] != a.pipeline
            or s["tail_mode"] != a.tail or s["seal_every"] != a.seal_every
            or s["reclaim"]["remaining"] or not s["worker"]["closed"]):
        raise ValueError("wrong source, placement, mode or incomplete cleanup")
    c, t = s.get("row_cache"), s["totals"]
    if "HISPARSE_LAB_WORKER_SLOTS" in switches:
        if bool(t.get("read_worker_slot_batches")) != (switches["HISPARSE_LAB_WORKER_SLOTS"] == "1"):
            raise ValueError("Worker slot mode not exercised")
    if c and c.get("overlap_min"):
        if (c["overlap_granule"] != int(s["runtime"]["flags"]["HISPARSE_LAB_ROW_GRANULE"])
                or t.get("row_cache_overlap_candidates", 0) !=
                t.get("row_cache_overlap_tiles", 0) + t.get("row_cache_overlap_conflicts", 0)):
            raise ValueError("unaccounted C4 overlap candidates")
    if name.startswith("a"):
        _verify_auto(a, s, budget)
        return s
    if s.get("row_auto") is not None:
        raise ValueError("a fixed route unexpectedly used the automatic row policy")
    if bool(c) != bool(budget):
        raise ValueError("requested row cache state did not take effect")
    if c:
        if (c["capacity_rows"] != budget // 584 or c["direct_fill"] != direct
                or c["policy"] != policy or c["admission_hits"] != hits):
            raise ValueError("cache configuration mismatch")
        _verify_switches(c, t, switches)
        if (c["hybrid"] and (not mapped or direct)
                or c["reuse_enabled"] and (mapped or c["engine"] != "native")):
            raise ValueError("invalid hybrid or scratch reuse path")
        q = t.get("row_cache_direct_rows", 0)
        loaded = t.get("row_cache_admissions", 0)
        reused = t.get("row_cache_reused_bytes", 0)
        hot = 0 if mapped else t.get("row_cache_hits", 0) * 584
        if (not 0 <= q <= loaded <= t.get("row_cache_misses", 0)
                or (q and not direct)
                or not 0 <= reused <= hot or reused % 584
                or t.get("row_cache_fill_copy_bytes", 0) != (loaded - q) * 584
                or t.get("row_cache_hit_copy_bytes", 0) != hot - reused):
            raise ValueError("inconsistent row copy or direct placement accounting")
        if direct and not q:
            print(f"{name}: no direct rows among measured steps, inspect warmup and fallback", flush=True)
    return s


_COUNTERS = ("read_selected_bytes", "direct_bytes", "direct_transfers", "direct_local_copy_bytes",
             "row_cache_hits", "row_cache_misses", "row_cache_admissions", "row_cache_direct_rows",
             "row_cache_hit_copy_bytes", "row_cache_reused_bytes", "row_cache_fill_copy_bytes", "row_cache_plan_reuses",
             "row_cache_shape_reuses", "row_cache_plan_ns", "row_cache_assemble_ns",
             "read_worker_slot_batches", "read_joined_calls", "row_cache_overlap_candidates",
             "row_cache_overlap_conflicts", "row_cache_overlap_tiles", "row_cache_overlap_wait_ns", "row_cache_overlap_selected_bytes",
             "direct_wr_count", "direct_sge_count",
             "direct_post_calls", "direct_cqe_count", "direct_poll_calls", "direct_empty_polls",
             "read_direct_h2d_bytes", "read_lab_hybrid_cold_bytes", *_AUTO_TILES.values(),
             "row_auto_bypass_rows", "row_auto_decision_ns")


def _traffic(totals):
    result = {k: totals.get(k, 0) for k in _COUNTERS}
    hits, cold = result["row_cache_hits"], result["row_cache_misses"]
    result["row_cache_template_reuses"] = result["row_cache_plan_reuses"] + result["row_cache_shape_reuses"]
    result["row_hit_fraction"] = hits / (hits + cold) if hits + cold else None
    total = hits + cold + result["row_auto_bypass_rows"]
    result["served_by_cache_fraction"] = hits / total if total else None
    result["direct_fill_fraction"] = result["row_cache_direct_rows"] / cold if cold else None
    return result


def _summarize_traffic(result, measurements, ablate):
    baseline = result["baseline"]
    result["worker_processes"] = sum(map(len, measurements.values()))
    for name, runs in measurements.items():
        case = result["cases"][name]
        case["worker_processes"] = len(runs)
        case["traffic"] = runs
        if name == baseline:
            continue
        comparison = result["candidate_minus_baseline"][name]
        pairs = list(zip(measurements[baseline], runs, strict=True))
        deltas = {}
        for phase in ("measured", "active"):
            deltas[phase] = {}
            for metric in runs[0][phase]:
                values = [(a[phase][metric], b[phase][metric]) for a, b in pairs]
                deltas[phase][metric] = (mean(y - x for x, y in values)
                                         if all(x is not None and y is not None for x, y in values) else None)
        comparison["mean_paired_traffic_delta"] = deltas
        counter = {"slots": "read_worker_slot_batches", "join": "read_joined_calls", "overlap": "row_cache_overlap_tiles",
                   "fill": "row_cache_direct_rows", "templates": "row_cache_template_reuses",
                   "hybrid": "read_lab_hybrid_cold_bytes", "reuse": "row_cache_reused_bytes"}.get(ablate)
        if counter:
            applied = sum(run["measured"][counter] > 0 for run in runs)
            comparison["exercised_runs"] = applied
            if applied != len(runs):
                print(f"{name}: {counter} active in {applied}/{len(runs)} runs; check warmup and fallback", flush=True)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--case", choices=("local", "read", "write", "pool-read"), required=True)
    p.add_argument("--variants", nargs="+", required=True,
                   help="off, m0 or KiB prefixed by s (segmented), l (LRU), b (second hit), m (mapped), d (direct), a (auto)")
    p.add_argument("--row-routes", help="aK only: candidates from compact,mapped,direct,hybrid. Off remains available")
    p.add_argument("--row-epoch", type=int, help="aK only: routing epoch length, 4..256 (default 16)")
    p.add_argument("--compare-defaults", action="store_true",
                   help="pair the original Python and native compact defaults on the same sK trajectory")
    p.add_argument("--ablate", action="append", choices=tuple(_SWITCHES),
                   help="compare one switch on exactly one cached variant, e.g. --variants d256 --ablate fill")
    p.add_argument("--engine", choices=("auto", "python", "native"))
    p.add_argument("--fill", choices=("interleaved", "packed"))
    p.add_argument("--templates", choices=("0", "1"))
    p.add_argument("--reuse", choices=("0", "1"), help="reuse scratch contents with the native compact engine")
    p.add_argument("--slots", choices=("0", "1"), help="plan Worker C4 slots natively")
    p.add_argument("--join", choices=("0", "1"), help="submit newest and historical C4 rows in one Worker call")
    p.add_argument("--fast", choices=("0", "1"), help="write native row descriptors directly to the consumer")
    p.add_argument("--overlap", help="mapped hot-row threshold for overlapping an URMA cold read (0..512)")
    p.add_argument("--hybrid", action="store_const", const="1", help="copy cold rows to the device for mK")
    p.add_argument("--sequence", choices=("decode", "second"), default="decode")
    p.add_argument("--pipeline", choices=("sync", "event", "tiled"), default="sync")
    p.add_argument("--tail", choices=("commit", "private"), default="commit")
    for key, val in (("rounds", 1), ("steps", 128), ("warmup", 32), ("iterations", 1024),
                     ("tile-pages", 8), ("seal-every", 0)):
        p.add_argument("--" + key, type=int, default=val)
    for opt in ("diagnose", "fence", "fixture", "run"):
        p.add_argument("--" + opt, action="store_true")
    a = p.parse_args(argv)
    if a.ablate:
        if len(a.ablate) != 1:
            p.error("compare one switch at a time")
        a.ablate = a.ablate[0]
    a.policy = "exact"
    if a.seal_every and a.tail != "private":
        p.error("--seal-every needs --tail private")
    if a.out.exists():
        p.error("choose an unused output directory")
    try:
        cases = _cases(a)
        orders = suite.plan(list(cases), a.rounds, known=cases)
    except ValueError as exc:
        p.error(str(exc))
    settings = {n: variant(n) for n in a.variants}
    sessions = Counter()
    if a.case != "local":
        sessions[suite._config_key(a.case)] = len(cases) * a.rounds
    manifest = dict(args={**vars(a), "out": a.out.name}, orders=orders, settings=settings,
                    variants=cases, owner_sessions_by_config=sessions, worker_processes=len(cases) * a.rounds)
    env = suite.child_env(os.environ)
    if not a.run:
        for key in ("LAB", "VLLM", "RESOLVER_LIB", "ATTENTION_LIB", "DS_BASE",
                    "A_ID", "B_ID", "DIRECT_A", "DIRECT_POOL_A"):
            env.setdefault(key, key)
    try:
        for label, (name, switches) in cases.items():
            command(a, name, a.out / label, {**env, **switches})
    except (KeyError, ValueError, lab_staged.ProbeError) as exc:
        p.error(f"invalid replay settings or missing environment variable: {exc}")
    print(json.dumps(manifest), flush=True)
    if not a.run:
        return
    a.out.mkdir(parents=True, mode=0o700, exist_ok=False)
    (a.out / "schedule.json").write_text(json.dumps(manifest, indent=2))
    slab = set()
    effective = {}
    measurements = {name: [] for name in cases}
    for r, order in enumerate(orders):
        root = a.out / f"r{r:03d}"
        summaries = {}
        for label in order:
            name, switches = cases[label]
            child = {**env, **switches}
            print(f"round={r} arm={label} variant={name}", flush=True)
            subprocess.run(command(a, name, root / label, child), env=child, check=True)
            summaries[label] = verify(a, name, root / label, switches)
            cache = summaries[label].get("row_cache")
            auto = summaries[label].get("row_auto")
            if auto:
                actual = dict(auto=True, engine="disabled" if auto["routes"] == ["off"] else "native",
                              budget_bytes=auto["budget_bytes"], epoch=auto["epoch"],
                              routes=auto["routes"], requested_routes=a.row_routes.split(",") if a.row_routes else None)
            else:
                actual = {key: cache.get(field, 0) for key, field in _EFFECTIVE.items()} if cache else {}
            actual["slots"] = bool(summaries[label]["totals"].get("read_worker_slot_batches"))
            if effective.setdefault(label, actual) != actual:
                raise ValueError("row cache path changed between rounds")
            slab.add(summaries[label]["direct_options"]["slab_bytes"])
            if len(slab) != 1:
                raise ValueError("unmatched host slab sizes")
        if a.ablate or a.compare_defaults:
            expected = {"engine", "reuse"} if a.compare_defaults else {a.ablate}
            compared = set(_EFFECTIVE) | {"slots"}
            if a.compare_defaults:
                compared.remove("fast")
            if {k for k in compared if effective["control"][k] != effective["candidate"][k]} != expected:
                raise ValueError("the two cache paths must differ only by the requested switches")
        checked = lab_review.compare([root / n for n in order])
        for label, run in zip(order, checked["runs"], strict=True):
            sample = dict(measured=_traffic(summaries[label]["totals"]), active=_traffic(run["active"]["totals"]))
            auto = summaries[label].get("row_auto")
            if auto:
                sample["row_auto"] = auto
            measurements[label].append(sample)
        (root / "comparison.json").write_text(json.dumps(checked, allow_nan=False))
    result = suite.report(a.out, orders)
    for label, actual in effective.items():
        result["cases"][label].update(variant=cases[label][0], effective=actual)
    _summarize_traffic(result, measurements, a.ablate)
    (a.out / "paired.json").write_text(json.dumps(result, allow_nan=False, indent=2))


if __name__ == "__main__":
    main()
