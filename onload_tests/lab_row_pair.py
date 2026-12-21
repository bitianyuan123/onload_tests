"""Run the a245a07 Lab row-cache ablation with the existing Worker and comparison tools."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
import subprocess
import sys

from onload_tests import lab_campaign as suite, lab_review, lab_staged


def variant(name):
    if name in ("off", "m0"):
        return 0, name == "m0", False, 1, "segmented"
    match = re.fullmatch(r"([smlbd])([1-9][0-9]{0,4})", name)
    if not match:
        raise ValueError("use off, m0, s128, l256, b256, m256, d256 etc.")
    tag, kib = match.groups()
    return int(kib) * 1024, tag in "md", tag == "d", 2 if tag == "b" else 1, "lru" if tag == "l" else "segmented"


def command(a, name, out, env):
    budget, mapped, direct, hits, policy = variant(name)
    if mapped and a.fixture:
        raise ValueError("mapped needs CUDA")
    args = suite.args_for(a, a.case, out, env)
    args += ["--row-cache-bytes", str(budget), "--row-cache-policy", policy,
             "--admission-hits", str(hits), "--pipeline", a.pipeline]
    if mapped:
        args.append("--mapped")
    if direct:
        args.append("--row-cache-direct-fill")
    if a.tail == "private":
        args += ["--tail", "private", "--seal-every", str(a.seal_every)]
    lab_staged._options(lab_staged.arguments(args))
    return [sys.executable, "-B", "-m", "onload_tests.lab_staged", *args]


def verify(a, name, path):
    s = json.loads((path / "summary.json").read_text())
    budget, mapped, direct, hits, policy = variant(name)
    opts = s["direct_options"]
    target = "pool" if a.case == "pool-read" else "local-lease" if a.case == "local" else "arena"
    if (s["arm"] != suite.cases()[a.case][0] or opts["source"] != target or s["direct_policy"] != "exact"
            or bool(s.get("mapped_confirmed")) != mapped or s["pipeline"] != a.pipeline
            or s["tail_mode"] != a.tail or s["seal_every"] != a.seal_every
            or s["reclaim"]["remaining"] or not s["worker"]["closed"]):
        raise ValueError("wrong source, placement, mode or incomplete cleanup")
    c, t = s.get("row_cache"), s["totals"]
    if bool(c) != bool(budget):
        raise ValueError("requested row cache state did not take effect")
    if c:
        if (c["capacity_rows"] != budget // 584 or c["direct_fill"] != direct
                or c["policy"] != policy or c["admission_hits"] != hits):
            raise ValueError("cache configuration mismatch")
        q = t.get("row_cache_direct_rows", 0)
        loaded = t.get("row_cache_admissions", 0)
        if (not 0 <= q <= loaded <= t.get("row_cache_misses", 0)
                or (q and not direct)
                or t.get("row_cache_fill_copy_bytes", 0) != (loaded - q) * 584
                or t.get("row_cache_hit_copy_bytes", 0) != (0 if mapped else t.get("row_cache_hits", 0) * 584)):
            raise ValueError("inconsistent row copy or direct placement accounting")
        if direct and not q:
            print(f"{name}: no direct rows among measured steps, inspect warmup and fallback", flush=True)
    return opts["slab_bytes"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--case", choices=("local", "read", "write", "pool-read"), required=True)
    p.add_argument("--variants", nargs="+", required=True)
    p.add_argument("--sequence", choices=("decode", "second"), default="decode")
    p.add_argument("--pipeline", choices=("sync", "event", "tiled"), default="sync")
    p.add_argument("--tail", choices=("commit", "private"), default="commit")
    for key, val in (("rounds", 1), ("steps", 128), ("warmup", 32), ("iterations", 1024),
                     ("tile-pages", 8), ("seal-every", 0)):
        p.add_argument("--" + key, type=int, default=val)
    for opt in ("diagnose", "fence", "fixture", "run"):
        p.add_argument("--" + opt, action="store_true")
    a = p.parse_args()
    a.policy = "exact"
    if a.seal_every and a.tail != "private":
        p.error("--seal-every needs --tail private")
    if a.out.exists():
        p.error("choose an unused output directory")
    orders = suite.plan(a.variants, a.rounds, known=dict.fromkeys(a.variants))
    settings = {n: variant(n) for n in a.variants}
    sessions = Counter()
    if a.case != "local":
        sessions[suite._config_key(a.case)] = len(a.variants) * a.rounds
    manifest = dict(args={**vars(a), "out": a.out.name}, orders=orders, settings=settings,
                    owner_sessions_by_config=sessions)
    print(json.dumps(manifest), flush=True)
    env = suite.child_env(os.environ)
    if not a.run:
        for key in ("LAB", "VLLM", "RESOLVER_LIB", "ATTENTION_LIB", "DS_BASE",
                    "A_ID", "B_ID", "DIRECT_A", "DIRECT_POOL_A"):
            env.setdefault(key, key)
    for name in a.variants:
        command(a, name, a.out / name, env)
    if not a.run:
        return
    a.out.mkdir(parents=True, mode=0o700, exist_ok=False)
    (a.out / "schedule.json").write_text(json.dumps(manifest, indent=2))
    slab = set()
    for r, order in enumerate(orders):
        root = a.out / f"r{r:03d}"
        for name in order:
            print(f"round={r} variant={name}", flush=True)
            subprocess.run(command(a, name, root / name, env), env=env, check=True)
            slab.add(verify(a, name, root / name))
            if len(slab) != 1:
                raise ValueError("unmatched host slab sizes")
        checked = lab_review.compare([root / n for n in order])
        (root / "comparison.json").write_text(json.dumps(checked, allow_nan=False))
    result = suite.report(a.out, orders)
    (a.out / "paired.json").write_text(json.dumps(result, allow_nan=False, indent=2))


if __name__ == "__main__":
    main()
