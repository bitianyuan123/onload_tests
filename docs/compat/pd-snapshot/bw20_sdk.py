"""One D PID per test. Preflight every configuration, verify each SDK trace and retain counterexamples."""

import argparse
import csv
import itertools
import json
import os
import subprocess
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from statistics import mean

import bw12_ds
import bw14_scope
import bw18_sdk
from bw5_native import check

# Keep the B089 issuer geometry identical across all D-side ablations.
BASE = {
    "PHYSICAL_INDEX": 0,
    "LINEAR_PLAN": 0,
    "PLAN_THREADS": 1,
    "BATCH_PIN": 0,
    "BATCH_PIN_MIN": 256,
    "GROUP_BLOCK": 0,
    "CQ_FOLD": 0,
    "REAP_BURST": 1,
}
ALL = dict(
    BASE, PHYSICAL_INDEX=1, LINEAR_PLAN=1, PLAN_THREADS=4, BATCH_PIN=1, GROUP_BLOCK=1, CQ_FOLD=1, REAP_BURST=4
)
ARMS = {
    "base": BASE,
    "full": ALL,
    "index": dict(BASE, PHYSICAL_INDEX=1, LINEAR_PLAN=1),
    "pins": dict(BASE, BATCH_PIN=1),
    "groups": dict(BASE, GROUP_BLOCK=1),
    "fold": dict(BASE, CQ_FOLD=1),
    "burst": dict(BASE, REAP_BURST=4),
}
ARMS.update({f"t{n}": dict(ALL, PLAN_THREADS=n) for n in (1, 2, 8)})
GRIDS = {
    "scale": ("tiny", "small", "medium", "half", "batch", "batch128", "batch256"),
    "fixed": ("large", "fixed4", "fixed16", "fixed32", "fixed64", "fixed128", "fixed256"),
    "deep": ("shallow80", "capacity80"),
    "scan": ("medium", "fixed16", "wide", "deep64"),
    "check": ("small", "fixed4"),
    "holdout": ("small", "fixed16", "wide", "capacity80"),
}


@dataclass
class Run:
    shape: str
    pattern: str
    arm: str
    windows: int
    seed: int = 2026
    seeded_scatter: bool = False

    def cmd(self, action, root, memory):
        cmd = [
            sys.executable,
            "-B",
            str(Path(__file__).with_name("bw12_ds.py")),
            action,
            self.shape,
            "--pattern",
            self.pattern,
            "--windows",
            str(self.windows),
            "--cycle",
            "64",
            "--template-mib",
            "512",
            "--memory-mib",
            str(memory),
        ]
        cmd.extend(("--seed", str(self.seed)))
        if self.seeded_scatter:
            cmd.append("--seeded-scatter")
        if action == "run":
            cmd.extend(("--out", str(root)))
        return cmd

    def env(self):
        return dict(os.environ, **{"DS_NATIVE_READ_" + k: str(v) for k, v in ARMS[self.arm].items()})


def matrix(group, arm, windows):
    for shape in GRIDS[group]:
        for pattern in ("first128", "scatter") if shape == "capacity80" and group == "deep" else ("scatter",):
            candidates = list(ARMS) if group == "scan" else ["base", arm, arm, "base"]
            for a in candidates:
                holdout = group == "holdout"
                yield Run(shape, pattern, a, windows, 3037 if holdout else 2026, holdout)


def expected_paths(root, group, arm, windows):
    return [(test, root / f"{i:03}-{test.shape}-{test.pattern}-{test.arm}.json")
            for i, test in enumerate(matrix(group, arm, windows))]


def score(test, data):
    bw18_sdk.lifecycle(data)
    evidence = bw18_sdk.pressure(data)
    check(
        evidence["shape"] == test.shape
        and evidence["pattern"] == test.pattern
        and evidence["windows"] == test.windows
        and evidence["amplification"] == 1
        and evidence["mode"] == "client",
        "unexpected SDK call",
    )
    cfg = data["config"]
    check(cfg["seed"] == test.seed and cfg.get("seeded_scatter", False) is test.seeded_scatter,
          "wrong SDK trace seed or scatter policy")
    settings = data["client_settings"]
    check(all(settings.get(k) == v for k, v in ARMS[test.arm].items()), "unexpected SDK policy")
    samples = data["samples"]
    count = lambda name: sum(s["native"].get(name, 0) for s in samples)
    check(
        not count("physical_index_batches") or ARMS[test.arm]["PHYSICAL_INDEX"], "unrequested physical lookup"
    )
    if ARMS[test.arm]["PHYSICAL_INDEX"]:
        check(
            count("physical_index_batches") == len(samples)
            and count("physical_index_hits")
            and not count("physical_index_fallbacks"),
            "unproven physical index",
        )
    if ARMS[test.arm]["PLAN_THREADS"] > 1 and min(s["oracle"]["unique_pages"] for s in samples) >= 2048:
        check(
            count("parallel_plan_batches") == len(samples)
            and count("parallel_plan_shards") >= 2 * len(samples),
            "parallel partition did not run",
        )
    times = [s["elapsed_ns"] for s in samples]
    d = bw14_scope.distribution(times)
    normalized = {k: v for k, v in settings.items() if k not in BASE}
    keys = mean(s["oracle"]["parent_keys"] for s in samples)
    return dict(
        **asdict(test),
        requests=cfg["requests"],
        rows=cfg["rows"],
        history_pages=cfg["pages"],
        mean_keys=keys,
        logical_GBps=evidence["call_GBps"],
        series_GBps=evidence["entire_harness_GBps"],
        p50_us=d["p50_us"],
        p99_us=d["p99_us"],
        calls=len(times),
        cpu_us=mean(s["process_cpu_ns"] for s in samples) / 1000,
        plan_us=mean(s["sdk_ns"]["read_index_plan_ns"] for s in samples) / 1000,
        native_us=mean(s["sdk_ns"]["read_index_native_ns"] for s in samples) / 1000,
        wr=evidence["wr"],
        posts=evidence["post"],
        rail_bytes=evidence["rail_B"],
        hits=count("physical_index_hits"),
        shards=count("parallel_plan_shards"),
        trace=evidence["trace"],
        settings=bw18_sdk.fingerprint(
            [
                normalized,
                data.get("bw14_match"),
                cfg["chain"],
                cfg["depth"],
                cfg["events"],
                cfg["exact_rails"],
            ]
        ),
        start=data["clock"]["begin_monotonic_ns"],
        end=data["clock"]["end_monotonic_ns"],
    )


def compare(rows, group):
    check(len({row["settings"] for row in rows}) == 1, "changed rail or submission geometry")
    for a, b in itertools.pairwise(rows):
        check(a["end"] < b["start"], "overlapping, duplicated or out-of-order runs")
    results = []
    step = len(ARMS) if group == "scan" else 4
    for i in range(0, len(rows), step):
        block = rows[i : i + step]
        check(
            len(block) == step and len({(r["trace"], r["wr"], r["posts"]) for r in block}) == 1,
            "changed trace or WR count",
        )
        if group == "scan":
            continue
        a, b, c, d = block
        check(a["arm"] == d["arm"] == "base" and b["arm"] == c["arm"] != "base", "require ABBA")
        result = {k: a[k] for k in ("shape", "pattern")}
        for k in ("p50_us", "p99_us", "cpu_us", "plan_us", "native_us", "logical_GBps"):
            result[k + "_ratios"] = [b[k] / a[k], c[k] / d[k]]
        results.append(result)
    return results


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=("plan", "run", "audit"))
    p.add_argument("group", choices=GRIDS)
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("--memory-mib", type=int, required=True)
    p.add_argument("--arm", default="full", choices=sorted(set(ARMS) - {"base"}))
    p.add_argument("--windows", default=128, type=int)
    a = p.parse_args()
    check(128 <= a.windows <= 1024 and a.memory_mib > 0, "invalid windows or host budget")
    root = a.out
    root.mkdir(parents=True, exist_ok=True)
    tests, paths = zip(*expected_paths(root, a.group, a.arm, a.windows))
    if a.action != "audit":
        check(os.getenv("BW12_MODE") == "client" and os.getenv("BW5_TRUSTED") == "1", "need trusted D shell")
        for key in (
            "FAST_ROWS",
            "BOUND_PLAN",
            "DENSE_PLAN",
            "COMPACT_PLAN",
            "CONCURRENCY",
            "GROUP_WAIT",
            "CHAIN_ROUTES",
            "SQ_PIPELINE",
            "POST_BURST",
        ):
            check(os.getenv("DS_NATIVE_READ_" + key) == "1", "missing D policy " + key)
        seen = set()
        for t, path in zip(tests, paths, strict=False):
            requests, _, pages = bw12_ds.SHAPES[t.shape]
            check(
                requests * pages // 64 <= int(os.getenv("DS_NATIVE_READ_WINDOW_KEYS", "32768")),
                "increase DS_NATIVE_READ_WINDOW_KEYS",
            )
            if (t.shape, t.pattern) not in seen:
                subprocess.run(t.cmd("plan", path, a.memory_mib), env=t.env(), check=True)
                seen.add((t.shape, t.pattern))
        if a.action == "plan":
            print(json.dumps([asdict(t) for t in tests]))
            return
        for t, path in zip(tests, paths, strict=False):
            if not path.exists():
                check(not path.with_suffix(".private").exists(), "resolve private recovery journal")
                with path.with_suffix(".log").open("x") as err:
                    subprocess.run(
                        t.cmd("run", path, a.memory_mib),
                        env=t.env(),
                        stdout=subprocess.DEVNULL,
                        stderr=err,
                        check=True,
                    )
    missing = [s.name for s in paths if not s.is_file() or s.with_suffix(".private").exists()]
    check(not missing, "missing runs or active journals " + str(missing))
    rows = [score(t, json.loads(path.read_text())) for t, path in zip(tests, paths, strict=False)]
    pairs = compare(rows, a.group)
    with (root / "score.csv").open("w") as dst:
        w = csv.DictWriter(dst, list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(json.dumps({"group": a.group, "runs": len(rows), "paired": pairs}, allow_nan=False))


if __name__ == "__main__":
    main()
