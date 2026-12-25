"""Validate B089 READ chain evidence and paired indexed runs, separately from transport timing."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

from compare_extents import quantiles
from probe_pd import require
from replay_gc import coincidence
from row_decode import SHAPES, TIMINGS, check, counters
from shared_decode import check_step


def validate_trace(data, enabled, serial):
    def value(key):
        return data.get(key, 0)

    if not enabled:
        require(not any(v for k, v in data.items() if k.startswith("trace_")), "instrumented issuer in timing run")
        return
    posts = value("posts")
    require(value("trace_batches") == value("batches") > 0 and value("trace_chains") == posts > 0,
            "incomplete issuer trace, check A Worker / direct client and protocol")
    require(value("trace_wait_ready") + value("trace_wait_pending") == posts, "missing wait observation")
    require(value("trace_pending_ns") + value("trace_notify_to_return_ns") == value("wait_ns"),
            "wait accounting mismatch")
    require(value("trace_windows") <= min(posts, 16 * value("trace_batches"))
            and value("trace_overlap_batches") <= min(value("trace_windows"), value("trace_batches"))
            and bool(value("trace_overlap_batches")) == bool(value("trace_overlap_ns")),
            "invalid overlap evidence")
    require(not serial or not value("trace_overlap_batches"), "overlap on serial control")


def shared(path):
    run = json.loads(path.read_text())
    args = SimpleNamespace(**run)
    require(args.status == "pass" and args.steps == len(args.samples) > 0, "missing shared samples")
    total = Counter()
    for sample in args.samples:
        data = sample["native"]
        check_step(args, sample, data)
        validate_trace(data, True, args.limit == 1 or args.schedule in ("batch", "serial"))
        total.update(data)
    return dict(trial=path.stem, mode=args.mode, steps=args.steps, calls=total["batches"], posts=total["posts"],
                **{k: total[k] for k in sorted(total) if k.startswith("trace_")},
                overlap_batches=total["trace_overlap_batches"])


def load(directory, enabled):
    info = json.loads((directory / "indexed.json").read_text())
    raw = (directory / "indexed.jsonl").read_bytes()
    require(info["status"] == "pass" and info["arm"] == "indexed" and info["table"] == "local"
            and info["check_compact_plan"] and info["raw_sha256"] == hashlib.sha256(raw).hexdigest(),
            "unverified indexed data")
    samples = [json.loads(line) for line in raw.splitlines()]
    args = SimpleNamespace(**info)
    require(len(samples) == args.steps > 0 and not args.steps % len(SHAPES), "partial trace")
    require(args.index_slots == args.requests and args.indexed_pages == args.pages * args.requests
            and args.index_build_ns > 0 and args.index_clear_ns > 0, "incomplete table")
    for i, sample in enumerate(samples):
        require(i == sample["step"] and args.gc_policy["trace"] == ("gc" in sample), "step or GC trace mismatch")
        check(args, sample)
        validate_trace(sample["native"], enabled, True)
        expected = sample["sdk"]["read_index_keys"] if args.compact_plan else 0
        require(sample["native"].get("compact_plan_keys", 0) == expected, "wrong compact key count")
    return info, samples


def verify_conditions(info, axis, candidate, ref):
    for key in ("mode", "profile", "inputs", "digest", "warmup", "steps", "pages", "requests"):
        require(ref[key] == info[key], f"unpaired {key}")
    policy, base = info["gc_policy"], ref["gc_policy"]
    require(info["compact_plan"] == (candidate or axis == "gc"), "wrong plan arm")
    require(policy["enabled"] and not policy["frozen"] and policy["override"] == (candidate and axis == "gc"),
            "unexpected GC intervention")
    require(all(policy[k] == base[k] for k in ("python", "trace", "enabled", "frozen")), "GC runtime mismatch")
    require(policy["thresholds"] == ([1000000, 1000, 1000] if policy["override"] else base["thresholds"]),
            "wrong GC thresholds")


def compare(directory, axis, enabled):
    ref = None
    for order in ("ab", "ba"):
        summary, samples = {}, {}
        for arm in ("a", "b"):
            info, group = load(directory / order / arm, enabled)
            ref = ref or info
            verify_conditions(info, axis, arm == "b", ref)
            summary[arm], samples[arm] = info, group
        shapes = {}
        for i, (n, m) in enumerate(SHAPES):
            parts = {k: g[i::len(SHAPES)] for k, g in samples.items()}
            item = shapes[f"{n}x{m}"] = {}
            for arm, group in parts.items():
                item[arm] = dict(n=len(group), **{key: quantiles([s[key] for s in group]) for key in TIMINGS},
                                 sdk=counters(group, "sdk"), native=counters(group, "native"))
                if "gc" in group[0]:
                    item[arm]["gc_coincidence"] = coincidence(group, "wall_ns")
            pairs = list(zip(parts["a"], parts["b"], strict=True))
            item["paired_b_minus_a_ns"] = {k: quantiles([b[k] - a[k] for a, b in pairs]) for k in TIMINGS}
        yield dict(order=order, axis=axis, issuer_trace=enabled, runs=summary, by_shape=shapes)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("axis", choices=("compact", "gc", "shared"))
    parser.add_argument("directory", type=Path)
    parser.add_argument("--trace", action="store_true")
    args = parser.parse_args()
    if args.axis == "shared":
        paths = sorted(args.directory.glob("[0-9][0-9][0-9][0-9]-*.json"))
        require(paths, "missing shared runs")
        reports = map(shared, paths)
    else:
        reports = compare(args.directory, args.axis, args.trace)
    for record in reports:
        print(json.dumps(record, separators=(",", ":")))
