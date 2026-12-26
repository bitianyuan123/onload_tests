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
from row_decode import SHAPES, TIMINGS, check, check_binding, check_lifecycle, counters
from row_tails import access_summary, amortization, slow_windows, tail, validate_trace
from shared_decode import check_step


ISSUER_AXES = ("chain", "depth", "events", "metrics")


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
    check_lifecycle(info)
    check_binding(info, samples)
    require(info.get("issuer_trace", enabled) == enabled, "wrong trace group")
    require(args.index_slots == args.requests and args.indexed_pages == args.pages * args.requests
            and args.index_build_ns > 0 and args.index_clear_ns > 0, "incomplete table")
    for i, sample in enumerate(samples):
        require(i == sample["step"] and args.gc_policy["trace"] == ("gc" in sample), "step or GC trace mismatch")
        check(args, sample)
        if "issuer_trace" not in info:
            validate_trace(sample["native"], enabled, True)
        expected = sample["sdk"]["read_index_keys"] if args.compact_plan else 0
        require(sample["native"].get("compact_plan_keys", 0) == expected, "wrong compact key count")
    return info, samples


def verify_conditions(info, axis, candidate, ref):
    for key in ("mode", "profile", "inputs", "digest", "warmup", "steps", "pages", "requests"):
        require(ref[key] == info[key], f"unpaired {key}")
    require(info.get("pattern") == ref.get("pattern"), "unpaired access pattern")
    require(info.get("lifecycle", {}).get("input_sha256") == ref.get("lifecycle", {}).get("input_sha256"),
            "unpaired canonical C4 prefill")
    policy, base = info["gc_policy"], ref["gc_policy"]
    require(info["compact_plan"] == (candidate or axis != "compact"), "wrong plan arm")
    if axis in ISSUER_AXES:
        require(axis in info and axis in ref, "missing issuer configuration")
    defaults = dict(layout="c4", planes=False, dst_sge=1, chain=16, depth=4, issuer_trace=False,
                    events=0, metrics=1)
    for key, default in defaults.items():
        require((key in info) == (key in ref), f"missing paired {key}")
        value, baseline = info.get(key, default), ref.get(key, default)
        if key != axis:
            require(value == baseline, f"unpaired {key}")
        elif axis == "layout":
            require(value == ("interleaved" if candidate else "c4") and not info.get("planes"),
                    "layout arm mismatch")
        elif axis == "planes":
            require(value == candidate and info.get("layout") == "interleaved" and info.get("dst_sge") == 2,
                    "two-plane arm mismatch")
        else:
            require((value != baseline) == candidate, f"wrong {axis} arm")
    require(policy["enabled"] and not policy["frozen"] and policy["override"] == (candidate and axis == "gc"),
            "unexpected GC intervention")
    require(all(policy[k] == base[k] for k in ("python", "trace", "enabled", "frozen")), "GC runtime mismatch")
    require(policy["thresholds"] == ([1000000, 1000, 1000] if policy["override"] else base["thresholds"]),
            "wrong GC thresholds")


def compare(directory, axis, enabled, require_512=False):
    ref = None
    first_values = {}
    for order in ("ab", "ba"):
        summary, samples = {}, {}
        for arm in ("a", "b"):
            info, group = load(directory / order / arm, enabled)
            ref = ref or info
            verify_conditions(info, axis, arm == "b", ref)
            if require_512:
                require(info["steps"] == 512 * len(SHAPES), "expected 512 samples per shape")
            if axis in ISSUER_AXES:
                require(first_values.setdefault(arm, info[axis]) == info[axis], "configuration changed on reversal")
            info["slow_windows"] = slow_windows(group, SHAPES)
            summary[arm], samples[arm] = info, group
        shapes = {}
        for i, (n, m) in enumerate(SHAPES):
            parts = {k: g[i::len(SHAPES)] for k, g in samples.items()}
            item = shapes[f"{n}x{m}"] = {}
            for arm, group in parts.items():
                item[arm] = dict(n=len(group), **{key: quantiles([s[key] for s in group]) for key in TIMINGS},
                                 sdk=counters(group, "sdk"), native=counters(group, "native"))
                if "access" in group[0]:
                    item[arm]["access"] = access_summary(group, summary[arm]["planes"])
                item[arm]["tail"] = tail(group, parts["b" if arm == "a" else "a"])
                if "gc" in group[0]:
                    item[arm]["gc_coincidence"] = coincidence(group, "wall_ns")
            pairs = list(zip(parts["a"], parts["b"], strict=True))
            item["paired_b_minus_a_ns"] = {k: quantiles([b[k] - a[k] for a, b in pairs]) for k in TIMINGS}
        yield dict(order=order, axis=axis, issuer_trace=enabled, full_512=ref["steps"] == 512 * len(SHAPES),
                   amortization=amortization(summary, samples, "a", "b"),
                   runs=summary, by_shape=shapes)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("axis", choices=("compact", "gc", "layout", "planes", "shared", *ISSUER_AXES))
    parser.add_argument("directory", type=Path)
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--require-512", action="store_true", help="require 512 observations for each shape")
    args = parser.parse_args()
    if args.axis == "shared":
        paths = sorted(args.directory.glob("[0-9][0-9][0-9][0-9]-*.json"))
        require(paths, "missing shared runs")
        reports = map(shared, paths)
    else:
        reports = compare(args.directory, args.axis, args.trace, args.require_512)
    for record in reports:
        print(json.dumps(record, separators=(",", ":")))
