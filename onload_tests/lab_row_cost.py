"""Explain host onload costs in a completed lab_row_pair directory, without loading the Worker."""

import argparse
import json
from collections import defaultdict
from math import isfinite
from pathlib import Path
from statistics import fmean


_READ = ("read_direct_plan_ns", "read_tile_split_ns", "row_cache_plan_ns", "read_direct_visible_ns",
         "row_cache_assemble_ns", "row_cache_overlap_wait_ns", "read_direct_descriptors_ns", "gather_submit_ns", "gather_drain_release_ns")
_PARTS = (*_READ, "read_other_ns", "framework_outside_direct_ns", "onload_outside_framework_ns")
_NESTED = ("read_ns", "direct_transfer_ns", "direct_lookup_ns", "direct_local_copy_ns", "direct_post_ns",
           "direct_poll_ns", "direct_write_rpc_ns", "direct_slot_wait_ns", "read_scatter_gpu_ns",
           "row_cache_hot_gpu_ns", "direct_scatter_gpu_ns", "stream_onload_ns", "row_auto_decision_ns")
_ROUTES = tuple(f"row_auto_{name}_tiles" for name in ("off", "compact", "mapped", "direct", "hybrid"))
_TRAFFIC = ("read_selected_bytes", "direct_bytes", "direct_transfers", "direct_local_copy_bytes",
            "row_cache_hits", "row_cache_misses", "row_cache_fill_copy_bytes", "row_cache_hit_copy_bytes",
            "row_cache_reused_bytes", "row_cache_direct_rows", "read_direct_h2d_bytes", "read_direct_h2d_calls",
            "direct_wr_count", "direct_sge_count", "direct_post_calls", "direct_cqe_count",
            "row_cache_overlap_tiles", "row_cache_overlap_selected_bytes", "row_auto_bypass_rows", *_ROUTES)
_WALL = ("onload_ns", "wall_ns", "thread_cpu_ns", "attention_and_drain_ns", "incremental_write_ns")


def _num(value):
    if value is not None and (type(value) not in (int, float) or not isfinite(value) or value < 0):
        raise ValueError("invalid counter or duration")
    return value


def _subtract(total, *parts):
    if total is None or None in parts:
        return None
    diff = total - sum(parts)
    if diff < -0.001:
        raise ValueError("inconsistent nested host timings")
    return max(diff, 0)


def _cost(s, phase):
    n, t = phase["samples"], phase["totals"].copy()
    if type(n) is not int or n <= 0:
        raise ValueError("empty sample set")
    cache, auto = s.get("row_cache"), s.get("row_auto")
    local, cpu = s["arm"] == "local-direct", s["device"] == "cpu"
    mapped = bool(s.get("mapped_confirmed"))

    # The Worker exports counter deltas sparsely. Only infer zeros from the path or other counters.
    def zero(*keys):
        for k in keys:
            if t.get(k):
                raise ValueError("inactive path reported " + k)
            t[k] = 0

    if not (cache or {}).get("overlap_min") or not t.get("row_cache_overlap_tiles"):
        zero("row_cache_overlap_wait_ns", "row_cache_overlap_tiles", "row_cache_overlap_selected_bytes")
    if auto:
        if auto.get("routes") == ["off"]:
            zero("row_auto_decision_ns")
        for key in (*_ROUTES, "row_auto_bypass_rows"):
            t.setdefault(key, 0)
    else:
        zero(*_ROUTES, "row_auto_bypass_rows", "row_auto_decision_ns")
    if (not auto and not cache) or (auto and t["row_auto_off_tiles"] and not any(t[k] for k in _ROUTES[1:])):
        zero(*(k for k in (*_READ, *_TRAFFIC) if k.startswith("row_cache_")))
    else:
        tiles = t.get("row_cache_tiles")
        if tiles and tiles == t.get("row_cache_full_tiles"):
            zero("row_cache_misses", "row_cache_fill_copy_bytes")
            if not t["row_auto_off_tiles"]:
                zero("direct_bytes", "direct_transfers")
        if tiles and not auto and tiles == t.get("row_cache_plan_reuses"):
            zero("read_direct_visible_ns")
        if (not auto and not cache["direct_fill"]) or t.get("row_cache_misses") == 0:
            zero("row_cache_direct_rows")
        if not auto and (cache.get("reuse_enabled") is False or mapped):
            zero("row_cache_reused_bytes")
        if ((not auto and mapped) or
                (t.get("row_cache_hits") and t.get("row_cache_reused_bytes") == t["row_cache_hits"] * 584)):
            zero("row_cache_hit_copy_bytes")
        if t.get("row_cache_admissions") == t.get("row_cache_direct_rows") and "row_cache_admissions" in t:
            zero("row_cache_fill_copy_bytes")
    if s["pipeline"] != "tiled" or t.get("read_direct_native_tiles"):
        zero("read_tile_split_ns")
    if cpu:
        zero("read_direct_descriptors_ns", "gather_drain_release_ns")
    if cpu or (mapped and not auto and (not cache or not cache.get("hybrid") or t.get("direct_bytes") == 0)):
        zero("read_direct_h2d_bytes", "read_direct_h2d_calls")
    if s["pipeline"] == "sync" or cpu:
        zero("direct_slot_wait_ns")
    if t.get("direct_transfers") == 0:
        zero("direct_transfer_ns", "direct_lookup_ns", "direct_local_copy_ns", "direct_local_copy_bytes")
    if local or t.get("direct_transfers") == 0:
        zero("direct_wr_count", "direct_sge_count", "direct_post_calls", "direct_cqe_count")
    if not local:
        zero("direct_local_copy_bytes")

    values = {k: _num(phase["timings"].get(k, {}).get("mean")) for k in _WALL}
    if values["onload_ns"] is None:
        raise ValueError("missing onload mean")
    for key in (*_READ, *_NESTED, "framework_gather_ns"):
        total = _num(t.get(key))
        values[key] = None if total is None else total / n
    framework = values.pop("framework_gather_ns")
    values["read_other_ns"] = _subtract(values["read_ns"], *(values[k] for k in _READ))
    values["framework_outside_direct_ns"] = _subtract(framework, values["read_ns"])
    values["onload_outside_framework_ns"] = _subtract(values["onload_ns"], framework)
    values["onload_except_visible_ns"] = _subtract(values["onload_ns"], values["read_direct_visible_ns"])
    values.update({k: _num(t.get(k)) for k in _TRAFFIC})
    hit, miss = values["row_cache_hits"], values["row_cache_misses"]
    values["row_hit_fraction"] = hit / (hit + miss) if hit is not None and miss is not None and hit + miss else None
    total = None if None in (hit, miss) else hit + miss + values["row_auto_bypass_rows"]
    values["served_by_cache_fraction"] = hit / total if total else None
    copies = [values[k] for k in ("direct_local_copy_bytes", "row_cache_fill_copy_bytes", "row_cache_hit_copy_bytes")]
    values["host_payload_copy_bytes"] = None if None in copies else sum(copies)
    return values


def _metric(a, b):
    pairs = [None if x is None or y is None else y - x for x, y in zip(a, b, strict=True)]

    def avg(xs):
        return fmean(xs) if None not in xs else None

    return dict(baseline=avg(a), candidate=avg(b), delta=avg(pairs), paired_deltas=pairs)


def _load(path):
    return json.loads(path.read_bytes())


def report(root):
    root = Path(root)
    paired, schedule = _load(root / "paired.json"), _load(root / "schedule.json")
    cases, base, orders = paired["cases"], paired["baseline"], schedule["orders"]
    if (not orders or len(cases) < 2 or base != orders[0][0] or any(not k.isalnum() for k in cases)
            or any(sorted(order) != sorted(cases) for order in orders)
            or any(len(case["rounds"]) != len(orders) for case in cases.values())):
        raise ValueError("missing or unmatched Worker pairs")
    signatures, samples = {}, {}
    runs = {phase: {name: [] for name in cases} for phase in ("measured", "active")}
    for i, order in enumerate(orders):
        for label in order:
            s = _load(root / f"r{i:03d}" / label / "summary.json")
            if s["status"] != "VERIFIED" or s["direct_policy"] != "exact":
                raise ValueError("requires verified exact reads")
            context = {k: s[k] for k in ("sequence", "arm", "placement", "timing", "device", "pipeline",
                                           "warmup", "diagnostic", "tail_mode", "tile_pages")}
            context.update(source=s["direct_options"]["source"], slab_bytes=s["direct_options"]["slab_bytes"])
            skip = int(s["sequence"] == "decode" and s["samples"] > 1)
            active = s["later_steps"] if skip else s
            if active["samples"] != s["samples"] - skip:
                raise ValueError("active phase sample count does not match sequence")
            expected = cases[label]["rounds"][i]
            if active["timings"]["onload_ns"]["p99"] != expected["onload_p99"]:
                raise ValueError("stale active p99 in paired report")
            for phase, data in (("measured", s), ("active", active)):
                signature = context, data["samples"], data["selected_bytes"], data["output_sha256"]
                if signatures.setdefault(phase, signature) != signature:
                    raise ValueError("unmatched path, sample count, selected bytes or output")
                samples[phase] = data["samples"]
                runs[phase][label].append(_cost(s, data))

    result = dict(workload=paired["workload"], baseline=base, context=context, pairs=len(orders),
                  samples_per_round=samples, candidates={}, exclusive_onload_stages=_PARTS,
                  scope="Timing means in ns/step. Traffic per run. Deltas = candidate - baseline.",
                  effective={name: case.get("effective") for name, case in cases.items()})
    for label in cases:
        if label == base:
            continue
        pooled = paired["candidate_minus_baseline"][label]["pooled_p99"]
        entry = result["candidates"][label] = dict(active_pooled_p99=pooled)
        for phase, data in runs.items():
            def column(name, key):
                return [row[key] for row in data[name]]

            entry[phase] = {k: _metric(column(base, k), column(label, k)) for k in data[base][0]}
    return result


def cold_profile(rows, cutoff):
    """Exact C4 reads only. Count bytes that went through the session, including bypass."""
    groups = defaultdict(list)
    for row in rows:
        m = row["metrics"]
        n, remainder = divmod(m.get("direct_bytes", 0), 584)
        transfers = m.get("direct_transfers", 0)
        if remainder or bool(n) != bool(transfers) or not 0 <= transfers <= n:
            raise ValueError("incomplete exact C4 traffic counters")
        shape = "none" if n == 0 else "one" if n == 1 else "2-8" if n <= 8 else "9+"
        groups[shape].append(row)
    stats = {}
    for shape, group in groups.items():
        values = sorted(row["onload_ns"] for row in group)
        n = len(values)
        totals = {k: sum(r["metrics"].get(k, 0) for r in group)
                  for k in ("direct_bytes", "direct_transfers", "direct_wr_count", "direct_sge_count",
                            "direct_post_calls", "direct_cqe_count", "row_cache_hits", "row_auto_bypass_rows")}
        stats[shape] = dict(steps=n, newest_steps=sum(bool(r["newest"]) for r in group),
                            in_global_tail=sum(v >= cutoff for v in values),
                            multi_transfer_steps=sum(r["metrics"].get("direct_transfers", 0) > 1 for r in group),
                            p50_ns=values[(n - 1) // 2], p99_ns=values[(99 * n + 99) // 100 - 1],
                            exploratory=n < 1000, totals=totals)
    return stats


def tail_slice(rows):
    if not rows:
        raise ValueError("empty tail population")
    by_latency = sorted(rows, key=lambda r: r["onload_ns"])
    rank = (99 * len(rows) + 99) // 100
    cutoff = by_latency[rank - 1]["onload_ns"]
    tail = [r for r in by_latency if r["onload_ns"] >= cutoff]

    def summarize(group):
        if not group:
            return None
        parts = []
        for r in group:
            m = r["metrics"]
            read = _num(m["read_ns"])
            row = {key: _num(m.get(key, 0)) for key in _READ}
            row["read_other_ns"] = _subtract(read, *row.values())
            row["framework_outside_direct_ns"] = _subtract(_num(m["framework_gather_ns"]), read)
            row["onload_outside_framework_ns"] = _subtract(_num(r["onload_ns"]), m["framework_gather_ns"])
            parts.append(row)
        return dict(n=len(group), onload_ns=fmean(r["onload_ns"] for r in group),
                    newest_steps=sum(bool(r["newest"]) for r in group),
                    one_cold_row_steps=sum(r["metrics"].get("row_cache_misses") == 1 for r in group),
                    multi_tile_steps=sum(r["metrics"].get("row_cache_tiles", 0) > 1 for r in group),
                    exclusive_means_ns={k: fmean(p[k] for p in parts) for k in _PARTS})

    return dict(n=len(rows), p99_ns=cutoff, tail=summarize(tail), cold_rows_per_step=cold_profile(rows, cutoff),
                newest=summarize([r for r in rows if r["newest"]]),
                history_only=summarize([r for r in rows if not r["newest"]]),
                slowest=[dict(run=r["run"], step=r["step"], onload_ns=r["onload_ns"], newest=r["newest"],
                              hits=r["metrics"].get("row_cache_hits"), cold=r["metrics"].get("row_cache_misses"))
                         for r in reversed(tail[-16:])])


def tail_report(root, report):
    result = {}
    for name in report["effective"]:
        active = []
        for i in range(report["pairs"]):
            path = root / f"r{i:03d}" / name / "steps.jsonl"
            raw = [json.loads(line) for line in path.read_text().splitlines()]
            rows = [dict(r, run=i) for r in raw if not r["warmup"]]
            if len(rows) != report["samples_per_round"]["measured"]:
                raise ValueError("incomplete recorded step series")
            active.extend(rows[-report["samples_per_round"]["active"]:])
        result[name] = tail_slice(active)
    for name, data in report["candidates"].items():
        pooled = data["active_pooled_p99"]["onload"]
        if (result[name]["p99_ns"] != pooled["candidate_ns"]
                or result[report["baseline"]]["p99_ns"] != pooled["baseline_ns"]):
            raise ValueError("step records do not reproduce pooled p99")
    return result



def _fmt(value):
    return "n/a" if value is None else f"{value:.3f}"


def display(result):
    c = result["context"]
    print(f"{c['arm']} {c['placement']} {c['device']} {c['sequence']} {c['pipeline']} | {result['pairs']} pairs")
    print(result["scope"])
    print("Active excludes decode step 1 if present alongside later steps. Warmup is always excluded.")
    print("Visible includes transfer or reservation. Row assembly includes publication and host reordering.")
    print("Slot waits can span onload and final drain. Automatic decisions are timed inside attention + drain.")
    print("Device events and nested counters are non-additive. Host payload copies cover local source, fill and repack.")
    for label, entry in result["candidates"].items():
        print(f"\n{result['baseline']} -> {label}")
        for phase, n in result["samples_per_round"].items():
            data = entry[phase]
            print(f"{phase} ({n} steps/run)                 baseline      candidate          delta")
            for title, keys in (("Step", _WALL), ("Exclusive onload", _PARTS),
                                ("Separate diagnostics", ("onload_except_visible_ns", *_NESTED)),
                                ("Traffic", ("row_hit_fraction", "served_by_cache_fraction", *_TRAFFIC, "host_payload_copy_bytes"))):
                print(title)
                for key in keys:
                    row = data[key]
                    if key.startswith("row_auto_") and not (row["baseline"] or row["candidate"]):
                        continue
                    if key in _NESTED and row["baseline"] is None and row["candidate"] is None:
                        continue
                    print(f"  {key:<32}" + "".join(f"{_fmt(row[k]):>15}" for k in ("baseline", "candidate", "delta")))
            visible = data["read_direct_visible_ns"]["delta"]
            if visible is not None:
                print("  visible saved", _fmt(-visible), "other cost delta", _fmt(data["onload_except_visible_ns"]["delta"]),
                      "net onload saved", _fmt(-data["onload_ns"]["delta"]))
            print("  paired onload deltas", " ".join(map(_fmt, data["onload_ns"]["paired_deltas"])))
        print("Active pooled p99 (ns, paired confidence interval if available)")
        print(json.dumps(entry["active_pooled_p99"], allow_nan=False))


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory", type=Path)
    p.add_argument("--tails", action="store_true", help="reconstruct the slowest active steps from raw timing records")
    p.add_argument("--json", action="store_true", help="include all per-pair deltas in machine-readable form")
    args = p.parse_args(argv)
    try:
        data = report(args.directory)
        if args.tails:
            data["tails"] = tail_report(args.directory, data)
        if args.json:
            print(json.dumps(data, allow_nan=False))
        else:
            display(data)
            if args.tails:
                print(json.dumps(data["tails"], allow_nan=False))
    except (KeyError, IndexError, TypeError, AttributeError, ValueError, OverflowError, OSError) as exc:
        p.error(f"incomplete or inconsistent lab_row_pair result: {exc}")


if __name__ == "__main__":
    main()
