"""Join staged packed SDK calls to A directory lookups and B source operations by trace ID."""

import argparse
from collections import Counter
import json
from pathlib import Path
import re
from uuid import uuid4

from .r9_lease_probe import probe
from .worker_metadata_probe import _QUERY, _trace_records


_PACK = re.compile(r"HiSparse packed keys=(\d+) intervals=(\d+) hits=(\d+) cold=(\d+) owners=(\d+) refresh=(\d+)")
_OWNER = re.compile(r"HiSparse packed source keys=(\d+) intervals=(\d+) dma=([01])\b")
_POST = re.compile(r"HiSparse packed URMA post wrs=(\d+) sges=(\d+) bytes=(\d+)")
_GATHER = re.compile(r"gather_spans=(\d+) gather_posts=(\d+) sge_limit=(\d+) chain_limit=(\d+) merge=(\d+)")
_RAIL = re.compile(r"HiSparse packed completed rail=(\d+) bytes=(\d+) posts=(\d+) threshold=(\d+)")
_ROUTE = re.compile(r"local_ns=(\d+) hint_ns=(\d+) query_ns=(\d+) route_ns=(\d+) ways=(\d+)")
_FETCH = re.compile(r"HiSparse packed fetch keys=(\d+) ranges=(\d+) elapsed_ns=(\d+) code=(-?\d+)")
_SERVICE = re.compile(r"pin_us=(\d+) copy_or_plan_us=(\d+) post_wait_us=(\d+)")
_FIELDS = """pattern steps width cache_pages full_hit_batches read_native_calls read_native_keys
materialized_bytes reclaimed_keys window_used output_sha256 workload_sha256""".split()


def run(config, steps=24):
    if not 1 <= steps <= 1000:
        raise ValueError("trace requires 1..1000 steps")
    from yr.datasystem.util import Context

    cases = []
    for pattern, pages in (("shift", 0), ("mixed", 0), ("mixed", 4), ("repeat", 4)):
        tags = [str(uuid4()) for _ in range(steps + 1)]
        try:
            result = probe(config, policy="exact", steps=steps, width=4, cache_pages=pages, pattern=pattern,
                           trace_step=lambda i: Context.set_trace_id(tags[i]))
        finally:
            Context.set_trace_id(str(uuid4()))
        cases.append(dict(tags=tags[:-1], result=result))
    return cases


def scan(cases, *, a_access, a_info, b_info, slots, rails=None, ways=None, details=None):
    tags = {tag: (i, j) for i, case in enumerate(cases) for j, tag in enumerate(case["tags"])}
    if (not cases or len(tags) != sum(c["result"]["steps"] for c in cases)
            or any(len(c["tags"]) != c["result"]["steps"] for c in cases)):
        raise ValueError("missing or duplicated step tags")
    steps = {pair: Counter() for pair in tags.values()}
    if rails is not None and rails not in range(1, 5):
        raise ValueError("expected 1..4 independent rails")
    if ways is not None and (not 0 <= ways <= 4 or bool(slots) != bool(ways) or ways > slots):
        raise ValueError("inconsistent owner hint configuration")
    completed = {pair: {} for pair in steps}
    topology = None
    policy = None
    reported = {}
    submitted = {pair: [] for pair in steps}
    for source, paths in (("get", a_access), ("a", a_info), ("b", b_info)):
        for pair, _, parts in _trace_records(paths, tags):
            row, note = steps[pair], parts[7]
            if source == "get" and len(parts) >= 9 and parts[8].strip() == "DS_POSIX_GET":
                if note.strip() != "0":
                    raise ValueError("failed Worker Get")
                row["worker_get"] += 1
            elif source == "a" and (m := _QUERY.search(note)):
                row.update(query_events=1, query_keys=int(m[1]))
            elif source == "a" and (m := _FETCH.search(note)):
                keys, count, elapsed, code = map(int, m.groups())
                if code != 0 or not keys or not count:
                    raise ValueError("failed or empty packed fetch")
                row.update(fetch_calls=1, fetch_keys=keys, fetch_ranges=count, fetch_ns=elapsed)
            elif source == "a" and (m := _PACK.search(note)):
                keys, count, hits, cold, owners, refresh = map(int, m.groups())
                if not keys or keys != hits + cold or owners != 1 or refresh:
                    raise ValueError("expected one stable cold owner, no refresh")
                row.update(packed_calls=1, hint_hits=hits, cold_keys=cold, packed_ranges=count)
                if timing := _ROUTE.search(note):
                    local, hint, query, route, actual_ways = map(int, timing.groups())
                    if (ways is not None and actual_ways != ways) or (not cold and query):
                        raise ValueError("owner hint mode or query duration disagrees with events")
                    row.update(route_samples=1, local_ns=local, hint_ns=hint, query_ns=query, route_ns=route)
            elif source == "b" and (m := _RAIL.search(note)):
                index, size, posts, threshold = map(int, m.groups())
                if index in completed[pair] or index >= 4 or bool(posts) != bool(size) or threshold == 0:
                    raise ValueError("invalid or repeated packed completion record")
                completed[pair][index] = (size, posts, threshold)
            elif source == "b" and (m := _POST.search(note)):
                submitted[pair].append(tuple(map(int, m.groups())))
            elif source == "b" and (m := _OWNER.search(note)):
                keys, count, dma = map(int, m.groups())
                row.update(owner_calls=1, owner_keys=keys, owner_ranges=count, dma_batches=dma)
                if timing := _SERVICE.search(note):
                    pin, plan, post = map(int, timing.groups())
                    row.update(service_samples=1, owner_pin_ns=pin * 1000,
                               owner_copy_or_plan_ns=plan * 1000, owner_post_wait_ns=post * 1000)
                if "gather_spans=" in note:
                    match = _GATHER.search(note)
                    if not match:
                        raise ValueError("incomplete gather accounting")
                    spans, posts, sge, chain, merge = map(int, match.groups())
                    current = dict(sge_limit=sge, chain_limit=chain, merge=merge)
                    if (not 1 <= sge <= 13 or not 1 <= chain <= 32 or merge > 2
                            or (policy is not None and policy != current)):
                        raise ValueError("invalid or changing gather policy")
                    policy = current
                    reported[pair] = spans, posts
    if rails is None and any(completed.values()):
        rails = max(map(len, completed.values()))
    results = []
    for i, case in enumerate(cases):
        stats = case["result"]
        total = Counter()
        for j in range(stats["steps"]):
            z = steps[i, j]
            if not (z["worker_get"] == z["packed_calls"] == z["owner_calls"] in (0, 1)
                    and z["query_keys"] == z["cold_keys"] and z["hint_hits"] + z["cold_keys"] == z["owner_keys"]
                    and z["packed_ranges"] == z["owner_ranges"] == 2 * z["owner_keys"]):
                raise ValueError(f"incomplete or inconsistent logs at case {i}, step {j}")
            batch = submitted[i, j]
            if policy is not None and z["owner_calls"] and (i, j) not in reported:
                raise ValueError("missing gather policy")
            if batch or (i, j) in reported:
                spans, posts = reported.get((i, j), (0, 0))
                if (posts != len(batch) or bool(batch) != bool(z["dma_batches"]) or
                        (batch and not 0 < spans <= z["owner_ranges"])):
                    raise ValueError("missing or duplicate URMA post")
                for wrs, sges, nbytes in batch:
                    if not (0 < wrs <= policy["chain_limit"] and wrs <= sges <= min(256, wrs * policy["sge_limit"])
                            and nbytes > 0):
                        raise ValueError("invalid packed URMA list")
                    z.update(post_calls=1, posted_wrs=wrs, posted_sges=sges, posted_bytes=nbytes)
                if z["posted_bytes"] != 584 * z["owner_keys"] * z["dma_batches"]:
                    raise ValueError("packed URMA payload mismatch")
                z.update(gather_spans=spans)
            if ways is not None or z["route_samples"] or z["fetch_calls"]:
                if (z["route_samples"] != z["fetch_calls"] or z["fetch_calls"] != z["owner_calls"]
                        or z["fetch_keys"] != z["owner_keys"] or z["fetch_ranges"] != z["owner_ranges"]
                        or z["service_samples"] != z["owner_calls"]):
                    raise ValueError("missing or inconsistent per-step timing")
            ports = completed[i, j]
            if ports and (not batch or rails == 1):
                raise ValueError("unexpected multi-rail records")
            if rails and z["owner_calls"] and not batch:
                raise ValueError("expected a native URMA transfer")
            if rails and rails > 1 and batch:
                if set(ports) != set(range(rails)):
                    raise ValueError("missing rail completion")
                for index, (size, nposts, threshold) in ports.items():
                    if topology is not None and topology != threshold:
                        raise ValueError("stripe threshold drift")
                    topology = threshold
                    z[f"rail_{index}_bytes"] = size
                    z[f"rail_{index}_posts"] = nposts
                active = sum(1 for size, _, _ in ports.values() if size)
                expected = 1 if z["posted_bytes"] < topology else min(rails, z["posted_bytes"])
                if (active != expected or sum(v[0] for v in ports.values()) != z["posted_bytes"]
                        or sum(v[1] for v in ports.values()) != len(batch)):
                    raise ValueError("packed stripe accounting mismatch")
                z["striped_batches" if active > 1 else "single_rail_batches"] = 1
            if z["owner_calls"]:
                z["data_without_directory_batches"] = int(not z["query_keys"])
                z["directory_batches"] = int(bool(z["query_keys"]))
                if j:
                    z["after_first_query_keys"] = z["query_keys"]
                    z["after_first_query_ns"] = z["query_ns"]
            if details is not None:
                details.append(dict(case=i, step=j, **z))
            total.update(z)
        if not (stats["status"] == "VERIFIED" and not stats["window_used"] and
                total["owner_calls"] == stats["read_native_calls"] == stats["steps"] - stats["full_hit_batches"]
                and total["owner_keys"] == stats["read_native_keys"] and total["owner_keys"] > 0
                and stats["materialized_bytes"] == 584 * total["owner_keys"]):
            raise ValueError("SDK totals disagree with Worker events")
        if rails and rails > 1:
            total.update(configured_rails=rails, stripe_bytes=topology)
        if ways is not None:
            total["hint_ways"] = ways
        results.append(dict(slots=slots, **(policy or {}), **{k: stats[k] for k in _FIELDS}, **total))
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(required=True, dest="action")
    launch = sub.add_parser("run")
    launch.add_argument("--config", type=Path, required=True)
    launch.add_argument("--steps", type=int, default=24)
    analyze = sub.add_parser("scan")
    analyze.add_argument("--ways", type=int, choices=range(5))
    analyze.add_argument("--details", type=Path)
    analyze.add_argument("--trials", type=Path, required=True)
    analyze.add_argument("--rails", type=int, choices=range(1, 5))
    analyze.add_argument("--slots", type=int, required=True)
    for name in ("a-access", "a-info", "b-info"):
        analyze.add_argument("--" + name, type=Path, nargs="+", required=True)
    for command in (launch, analyze):
        command.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "run":
        data = json.dumps(run(json.loads(args.config.read_bytes()), args.steps)) + "\n"
    else:
        details = [] if args.details else None
        rows = scan(json.loads(args.trials.read_bytes()), a_access=args.a_access, a_info=args.a_info,
                    b_info=args.b_info, slots=args.slots, rails=args.rails,
                    ways=args.ways, details=details)
        if args.details:
            with args.details.open("x") as fh:
                for sample in details:
                    print(json.dumps(sample, sort_keys=True), file=fh)
        data = "".join(json.dumps(row, sort_keys=True) + "\n" for row in rows)
    with args.output.open("x") as fh:
        fh.write(data)


if __name__ == "__main__":
    main()
