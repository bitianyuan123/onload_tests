"""Audit the fixed second-step archive in place. Only the summary and step JSON files are read."""

import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path


_RUNS = ("a1", "b1", "b2", "a2")
_GROUPS = ("native-01", "ownpin-01", "rowsv-01", "final-abba")
_N, _WARM = 1024, 32
_WALL = ("resolve_submit_ns", "plan_export_ns", "onload_ns", "attention_and_drain_ns")
_TIMES = (*_WALL, "thread_cpu_ns", "wall_ns", "incremental_write_ns")
_FIXED = dict(direct_transfers=1, direct_metadata_hits=28, direct_bytes=63072,
              direct_sge_count=184, direct_wr_count=184, direct_cqe_count=184,
              direct_zero_length_cqes=184, read_object_bytes=1048320,
              read_direct_h2d_calls=2, read_direct_h2d_bytes=68256,
              read_direct_planned_bytes=63072, read_direct_useful_bytes=63072,
              read_direct_descriptor_bytes=5184, read_direct_ranges=184,
              read_selected_bytes=63072, read_direct_pages=28, read_pages=28,
              read_submits=1, read_waits=1)
_FIELDS = ("read_ns", "read_direct_plan_ns", "read_direct_visible_ns",
           "direct_transfer_ns", "direct_lookup_ns", "direct_post_ns", "direct_poll_ns",
           "read_direct_descriptors_ns", "gather_submit_ns", "gather_drain_release_ns")


def _check(ok, what):
    if not ok:
        raise ValueError("archive-02 mismatch: " + what)


def _expect(data, **values):
    for key, value in values.items():
        _check(key in data and type(data[key]) is type(value) and data[key] == value, key)


def _counters(m, n):
    _check(all(type(v) is int and v >= 0 for v in m.values()), "counter type or sign")
    _expect(m, **{k: v * n for k, v in _FIXED.items()})
    _check(m["direct_completion_batches"] + m.get("direct_empty_polls", 0) == m["direct_poll_calls"]
           and m["direct_completion_batches"] >= 12*n and m["direct_post_calls"] >= 12*n, "posts/polls")
    for k in ("direct_control_calls", "direct_write_requests", "direct_prepare_calls", "direct_retire_calls",
              "read_native_calls", "read_direct_extra_bytes", "materializations"):
        _check(not m.get(k), k)
    _check(all(m[k] > 0 for k in _FIELDS), "stage coverage")


def _summary(s):
    _expect(s, status="VERIFIED", arm="urma-read", direct_policy="exact", sequence="second",
            timing="end_sync", placement="local", route="staged", diagnostic=False,
            a_replicas_initial=64, a_replicas_ready=64, a_replicas_final=64, placement_sample_pages=64,
            resolver="lab_cuda", attention="lab_sm89", device="cuda", quantile="nearest_rank",
            lab="45fe4a1ccdae192987f0ef3e867b910e5b80cce5", vllm="31c9d6cc8950172e767c019109c39cbb39944166",
            physical_urma_verified=None, samples=_N, warmup=_WARM, selected_bytes=_N*63072, window_used=0)
    _expect(s["direct_options"], chain=16, cq_batch=16, depth=64, max_sge=6, source="arena", slab_bytes=1 << 20)
    _expect(s["history_metrics"], commits=64, committed_bytes=64*37440)
    _expect(s["inputs"], page_bytes=37440, top_k=512, captured_calls=[1, 22])
    _expect(s["env"], HISPARSE_LAB_MAPPED_GATHER="0")
    _expect(s["reclaim"], clients=2, keys=192, versions=64, remaining=0)
    _counters(s["totals"], _N)
    for stage, n, controls, entries, closed in (("direct_initial", 0, 2, 64, 0),
                                                ("direct_final", _N + _WARM, 2, 64, 0),
                                                ("direct_after_close", _N + _WARM, 3, 0, 1)):
        _expect(s[stage], direct_entries=entries, direct_closed=closed, direct_control_calls=controls,
                direct_transfers=n, direct_bytes=n*63072, direct_metadata_hits=n*28, direct_prepare_calls=1,
                direct_prepared_pages=64, direct_registrations=1, direct_owner_registrations=1,
                direct_write_requests=0, direct_source_copy_bytes=64*37440, direct_wr_count=n*184,
                direct_cqe_count=n*184)
    for k, v in s["direct_final"].items():
        if k not in {"direct_entries", "direct_closed"} and not k.startswith("direct_control"):
            _check(s["direct_after_close"][k] == v, "drain " + k)
    for k in _TIMES:
        t = s["timings"][k]
        _check(t["samples"] == _N and 0 <= t["p50"] <= t["p95"] <= t["p99"] and t["mean"] >= 0, k)
    _check(s["timings"]["incremental_write_ns"]["mean"] == 0, "unexpected write")
    _check(sum(s["timings"][k]["mean"] for k in _WALL) == s["timings"]["wall_ns"]["mean"], "wall")


def _stages(r):
    m = r["metrics"]
    d = {**{k: r[k] for k in _TIMES}, **{k: m[k] for k in _FIELDS}}
    d["onload_outside_read_ns"] = d["onload_ns"] - d["read_ns"]
    d["read_other_ns"] = d["read_ns"] - sum(d[k] for k in (
        "read_direct_plan_ns", "read_direct_visible_ns", "read_direct_descriptors_ns",
        "gather_submit_ns", "gather_drain_release_ns"))
    d["visible_outside_transfer_ns"] = d["read_direct_visible_ns"] - d["direct_transfer_ns"]
    d["post_poll_ns"] = d["direct_post_ns"] + d["direct_poll_ns"]
    d["transfer_other_ns"] = d["direct_transfer_ns"] - d["direct_lookup_ns"] - d["post_poll_ns"]
    _check(min(d.values()) >= 0, "nested stage intervals")
    return d


def _nearest(x):
    return {f"p{q}": x[(len(x)*q-1)//100] for q in (50, 95, 99)}


def _linear(x):
    def quantile(q):
        i, rem = divmod((len(x) - 1)*q, 100)
        return (x[i]*(100 - rem) + x[min(i+1, len(x)-1)]*rem) / 100
    return {f"p{q}": quantile(q) for q in (50, 95, 99)}


def _steps(rows, s, previous):
    _check(len(rows) == _WARM + _N, "step count")
    totals, all_counts = Counter(), Counter()
    active = []
    for i, row in enumerate(rows):
        _expect(row, ordinal=i, warmup=i < _WARM, step=2, misses=108, pages=28, newest=0, incremental_write_ns=0)
        _check(previous <= row["write_begin_ns"] <= row["start_ns"] < row["end_ns"], "process or step order")
        previous = row["end_ns"]
        _check(all(type(row[k]) is int and row[k] >= 0 for k in _TIMES)
               and sum(row[k] for k in _WALL) == row["wall_ns"] == previous - row["start_ns"], "step wall")
        _check(row["output_sha256"] == rows[0]["output_sha256"], "step digest")
        _counters(row["metrics"], 1)
        all_counts.update(row["metrics"])
        stages = _stages(row)
        if not row["warmup"]:
            totals.update(row["metrics"])
            active.append(stages)
    _check(dict(totals) == s["totals"], "measured counters")
    for k, v in all_counts.items():
        if k.startswith("direct_"):
            _check(s["direct_final"][k] == v, "including warmup " + k)
    for k in _TIMES:
        series = sorted(row[k] for row in active)
        _check(s["timings"][k] == dict(_nearest(series), mean=sum(series)/_N, samples=_N), "steps vs summary " + k)
    digest = sha256("".join(row["output_sha256"] for row in rows[_WARM:]).encode()).hexdigest()
    _check(digest == s["output_sha256"], "summary digest")
    return active, previous


def _compare(a, b):
    _check(a and len(a) == len(b), "pair count")
    result = {}
    for k in a[0]:
        x, y = [r[k] for r in a], [r[k] for r in b]
        diff = sorted(u-v for u, v in zip(x, y, strict=True))
        qx, qy = _linear(sorted(x)), _linear(sorted(y))
        result[k] = dict(A_ns=dict(qx, mean=sum(x)/len(x)), B_ns=dict(qy, mean=sum(y)/len(y)),
                         quantile_delta_ns={q: round(qx[q]-qy[q], 2) for q in qx},
                         paired_step_delta_ns=_linear(diff))
    return result


def _slowest(rows, key):
    fields = ("onload_outside_read_ns", "read_direct_plan_ns", "read_other_ns",
              "visible_outside_transfer_ns", "direct_lookup_ns", "post_poll_ns", "transfer_other_ns",
              "read_direct_descriptors_ns", "gather_submit_ns", "gather_drain_release_ns")
    if key == "wall_ns":
        fields += ("resolve_submit_ns", "plan_export_ns", "attention_and_drain_ns")
    _check(all(sum(r[k] for k in fields) == r[key] for r in rows), "exclusive stage coverage")
    ranked = sorted(rows, key=lambda r: r[key], reverse=True)
    n = (len(rows) + 99) // 100

    def excess(k):
        return sum(r[k] for r in ranked[:n])/n - sum(r[k] for r in ranked[n:])/(len(ranked)-n)

    return dict(slowest_steps=n, rest=len(rows)-n, mean_gap_ns=excess(key),
                slowest_median_ns={k: _linear(sorted(r[k] for r in ranked[:n]))["p50"] for k in fields},
                largest_two_ns=[{k: r[k] for k in ("wall_ns", "thread_cpu_ns", "onload_ns", "gather_submit_ns")}
                                for r in ranked[:2]],
                exclusive_mean_gap_ns={k: excess(k) for k in fields})


def audit(root):
    root = Path(root) / "data"
    source_hashes, processes, active = {}, {}, {}
    previous, signature = 0, None
    counts = {"a": Counter(), "b": Counter()}

    def read(name):
        payload = (root / name).read_bytes()
        source_hashes[name] = sha256(payload).hexdigest()
        return payload

    for group in _GROUPS:
        processes[group] = {}
        for arm in _RUNS:
            s = json.loads(read(f"{group}/{arm}-summary.json"))
            _summary(s)
            identity = [s[k] for k in ("inputs", "env", "direct_options", "native_libraries", "output_sha256")]
            if signature is None:
                signature = identity
            _check(signature == identity, "workload, result or configuration")
            processes[group][arm] = {k: _timing_fields(s["timings"][k]) for k in ("wall_ns", "onload_ns")}
            if group == "final-abba":
                rows = [json.loads(line) for line in read(f"final-abba-{arm}-steps.jsonl").splitlines()]
                active[arm], previous = _steps(rows, s, previous)
                counts[arm[0]].update(s["totals"])
    a, b = (active[p + "1"] + active[p + "2"] for p in "ab")
    pairs = {}
    for group, runs in processes.items():
        pairs[group] = {i: {k: {q: runs["a"+i][k][q]-runs["b"+i][k][q] for q in runs["a"+i][k]}
                           for k in runs["a"+i]} for i in "12"}
    return dict(scope="local owner, URMA READ exact, 108 ordinary misses across 28 pages, fixed second step",
                evidence=dict(summaries=16, final_step_files=4, records_per_file=_N+_WARM, warmup=_WARM,
                              measured_per_arm=len(a), process_order=list(_RUNS), process_pairs=2,
                              physical_urma_verified=None, source_sha256=source_hashes),
                limits=["A and B follow field labels. Thread and optimizer switches were not logged in summaries.",
                        "Only final-abba has step data. The other rounds cannot be pooled from per-run percentiles.",
                        "Equal-ordinal pairing is descriptive. Two process pairs do not support a reliable "
                        "cluster bootstrap CI. No inference to independent requests, remote traffic or decode.",
                        "Residuals are per-step nested differences, not DMA times. Do not sum percentiles."],
                process_nearest_rank_ns=processes, process_quantile_delta_A_minus_B_ns=pairs,
                final_pooled_nearest_rank={k: {p: _nearest(sorted(r[k] for r in rows))
                                               for p, rows in (("A", a), ("B", b))} for k in ("onload_ns", "wall_ns")},
                measured_counters={arm.upper(): {k: v for k, v in totals.items() if k in _FIXED or k in (
                    "direct_completion_batches", "direct_poll_calls", "direct_empty_polls", "direct_post_calls")}
                                   for arm, totals in counts.items()},
                final_slowest_1pct_vs_rest={arm: {key: _slowest(rows, key) for key in ("wall_ns", "onload_ns")}
                                           for arm, rows in (("A", a), ("B", b))},
                final_linear_A_minus_B=_compare(a, b))


def _timing_fields(t):
    return {k: t[k] for k in ("p50", "p95", "p99")}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    result = json.dumps(audit(args.root), indent=2, allow_nan=False)
    if args.output:
        with args.output.open("x", encoding="utf-8") as out:
            print(result, file=out)
    else:
        print(result)


if __name__ == "__main__":
    main()
