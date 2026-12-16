"""Summarize a validated diagnostic residency matrix without exporting its raw traces."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import sys

from . import replay_diagnose, residency_matrix, residency_counters as counters
from .residency_matrix import require
from .residency_tail import AttentionTails, scheduler_summary


PHASES = ("planning_ns", "onload_ns", "attention_ns", "verification_ns")
GROUPS = {
    "layer_observation": counters.OBSERVE,
    "write_stages": tuple("sdk_" + k for k in counters.WRITE if k.endswith("_ns")),
    "pack": counters.PACK,
    "overlap": counters.CACHE,
    "seals": counters.SEAL,
    "wall": ("traced_layer_ns", *PHASES, "writeback_ns", "unattributed_layer_ns"),
    "attention": ("attention_index_ns", "attention_compute_submit_ns", "attention_wait_ns"),
    "incremental_write": ("write_base_read_ns", "write_bind_ns", "write_submit_ns", "write_drain_ns",
                          "commit_ns", "write_base_read_bytes", "write_tail_pages", "write_tail_flush_bytes"),
    "metadata": ("host_cache_lookup_ns", "host_cache_pending_lookup_ns", "source_acquire_ns",
                 "export_and_bind_ns", "owner_acquire_ns", "owner_bind_ns"),
    "notification_and_drain": ("read_direct_reserve_ns", "read_direct_queued_ns", "native_pinned_drain_ns",
                               "post_ack_ns", "cq_wait_ns", "visibility_ns", "release_ns",
                               "host_cache_pipeline_wait_ns", "owner_queue_ns", "owner_release_ns",
                               "host_cache_drain_release_ns", "gather_drain_release_ns"),
    "data_and_verification": ("read_pack_prepare_ns", "read_pack_cpu_ns", "native_pinned_plan_ns",
                              "native_pinned_submit_ns", "read_direct_plan_ns", "sdk_read_native_ns", "sdk_read_checksum_ns", "gather_submit_ns",
                              "host_cache_admission_ns", "host_cache_submit_ns", "owner_transfer_ns",
                              "sdk_host_cache_registered_checksum_ns"),
    "inclusive": ("read_ns", "acquire_ns", "sdk_host_cache_registered_fill_ns", "owner_fill_rpc_ns"),
    "concurrent_writes": ("sdk_write_metadata_ns", "sdk_write_owner_ns", "sdk_write_checksum_ns"),
    "volume": ("batch_size", "planned_miss_rows", "issued_shards", "selected_onload_bytes",
               "read_object_bytes", "read_host_cache_selected_bytes", "read_rh2d_selected_bytes",
               "read_pack_h2d_bytes", "native_pinned_plan_bytes", "posted_wrs", "posted_sges", "cq_batches", "owner_fill_calls", "owner_zero_length_cqes"),
}
COUNTERS = frozenset(k for keys in GROUPS.values() for k in keys)
DELTAS = COUNTERS.difference(GROUPS["wall"], GROUPS["volume"][:4])
RUN_TIMES = ("build_payload_ns", "publish_ns", "placement_ns", "release_pool_ns",
             "native_pinned_allocate_ns", "native_pinned_plan_ns", "native_pinned_submit_ns",
             "native_pinned_drain_ns", "native_pinned_unpin_ns")
LIFECYCLE = ("history_worker_ns", "history_thread_cpu_ns", "history_wait_ns", "history_decode_overlap_ns",
             "retire_worker_ns", "retire_thread_cpu_ns", "retire_wait_ns", "retire_decode_overlap_ns")


def _count(value):
    require(type(value) is int and value >= 0, "invalid diagnostic counter")
    return value


def _measured(source, keys):
    return {k: _count(source[k]) for k in keys if source.get(k) is not None}


def _tail(row, warm):
    slow = row["slowest_own_layer"]
    result = _measured(row, ("request_id", "step", "own_batch_ns", "other_batch_ns", "outside_layers_ns",
                             "other_own_layer_ns"))
    result.update(itl_ns=sum(result[k] for k in ("own_batch_ns", "other_batch_ns", "outside_layers_ns")),
                  steady_interval=result["step"] > warm, own_phases_ns=_measured(row["own_layer_phases_ns"], (*PHASES, "writeback_ns")))
    if slow:
        result["slowest_own_layer"] = _measured(slow, ("layer", "batch_size", "request_miss_rows",
                                                       "interval_overlap_ns", "onload_ns", "attention_ns", "writeback_ns"))
    return result


def _groups(layers):
    layers.sort(key=lambda pair: (-pair[1]["traced_layer_ns"], pair[0]))
    size = (len(layers) + 99) // 100
    slow, regular = layers[:size], layers[size:]
    buckets = []
    for cohort in (regular, slow):
        sums, observed = Counter(), Counter()
        for _, measurements in cohort:
            sums.update(measurements)
            observed.update(measurements.keys())
        buckets.append((sums, observed, len(cohort)))
    metrics = {}
    for key in sorted(COUNTERS):
        if any(obs[key] for _, obs, _ in buckets):
            means = [round(s[key] / obs[key], 2) if obs[key] else None for s, obs, _ in buckets]
            metrics[key] = means + [n - obs[key] for _, obs, n in buckets]
    threshold = slow[-1][1]["traced_layer_ns"]
    return dict(regular_layers=len(regular), slow_layers=size, slow_cutoff_ns=threshold,
                tied_at_cutoff=bool(regular and regular[0][1]["traced_layer_ns"] == threshold),
                slowest_end_lines=[n for n, _ in slow[:3]], unobserved_metrics=len(COUNTERS) - len(metrics),
                paired=metrics)


def _arm(run, trace, plan, arm):
    warm = plan["workload"]["cache_warmup_steps"]
    data = run["data"]
    steady, total = [], Counter()
    tails = AttentionTails()
    digest = hashlib.sha256()

    def events():
        for line, raw in enumerate(trace, 1):
            digest.update(raw)
            event = json.loads(raw)
            yield event
            if event["event"] != "layer_end":
                continue
            tails.add(event)
            requests = event["requests"]
            planned = sum(_count(r["miss_rows"]) for r in requests)
            selected = _count(event["selected_onload_bytes"])
            require(selected == (0 if arm == "hbm" else planned * plan["row_bytes"]), "trace payload mismatch")
            shards = _count(event["issued_shards"])
            total.update(selected_onload_bytes=selected, issued_shards=shards)
            if not all(r["step"] >= warm for r in requests):
                continue
            stages = (*PHASES, "writeback_ns") if run.get("decode_writeback") else PHASES
            values = _measured(event, stages)
            wall = _count(event["end_ns"] - event["start_ns"])
            if len(values) == len(stages):
                values["unattributed_layer_ns"] = _count(wall - sum(values.values()))
            values.update(_measured(event, GROUPS["attention"] + counters.OBSERVE))
            values.update(traced_layer_ns=wall, batch_size=len(requests), planned_miss_rows=planned,
                          issued_shards=shards, selected_onload_bytes=selected)
            for k, v in (event.get("transfer_deltas") or {}).items():
                if k in DELTAS:
                    values[k] = _count(v)
            steady.append((line, values))

    summary = replay_diagnose.diagnose(run, events(), metric="itl", limit=3)
    require(all(total[k] == data[k] for k in ("selected_onload_bytes", "issued_shards")), "trace/report volume mismatch")
    timing = data["residency_timings"]
    require(steady and len(steady) == timing["samples"] and
            sum(m["planned_miss_rows"] for _, m in steady) == timing["shadow_miss_rows"],
            "steady trace/report mismatch")
    for phase in (("onload_ns", "attention_ns", "writeback_ns")
                  if run.get("decode_writeback") else ("onload_ns", "attention_ns")):
        samples = [m[phase] for _, m in steady if phase in m]
        if len(samples) == len(steady):
            require(residency_matrix._quantiles(samples) == timing[phase], "steady timing mismatch")
    later = data["cache_phases"]["later"]
    cpu = _measured(later, ("main_thread_onload_cpu_ns", "process_onload_cpu_ns"))
    if arm != "hbm" and all("onload_ns" in m for _, m in steady):
        cpu["onload_wall_ns"] = sum(m["onload_ns"] for _, m in steady)
        if "main_thread_onload_cpu_ns" in cpu:
            cpu["wall_minus_main_cpu_ns"] = cpu["onload_wall_ns"] - cpu["main_thread_onload_cpu_ns"]
    return dict(capture_id=run["capture_id"], trace_sha256=digest.hexdigest(),
                steady=_groups(steady), steady_cpu=cpu, attention_tails=tails.summary(),
                run_totals=_measured(data, RUN_TIMES + counters.RUN) | _measured(data.get("lifecycle", {}), LIFECYCLE)
                           | _measured(data.get("sdk", {}), counters.WRITE),
                longest_itls=[_tail(t, warm) for t in summary["tails"]])


def breakdown(directory):
    audit = residency_matrix.compare(directory)
    p = json.loads((directory / "plan.json").read_bytes())
    require(p["diagnostic"] is True and audit["plan_id"] == residency_matrix._hash(p), "diagnostic matrix required")
    arms = {}
    for arm in p["arms"]:
        name = "r1-" + arm
        raw = (directory / (name + ".json")).read_bytes()
        run = json.loads(raw)
        require(run["capture_id"] == residency_matrix._hash([p, name]), "wrong capture")
        with (directory / (name + ".jsonl")).open("rb") as trace:
            arms[arm] = _arm(run, trace, p, arm)
            arms[arm]["report_sha256"] = hashlib.sha256(raw).hexdigest()
        system = directory / (name + ".system.jsonl")
        if system.exists():
            arms[arm]["scheduler"] = scheduler_summary(system, run)
    return dict(schema=1, plan_id=audit["plan_id"], rounds_checked=p["rounds"], analyzed_round="r1",
                diagnostic_only=True, groups=GROUPS, arms=arms,
                paired_columns=["regular_mean_observed", "slow_mean_observed", "regular_missing", "slow_missing"],
                notes=[
                    "Steady requires every request step >= warmup. Slow = longest ceil(1%) traced batch layers, ties by end line. Others are regular.",
                    "Times in ns. Missing keys have no observations. Sparse counter deltas omit zeros, so missing can also mean zero or not instrumented.",
                    "Inclusive and concurrent worker, rail, SDK and transfer measurements overlap. Never sum them or subtract them from wall time.",
                    "CPU gap only suggests waiting. It includes worker execution and timer skew. Residual layer time includes tracing and placement probes.",
                    "Longest ITLs include warmup and competing batches. Only steady_interval=true has both tokens after warmup. HBM misses are hypothetical.",
                    "Attention tails use all batches, consecutive >10 ms layers form one cluster. Deferred timings include prior work.",
                    "Scheduler cohorts use same-host windows containing layer ends. Correlation alone cannot identify causes.",
                    "No transport attribution or performance ranking. Resolve end lines against the matching r1 trace on site.",
                ])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        result = breakdown(args.out)
        print(json.dumps(result, separators=(",", ":"), allow_nan=False))
    except (OSError, ValueError, TypeError, KeyError, IndexError, ZeroDivisionError, OverflowError, AttributeError):
        print("Diagnostic matrix rejected. Check the plan, reports and traces locally.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
