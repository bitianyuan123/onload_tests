"""Bounded, numeric summaries of the actual slow READ layers in a diagnostic replay."""
import argparse
from collections import Counter, defaultdict
import heapq
import json
from pathlib import Path

from .read_replay import check, PULL
from .replay_diagnose import diagnose


_COUNTERS = """bytes batches wrs sges posts completions inferred_cqes inferred_bytes transfer_ns wr_plan_ns session_lock_ns reuse_ns
post_ns cq_wait_ns cq_process_ns visible_ns native_issues thread_issues thread_queue_ns thread_wall_ns thread_cpu_ns issuer_pack_ns cq_wait_calls cq_polls cq_empty cq_nonempty cq_activity_waits""".split()
_HOST = """onload_ns planning_ns attention_ns writeback_ns process_onload_cpu_ns main_thread_onload_cpu_ns
attention_index_ns attention_compute_submit_ns attention_wait_ns seal_poll_ns""".split()
_OTHER = """pull_plan_ns pull_lookup_and_queue_ns pull_copy_ns pull_bind_ns pull_binds pull_bind_hits
pull_joined_calls pull_joined_scopes pull_joined_plan_ns pull_joined_tiles pull_joined_wait_ns
pull_joined_descriptor_bytes pull_joined_native_plans pull_joined_cuda_kernels pull_joined_cuda_fallbacks
miss_queue_produce_ns miss_queue_consume_ns miss_queue_replay_pack_ns miss_queue_replay_submit_ns
miss_queue_decode_records_ns miss_queue_native_batches miss_queue_ready_wait_ns miss_queue_signal_polls miss_queue_signal_sleeps miss_queue_record_bytes miss_queue_replay_input_bytes row_plan_ns row_lookup_queue_ns row_hit_bytes
row_scatter_cuda_kernels row_scatter_descriptor_bytes row_remap_ns row_scatter_ns
row_unique_hit_bytes row_partial_batches row_cold_plan_ns row_overlap_prepare_ns row_overlap_cold_ns row_overlap_wall_ns host_cache_drain_release_ns
row_overlap_batches row_overlap_conflicts row_staged_conflicts read_tail_selected_bytes read_sealing_bytes""".split()


def profile(run, trace):
    arm = run["residency_arm"]
    check(arm in PULL and run["decode_writeback"], "use a growing READ diagnostic run")
    prefix = "pull_gpu_" if arm == "pull-gpu" else "pull_staged_"
    origin = run["replay"]["run_start_ns"]
    warm = run["host_cache_policy"]["warmup_steps"]
    tx = run["data"]["transfer"]
    check(tx.get(prefix + "cq_wait_calls", 0) > 0, "repeat with HISPARSE_READ_TIMING=1")
    totals, phases, slow = Counter(), defaultdict(Counter), []
    ordinal = 0

    def checked():
        nonlocal ordinal
        for row in trace:
            yield row
            if row["event"] != "layer_end":
                continue
            ordinal += 1
            delta = row["transfer_deltas"]
            fields = {k: delta[prefix + k] for k in _COUNTERS if prefix + k in delta}
            totals.update(fields)
            fields.update({k: delta[k] for k in _OTHER if k in delta})
            fields.update({k: row[k] for k in _HOST if k in row})
            check(all(type(n) is int and n >= 0 for n in fields.values()), "invalid timing")
            requested = row["selected_onload_bytes"]
            selected = delta.get("pull_selected_bytes", 0)
            check(requested == selected + delta.get("row_hit_bytes", 0) + delta.get("read_tail_selected_bytes", 0)
                  and fields.get("bytes", 0) == (selected if arm == "pull-gpu" else delta.get("pull_unique_bytes", 0))
                  and fields.get("wrs", 0) == fields.get("completions", 0), "layer demand or completion drift")
            if any(r["step"] < warm for r in row["requests"]):
                continue
            name = ("remote" if selected else "local_rows" if delta.get("row_hit_bytes")
                    else "tail_only" if requested else "hbm_hit")
            phases[name].update(fields, samples=1, requested_bytes=requested)
            if selected:
                sample = dict(ordinal=ordinal, layer=row["layer"], start_offset_ns=row["start_ns"] - origin,
                              request_count=len(row["requests"]), requested_bytes=requested, **fields)
                item = (fields["onload_ns"], ordinal, sample)
                if len(slow) < 12:
                    heapq.heappush(slow, item)
                elif item > slow[0]:
                    heapq.heapreplace(slow, item)

    diagnose(run, checked(), limit=1)
    check(all(totals[k] == tx.get(prefix + k, 0) for k in _COUNTERS), "trace and session totals differ")
    check(slow and phases["remote"]["bytes"] == run["data"]["cache_phases"]["later"][prefix + "bytes"],
          "missing steady READ evidence")
    return dict(arm=arm, layers=ordinal, diagnostic_only=True, steady_totals=phases,
                slowest_remote_layers=[x[2] for x in sorted(slow, reverse=True)])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--result", required=True, type=Path)
    parser.add_argument("--trace", required=True, type=Path)
    args = parser.parse_args()
    with args.trace.open() as stream:
        print(json.dumps(profile(json.loads(args.result.read_bytes()), map(json.loads, stream)), sort_keys=True))


if __name__ == "__main__":
    main()
