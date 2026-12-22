"""Compare a single C4 workload and separate synchronous SDK calls from step sums."""

import argparse
from bisect import bisect_right
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re

from .lab_staged import _DIRECT, _RESIDENT, _check_direct, _check_direct_lifetime, _check_gpu_submits, _classify, _summarize
from .owner_hint_bench import _latency


def _load(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def _slow_events(path, calls):
    status = json.loads((path / "summary.json").read_bytes())
    if status["status"] != "CAPTURED" or status["mode"] != "bpf":
        raise ValueError("need a complete BPF window")
    lo, hi = status["bpf_window_ns"]
    active = [c for c in calls if lo <= c["start_ns"] and c["start_ns"] + c["wall_ns"] <= hi]
    if not active or any("tid" not in c or c["tid"] != status["pid"] for c in active):
        raise ValueError("no timed reader TIDs inside this window")
    trace = (path / "bpf.txt").read_text()
    starts = [c["start_ns"] for c in active]
    matches = []
    for line in trace.splitlines():
        if not line.startswith(("slow_syscall ", "slow_offcpu ")):
            continue
        data = {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", line)}
        t = data["start"]
        i = bisect_right(starts, t) - 1
        if i < 0:
            continue
        c = active[i]
        end = data.get("end", t + data.get("duration", 0))
        if c["tid"] != data["tid"] or end > c["start_ns"] + c["wall_ns"]:
            continue
        wake = data.get("wake", 0)
        matches.append(dict(ordinal=c["ordinal"], sdk_ns=c["wall_ns"], syscall=data.get("nr"),
                            kind=line.split()[0], elapsed_ns=end - t,
                            blocked_ns=wake-t if t <= wake <= end else None,
                            wake_to_run_ns=end-wake if t <= wake <= end else None))
    return dict(complete_reads=len(active), above_3ms=sum(c["wall_ns"] > 3000000 for c in active),
                contained_examples=matches[:64])


def _direct_report(rows, summary):
    totals = summary["totals"]
    timings = {k: _latency([r["metrics"].get(k, 0) for r in rows])
               for k in ("read_direct_plan_ns", "read_direct_visible_ns", "direct_control_ns", "direct_lookup_ns",
                         "direct_transfer_ns", "direct_post_ns", "direct_poll_ns", "read_direct_descriptors_ns",
                         "direct_local_copy_ns", "direct_write_encode_ns", "direct_write_rpc_ns",
                         "direct_validate_ns", "direct_native_validate_ns", "direct_marshal_ns", "direct_native_ns", "direct_write_unpack_ns", "direct_slot_wait_ns",
                         "direct_scatter_gpu_ns", "read_scatter_gpu_ns", "read_tile_split_ns",
                         "gpu_lookup_submit_ns", "gpu_wait_notice_ns", "gpu_native_submit_ns", "gpu_refill_ns",
                         "gpu_miss_export_ns", "row_cache_plan_ns", "row_cache_assemble_ns",
                         "gather_submit_ns", "gather_drain_release_ns") if k in totals}
    update = Counter()
    for row in rows:
        update.update(row.get("direct_update", {}))
    measures = dict(step_timing_ns=timings, incremental_totals=dict(update),
                    bytes_per_selected_byte=totals.get("direct_bytes", 0) / summary["selected_bytes"])
    if "gpu_hit_rows" in totals:
        n = totals["gpu_hit_rows"] + totals["gpu_miss_rows"]
        measures.update(gpu_ordinary_hit_fraction=totals["gpu_hit_rows"]/n if n else None,
                        gpu_no_transfer_steps=sum(not r["metrics"].get("direct_transfers") for r in rows),
                        gpu_cache_fill_bytes=totals.get("gpu_refill_rows", 0)*584)
    if totals.get("row_cache_batches"):
        hits = totals.get("row_cache_hits", 0)
        measures.update(row_hit_fraction=hits / (hits + totals.get("row_cache_misses", 0)),
                        full_batch_fraction=totals.get("row_cache_full_batches", 0) / totals["row_cache_batches"],
                        skipped_source_bytes=hits * 584)
        cold = totals.get("row_cache_misses", 0)
        direct = totals.get("row_cache_direct_rows", 0)
        local = totals.get("direct_local_copy_bytes", 0)
        fill = totals.get("row_cache_fill_copy_bytes", 0)
        repack = totals.get("row_cache_hit_copy_bytes", 0)
        saved = totals.get("row_cache_reused_bytes", 0)
        measures.update(host_payload_copy_bytes=local + fill + repack,
                        retained_bytes=saved, retained_fraction=saved / (saved + repack) if saved + repack else None,
                        direct_fill_fraction=direct / cold if cold else None,
                        wr_per_cold_row=totals["direct_wr_count"] / cold if cold and totals.get("direct_wr_count") else None)
    useful = totals.get("read_direct_useful_bytes", 0)
    if useful:
        measures.update(unique_useful_bytes=useful, overread_bytes=totals["direct_bytes"] - useful,
                        payload_amplification=totals["direct_bytes"] / useful)
    for key, n, d in (("wr_per_post", "direct_wr_count", "direct_post_calls"),
                      ("sge_per_wr", "direct_sge_count", "direct_wr_count"),
                      ("cqe_per_nonempty_poll", "direct_cqe_count", "direct_completion_batches")):
        if n in totals and totals.get(d):
            measures[key] = totals[n] / totals[d]
    return measures


def _source_accounting(s):
    initial, closed = s["direct_initial"], s["direct_after_close"]
    phases = ("prepare_rpc", "owner_scope", "owner_location", "owner_lease", "owner_acquire", "owner_copy",
              "owner_install", "pool_resolve", "pool_register", "pool_import", "install")
    times = {p: (initial["direct_" + p + "_ns"], closed["direct_" + p + "_ns"]) for p in phases
             if "direct_" + p + "_ns" in initial and "direct_" + p + "_ns" in closed}
    return dict(source=s["direct_options"]["source"],
                initial_ns={k: a for k, (a, _) in times.items()},
                incremental_ns={k: b - a for k, (a, b) in times.items()},
                initial_copy_bytes=initial["direct_source_copy_bytes"],
                cumulative_copy_bytes=closed["direct_source_copy_bytes"],
                incremental_copy_bytes=closed["direct_source_copy_bytes"] - initial["direct_source_copy_bytes"],
                prepared_pages=closed["direct_prepared_pages"], source_registrations=closed["direct_owner_registrations"],
                imported_segments=closed.get("direct_imports", 0), pool_hits=closed.get("direct_pool_hits"),
                pool_budget_bytes=s["direct_options"].get("pool_bytes"),
                pool_chunk_bytes=s["direct_options"].get("pool_chunk_bytes", 0),
                pool_split_bindings=s["direct_options"].get("pool_split_bindings", False),
                pool_split_pages=closed.get("direct_pool_split_pages", 0),
                pool_reused_bindings=closed.get("direct_pool_reused_bindings", 0),
                pool_split_transfers=closed.get("direct_pool_split_transfers", 0),
                pool_split_ranges=closed.get("direct_pool_split_ranges", 0),
                pool_plan_ns=closed.get("direct_pool_plan_ns", 0),
                pool_native_plans=closed.get("direct_pool_native_plans", 0),
                pool_native_plan_ns=closed.get("direct_pool_native_plan_ns", 0),
                pool_registered_bytes=closed.get("direct_pool_registered_bytes"),
                pool_accounted_bytes=closed.get("direct_pool_accounted_bytes"),
                pool_resolve_ns=closed.get("direct_pool_resolve_ns"),
                pool_register_ns=closed.get("direct_pool_register_ns"), pool_import_ns=closed.get("direct_pool_import_ns"),
                final_live_bytes=closed.get("direct_pool_live_bytes"),
                initial_lease_bytes=initial["direct_owner_lease_used_bytes"],
                arena_capacity_bytes=initial["direct_arena_capacity_bytes"])


def _check_placement(s, writes):
    expected = (0, 0, 0)
    if s["placement"] == "local":
        expected = (64, 64, 64 + int(writes > 0 and s.get("tail_mode", "commit") == "commit"))
    actual = tuple(s.get("a_replicas_" + phase) for phase in ("initial", "ready", "final"))
    if s["placement"] not in ("remote", "local") or actual != expected:
        raise ValueError("missing registered placement or setup evidence")


def inspect(path, bpf=None):
    s = json.loads((path / "summary.json").read_bytes())
    if s["status"] != "VERIFIED" or s.get("trace_dropped") or s.get("mapped_confirmed") is False:
        raise ValueError("incomplete path or activation evidence")
    rows = _load(path / "steps.jsonl")
    if s.get("worker") is not None:
        from .lab_worker import check_worker
        check_worker(s, rows)
    tail = s.get("tail_write", {})
    writes = len(rows) // 4 if s["sequence"] == "decode" else 0
    if s.get("tail_mode") == "private":
        every = s["seal_every"] or 32
        commits = (writes + every - 1) // every
        if (tail.get("commits") != commits or tail.get("acknowledged") != writes
                or tail.get("rows") != writes or tail.get("frozen_bytes") != commits * 37440):
            raise ValueError("incomplete private tail acknowledgement")
    elif tail:
        raise ValueError("unexpected private writes")
    if s.get("window_used") or s.get("cache_after_close", {}).get("read_staged_cache_used_bytes"):
        raise ValueError("unreleased SDK window or cache")
    if "reclaim" in s:
        versions = 64 + tail.get("commits", writes)
        audit = s["reclaim"]
        receipt = s.get("runtime", {}).get("flags", {}).get("HISPARSE_PRIVATE_DATA_RECEIPT") == "1"
        width = 2 if receipt else 3
        if (audit["remaining"] or audit["versions"] != versions or audit["keys"] != versions * width
                or audit.get("data_receipt", False) != receipt
                or audit.get("probed_keys", audit["keys"]) != versions * 3
                or audit.get("clients", audit.get("endpoints")) != 2
                or ("clients" in audit and audit.get("live_sample") != 2*width)):
            raise ValueError("failed private version audit")
    measured = []
    for i, row in enumerate(rows):
        step = i + 1 if s["sequence"] == "decode" else 2
        duration = sum(row[k] for k in ("resolve_submit_ns", "plan_export_ns", "onload_ns", "attention_and_drain_ns"))
        if (row["ordinal"] != i or row["step"] != step or duration != row["wall_ns"]
                or row["end_ns"] - row["start_ns"] != duration or row["warmup"] != (i < s["warmup"])):
            raise ValueError("step order or timing mismatch")
        if not row["warmup"]:
            measured.append(row)
    if not measured or any(s[k] != v for k, v in _summarize(measured).items()):
        raise ValueError("stale or corrupt summary")
    if s["arm"] in _RESIDENT:
        _check_direct_lifetime(s)
        _check_gpu_submits(s, rows)
        if s.get("row_cache") or s["totals"].get("row_cache_tiles"):
            c, final = s["row_cache"], s["row_cache_after_close"]
            if (any(final[k] for k in ("rows", "pages", "held_rows"))
                    or not 0 < c["capacity_rows"] * 584 == c["capacity_bytes"] < s["direct_options"]["slab_bytes"]
                    or c["peak_rows"] > c["capacity_rows"] or c["rows"] > c["peak_rows"]
                    or final["inserted"] != final.get("evicted", 0) + final.get("invalidated", 0)):
                raise ValueError("invalid row cache capacity or retirement")
        if not s.get("row_auto") and s.get("pipeline", "sync") != "sync" and s["device"] == "cuda" and any(
                row["metrics"].get("direct_slot_completions", 0) != row["metrics"].get(
                    "row_cache_tiles", row["metrics"].get("direct_transfers"))
                for row in rows):
            raise ValueError("missing GPU completion evidence")
        if s.get("direct_policy") not in ("exact", "scale-span", "adaptive"):
            raise ValueError("unexpected resident read policy")
        if s["arm"] in _DIRECT:
            _check_placement(s, writes)
        elif (s["placement"] not in ("local", "fixture") or s["direct_options"].get("source") != "local-lease"
              or s["direct_after_close"].get("direct_local_lease_bytes") != 0):
            raise ValueError("local lease or cleanup mismatch")
        for row in rows:
            _check_direct(s["arm"], row["metrics"], s["direct_policy"], s["direct_options"]["overread_bps"])
    signature = {k: s[k] for k in ("lab", "vllm", "device", "sequence", "timing", "diagnostic", "inputs",
                                    "resolver", "attention", "native_libraries", "warmup", "output_sha256")}
    worker = s.get("worker")
    if worker:
        signature["worker"] = {k: worker[k] for k in ("worker_revision", "decode_sha256", "worker_manifest_sha256")}
    signature["trace"] = [(r["step"], r["misses"], r["newest"], r["pages"]) for r in measured]
    fingerprint = sha256(json.dumps(signature, sort_keys=True).encode()).hexdigest()
    data = {k: s[k] for k in ("arm", "placement", "client", "export", "env", "pack_reuse_bytes",
                              "history_ns", "release_ns", "samples", "selected_bytes")}
    for k in ("acquire", "submit", "ipc_requested", "reclaim", "before_close_window_bytes", "cache", "cache_after_close", "a_replicas_initial", "a_replicas_ready", "a_replicas_final", "mapped_confirmed", "peak_window_bytes"):
        if k in s:
            data[k] = s[k]
    if s["arm"] in _RESIDENT:
        for key in ("direct_policy", "direct_options", "direct_open_ns", "direct_prepare_ns", "direct_initial",
                    "direct_final", "direct_after_close"):
            data[key] = s[key]
    main = measured[1:] if s["sequence"] == "decode" and len(measured) > 1 else measured
    data.update(first=rows[0]["onload_ns"], active=_summarize(main),
                p99_exploratory=len(main) < 1000, physical_urma_verified=None)
    data.update({k: s[k] for k in ("worker", "runtime", "pipeline", "tile_pages", "tail_mode", "seal_every",
                                   "row_cache", "row_cache_after_close", "gpu_directory", "cuda_graph", "miss_queue", "graph_burst",
                                   "tail_write", "critical_path_ns", "sequence_wall_ns", "process_cpu_ns",
                                   "gc_policy", "gc_start_ns", "gc_end_ns", "gc_frozen", "peak_rss_kib",
                                   "write_profile", "direct_setup_profile") if k in s})
    critical = sum(r["incremental_write_ns"] + r["wall_ns"] for r in measured) + tail.get("drain_ns", 0)
    if s.get("critical_path_ns", critical) != critical:
        raise ValueError("missing write or tail drain accounting")
    data["step_including_write_ns"] = _latency([r["wall_ns"] + r["incremental_write_ns"] for r in main])
    data["phase_ns"] = {k: _latency([r["metrics"].get(k, 0) for r in main])
                        for k in ("read_native_ns", "acquire_ns", "read_ns", "read_checksum_ns",
                                  "gather_context_ns", "gather_views_ns", "gather_payload_h2d_ns",
                                  "gather_descriptor_h2d_ns", "gather_fused_h2d_ns", "gather_kernel_launch_ns",
                                  "gather_event_record_ns", "gather_mapped_launch_ns",
                                  "attention_submit_ns", "attention_validate_ns", "framework_gather_ns",
                                  "framework_outside_direct_ns", "native_copy_submit_ns",
                                  "stream_resolve_ns", "stream_onload_ns", "stream_attention_ns",
                                  "gather_submit_ns", "gather_drain_release_ns", "read_scatter_gpu_ns",
                                  "direct_scatter_gpu_ns", "read_lab_mapped_ns", "read_plan_ns")
                        if k in data["active"]["totals"]}
    if s["arm"] in _RESIDENT:
        data["direct_active"] = _direct_report(main, data["active"])
        if s["arm"] in _DIRECT:
            data["source_accounting"] = _source_accounting(s)
    if s["diagnostic"] and s["route"] == "staged":
        trace = path / "client.jsonl"
        all_calls = _load(trace) if trace.exists() else []
        retire_tid = tail.get("async_retirement", {}).get("retire_tid")
        classified = _classify(rows, all_calls, tail.get("writer_tid"), retire_tid)
        if any(s[k] != v for k, v in classified.items()):
            raise ValueError("missing or mismatched SDK call trace")
        calls = [c for c in all_calls if not c["warmup"] and c["stage"] == "read"]
        if any(not c["ok"] for c in calls):
            raise ValueError("failed SDK read")
        sums = Counter()
        for c in calls:
            sums[c["ordinal"]] += c["wall_ns"]
        write_reads = [c for c in all_calls if not c["warmup"] and c["stage"] == "write"]
        background = [c for c in all_calls if not c["warmup"] and c["stage"] == "async_write"]
        retired = [c for c in all_calls if not c["warmup"] and c["stage"] == "async_retire"]
        sdk = dict(calls=len(calls), write_phase_reads=len(write_reads),
                   async_retire_reads=len(retired), async_retire_read_ns=sum(c["wall_ns"] for c in retired),
                   async_write_reads=len(background), async_write_read_ns=sum(c["wall_ns"] for c in background),
                   write_phase_read_ns=sum(c["wall_ns"] for c in write_reads),
                   bindings=Counter(c["binding"] or "unobserved" for c in calls),
                   above_3ms=sum(c["wall_ns"] > 3000000 for c in calls),
                   per_step_ns=_latency([sums[r["ordinal"]] for r in measured]))
        for k in ("wall_ns", "thread_cpu_ns", "binding_ns", "binding_cpu_ns"):
            if calls and all(c[k] is not None for c in calls):
                sdk[k] = _latency([c[k] for c in calls])
        if bpf:
            sdk["bpf"] = _slow_events(bpf, calls)
        data["sdk"] = sdk
    elif bpf:
        raise ValueError("BPF correlation requires a DataSystem diagnostic run")
    return fingerprint, data


def compare(paths, bpf=None):
    if bpf and len(paths) != 1:
        raise ValueError("correlate one client at a time")
    runs = [inspect(path, bpf) for path in paths]
    if len({key for key, _ in runs}) != 1:
        raise ValueError("different replay, outputs, instrumentation or device")
    return dict(workload=runs[0][0], runs=[run for _, run in runs])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path, nargs="+")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--bpf", type=Path)
    args = parser.parse_args()
    report = compare(args.runs, args.bpf)
    with args.out.open("x") as dest:
        json.dump(report, dest, indent=2, allow_nan=False)
        dest.write("\n")


if __name__ == "__main__":
    main()
