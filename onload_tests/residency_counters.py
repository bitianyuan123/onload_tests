"""Allowlisted counters for reports, diagnostics and the local review bundle."""


def _names(prefix, names):
    return tuple(prefix + name for name in names.split())


TUNING = _names("HISPARSE_", """PRIVATE_DATA_RECEIPT NATIVE_NX_BATCH SEAL_BORROW ASYNC_SEAL_DEPTH ASYNC_SEAL_WORKERS
REPLAY_COMPLETED_READS CACHE_OVERLAP PACK_MAX_COPIES PACK_REUSE_BYTES REUSE_EVENTS""")
WRITE = _names("write_", """metadata_prepare_ns queue_ns task_ns native_batch_calls native_fallback_groups
data_receipts failed_groups intent_set_ns intent_set_calls intent_set_keys data_set_ns data_set_calls data_set_keys
receipt_set_ns receipt_set_calls receipt_set_keys intent_verify_ns intent_verify_calls receipt_verify_ns receipt_verify_calls""")
FALLBACK = _names("read_pack_fallback_", "non_cuda destinations empty overlap payload descriptors no_scatter quota oom")
PACK = FALLBACK + _names("read_pack_", """runs h2d_calls segmented_batches reuse_hits reuse_misses reuse_evictions
wait_ns scatter_available_batches scatter_missing_batches planned_batches planned_pages planned_bytes runs_1_batches
runs_2_batches runs_3_4_batches runs_5p_batches reject_ns""")
CACHE = _names("cache_", """ordered_groups range_check_ns mixed_groups group_hot_pages group_cold_pages
hot_wait_ns cold_service_ns hot_deferred_groups""")
SEAL = _names("seal_", "inline submitted confirmed copy_bytes borrowed_bytes peak commit_ns wait_ns enqueue_ns")
OBSERVE = ("attention_deferred", "seal_poll_ns") + _names("observe_", """ordinal batch main_cpu_ns process_cpu_ns voluntary_switches
involuntary_switches gc_count gc_ns cuda_index_ns cuda_compute_ns cuda_attention_ns read_queue_ns read_wall_ns
read_cpu_ns read_wait_ns read_workers cuda_skipped""")
RUN = ("seal_poll_ns", "seal_release_ns", "read_worker_avoided_jobs", "read_worker_drains",
       "read_worker_saved_drains", "read_worker_reused_events", "observe_samples", "attention_fences", "attention_deferred_layers", "attention_fence_layers",
       "event_reuse_hits", "event_reuse_misses", "idle_event_slots", "idle_pack_bytes")


def metrics(data, env):
    sdk = data.get("sdk", {})
    tx = data["transfer"]
    if env.get("HISPARSE_PRIVATE_DATA_RECEIPT") and (
            not sdk.get("commits") or sdk.get("write_data_receipts") != sdk["commits"]
            or sdk.get("write_receipt_set_keys")):
        raise ValueError("private data receipts not active")
    if env.get("HISPARSE_NATIVE_NX_BATCH") and (
            not sdk.get("write_native_batch_calls") or sdk.get("write_native_fallback_groups")):
        raise ValueError("native batch missing or fallback detected")
    if tx.get("seal_submitted", 0) != tx.get("seal_confirmed", 0):
        raise ValueError("pending seal")
    if env.get("HISPARSE_SEAL_BORROW") and tx.get("seal_copy_bytes"):
        raise ValueError("sealed write borrow fell back to a copy")
    result = {k: sdk.get(k, 0) for k in (*WRITE, "write_metadata_ns", "write_owner_ns", "write_checksum_ns",
              "read_native_calls", "read_native_keys", "read_native_ns", "read_checksum_ns")}
    result.update({k: tx.get(k, 0) for k in (*PACK, *CACHE, *SEAL,
                   "read_pack_batches", "read_pack_fallback_batches", "read_pack_scatter_batches",
                   "read_scoped_batches", "read_scoped_pages", "read_host_cache_pages", "read_tail_pages",
                   "read_pack_fences", "read_pack_h2d_bytes", "read_pack_selected_bytes")})
    result.update({k: data.get(k, 0) for k in ("publish_ns", "release_pool_ns", "placement_ns", "build_payload_ns")})
    for key in WRITE:
        if "decode_" + key in data:
            result["decode_" + key] = data["decode_" + key]
            result["history_" + key] = sdk[key] - data["decode_" + key]
    if any(k in tx for k in FALLBACK) and sum(result[k] for k in FALLBACK) != result["read_pack_fallback_batches"]:
        raise ValueError("unclassified packed read fallback")
    result["pack_attempts"] = result["read_pack_batches"] + result["read_pack_fallback_batches"]
    result["pack_fallback_pct"] = 100 * result["read_pack_fallback_batches"] / max(result["pack_attempts"], 1)
    result["get_keys_per_call"] = result["read_native_keys"] / max(result["read_native_calls"], 1)
    return result
