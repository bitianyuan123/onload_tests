"""Allowlisted counters for reports, diagnostics and the local review bundle."""


def _names(prefix, names):
    return tuple(prefix + name for name in names.split())


SPARSE_TUNING = _names("HISPARSE_", """INTEGRITY_MODE INTEGRITY_SAMPLE_BPS SPARSE_CHUNK_BYTES CHUNK_INDEX_MAX_BPS PACKED_INTERVALS PACKED_REORDER SHARE_RANGES READ_POLICY READ_MAX_RANGES READ_MAX_PERCENT
READ_RANGE_COST_BYTES READ_SGE_COST_BYTES READ_MERGE_GAP_BYTES READ_FIXED_COST_BYTES READ_PROMOTE_RANGES
READ_PROMOTE_BUDGET_BYTES READ_TRACK_PAGES""")
_SPARSE_FIELDS = "policy_pages auto_pages capable_pages fallback_pages pages ranges bytes saved_bytes pack_bytes"
SPARSE = _names("read_sparse_", _SPARSE_FIELDS + " admit_pages raw_cold_bytes planned_bytes sampled_pages logical_bytes plan_ns promoted_pages promoted_bytes")
SPARSE_SDK = _names("sparse_", """pages ranges selected_bytes fallback_pages unindexed_pages backend_missing_pages
aligned_full_pages contiguous_bytes copy_bytes copy_ns split_plans split_bytes sampled_pages""")
STAGED_TUNING = _names("HISPARSE_STAGED_", "ACQUIRE_PAGES SUBMIT_PAGES CACHE_BYTES CACHE_ENTRIES CACHE_ADMISSION_HITS")
STAGED_TUNING += _names("HISPARSE_STAGED_", "RANGE_CACHE_BYTES LEASE_BYTES LEASE_RESERVE_BYTES")
STAGED_GAUGES = _names("read_staged_cache_", "used_bytes peak_bytes capacity_bytes entries retired_entries reserve_bytes releasing_bytes quarantined_bytes")
STAGED = STAGED_GAUGES + _names("read_staged_cache_", "batches full_hit_batches hits misses hit_bytes fill_bytes deferred_bytes evictions lookup_ns copy_ns admissions admitted_bytes pressure_events map_hits partial_hits bypass_pages cold_bytes assemble_ns")
STAGED += _names("read_staged_", "acquire_batches acquire_pages submit_batches submit_pages")
STAGED += ("write_lease_base_pages", "write_lease_base_bytes")
STAGED += _names("read_pipeline_", "service_ns submitted wait_ns window_retries")
STAGED += _names("read_uva_", "batches pages spans selected_bytes plan_bytes fallbacks")
TUNING = SPARSE_TUNING + STAGED_TUNING + _names("HISPARSE_", """REQUIRE_OWNER_LEASES REQUIRE_OWNER_METADATA REQUIRE_OWNER_HANDLES PRIVATE_DATA_RECEIPT NATIVE_NX_BATCH SEAL_BORROW SEAL_BATCH_PAGES SEAL_TRACE_LIMIT SEAL_BATCH_POLLS SEAL_MULTI_PUBLISH SEAL_NX_WORKERS REPLAY_SEAL_FENCE TAIL_ARENA ASYNC_SEAL_DEPTH ASYNC_SEAL_WORKERS DIRECT_ASYNC_SEAL
STAGED_PIPELINE PACKED_SINGLETONS UVA_MIN_SPANS REPLAY_COMPLETED_READS CACHE_OVERLAP PACK_MAX_COPIES PACK_REUSE_BYTES REUSE_EVENTS""")
WRITE = _names("write_", """bound_objects bound_bytes bound_bind_ns confirm_bytes confirm_calls confirm_ns indexed_objects indexed_bytes chunk_count chunk_table_bytes chunk_base64_bytes record_bytes
metadata_prepare_ns queue_ns task_ns multi_publish_calls native_batch_calls native_fallback_groups
data_receipts failed_groups intent_set_ns intent_set_calls intent_set_keys data_set_ns data_set_calls data_set_keys
receipt_set_ns receipt_set_calls receipt_set_keys intent_verify_ns intent_verify_calls receipt_verify_ns receipt_verify_calls""")
FALLBACK = _names("read_pack_fallback_", "non_cuda destinations empty overlap payload descriptors no_scatter quota oom")
PACK = FALLBACK + _names("read_pack_", """runs h2d_calls segmented_batches reuse_hits reuse_misses reuse_evictions
wait_ns scatter_available_batches scatter_missing_batches planned_batches planned_pages planned_bytes runs_1_batches
runs_2_batches runs_3_4_batches runs_5p_batches reject_ns""")
STAGED_PHASE = _names("read_staged_cache_", "batches full_hit_batches hits misses hit_bytes partial_hits")
OWNER_LEASE = _names("owner_lease_", "batches full_hit_batches hits hit_bytes")
OWNER_HANDLES = _names("owner_", "handle_batches handle_objects handle_bytes identity_bytes")
OWNER_PHASE = OWNER_LEASE + OWNER_HANDLES + tuple("""owner_coalesced_groups owner_read_groups owner_native_calls owner_native_keys
owner_materialized_bytes device_gather_calls device_gather_objects owner_sparse_pages owner_sparse_bytes
owner_sparse_saved_bytes""".split())
STEADY_CACHE = frozenset("steady_" + key for key in (*STAGED_PHASE, *OWNER_PHASE, "all_hot"))
CACHE = STAGED + _names("cache_", """ordered_groups range_check_ns mixed_groups group_hot_pages group_cold_pages
hot_wait_ns cold_service_ns hot_deferred_groups""")
GATHER = OWNER_LEASE + OWNER_HANDLES + ("owner_coalesced_groups",) + _names("owner_sparse_", _SPARSE_FIELDS) + tuple("""device_gather_calls device_gather_objects owner_read_groups owner_logical_bytes
owner_cached_pages owner_cached_bytes owner_copy_bytes owner_sparse_contiguous_bytes
owner_aggregated_batches owner_packed_batches owner_post_calls owner_chain_calls owner_pack_bytes
owner_original_wrs owner_vector_wrs owner_assemble_ns
owner_policy_mismatches owner_resolve_ns owner_resolve_keys owner_local_metadata_hits owner_resolve_calls
owner_raw_cold_bytes owner_planned_bytes owner_verified_bytes owner_exact_bytes owner_unmeasured_integrity_groups
owner_sparse_split_plans owner_sparse_split_bytes owner_sampled_pages
owner_native_calls owner_native_keys owner_materialized_bytes owner_native_ns owner_checksum_ns owner_unmeasured_groups
device_plan_batches device_plan_cache_hits device_plan_ns device_queue_ns owner_plan_batches owner_plan_cache_hits owner_plan_ns owner_queue_ns
device_export_ns device_rpc_ns owner_handle_lookup_ns owner_handle_queue_ns owner_check_ns owner_claim_ns owner_acquire_ns owner_bind_ns
owner_transfer_ns owner_release_ns owner_zero_length_cqes post_batch_calls""".split())
RESOLVE = tuple("""resolve_calls resolve_keys resolve_unique_keys resolve_hits resolve_ns retain_snapshot_calls
resolve_manifest_hits resolve_manifest_fetch_keys resolve_manifest_fetch_calls resolve_manifest_get_keys resolve_manifest_get_calls
live_manifest_bytes live_manifest_pages live_manifest_rejections retain_validation_calls retain_validation_ns retain_validation_keys
read_packed_singleton_calls read_packed_singleton_keys read_reservations read_requested_refs read_joined_refs read_reordered_batches read_reordered_calls_saved""".split())
SEAL = _names("seal_", "inline submitted confirmed batch_groups batch_pages prepare_ns copy_bytes borrowed_bytes peak commit_ns wait_ns enqueue_ns backpressure_ns backpressure_events")
SEAL += _names("tail_arena_", "bytes pinned_bytes allocations reuses fragmented")
SEAL += ("write_tail_pinned_bytes", "read_tail_pinned_bytes", "write_tail_budget_bypasses")
OBSERVE = ("attention_deferred", "seal_poll_ns") + _names("observe_", """ordinal batch main_cpu_ns process_cpu_ns voluntary_switches
involuntary_switches gc_count gc_ns cuda_index_ns cuda_compute_ns cuda_attention_ns read_queue_ns read_wall_ns
read_cpu_ns read_wait_ns read_workers cuda_skipped""")
RUN = ("seal_poll_ns", "seal_release_ns", "seal_fence_ns", "read_worker_avoided_jobs", "read_worker_drains",
       "read_worker_saved_drains", "read_worker_reused_events", "observe_samples", "attention_fences", "attention_deferred_layers", "attention_fence_layers",
       "event_reuse_hits", "event_reuse_misses", "idle_event_slots", "idle_pack_bytes")


def staged_all_hot(tx, pages):
    hits = tx.get("read_staged_cache_hits", 0)
    hit_bytes = tx.get("read_staged_cache_hit_bytes", 0)
    requested = tx.get("read_sparse_logical_bytes", 0) - tx.get("read_sparse_saved_bytes", 0)
    return (0 < pages == hits == tx.get("read_sparse_policy_pages") and tx.get("read_staged_cache_misses", 0) == 0
            and tx.get("read_staged_cache_capacity_bytes", 0) > 0
            and 0 < requested == hit_bytes and not tx.get("read_sparse_raw_cold_bytes")
            and not tx.get("read_sparse_planned_bytes"))


def check_owner_handles(owner, required=False):
    values = tuple(owner.get(key, 0) for key in OWNER_HANDLES)
    if any(type(value) is not int or value < 0 for value in values):
        raise ValueError("invalid owner handle counters")
    if not required and not any(values):
        return
    batches, objects, size, identity = values
    calls, pages = owner.get("device_gather_calls", 0), owner.get("device_gather_objects", 0)
    if not (0 < batches <= objects <= pages and 0 <= calls - batches <= pages - objects
            and (batches == calls) == (objects == pages) and (not required or batches == calls)
            and size == 8 * objects and identity >= 10 * objects):
        raise ValueError("missing or inconsistent owner handle coverage")


def _check_owner_leases(owner, required):
    calls = owner["device_gather_calls"]
    pages = owner["device_gather_objects"]
    batches = owner["owner_lease_batches"]
    full = owner["owner_lease_full_hit_batches"]
    hits = owner["owner_lease_hits"]
    hit_bytes = owner["owner_lease_hit_bytes"]
    groups = owner["owner_read_groups"]
    savings = owner["owner_coalesced_groups"]
    if not 0 <= savings <= pages - owner["owner_cached_pages"] - groups:
        raise ValueError("invalid owner scoped grouping")
    if not required and not any((batches, full, hits, hit_bytes)):
        return
    if not (batches == calls > 0 and owner["owner_local_metadata_hits"] == pages
            and hits == owner["owner_cached_pages"] and not owner["owner_copy_bytes"]
            and hits <= hit_bytes <= owner["owner_cached_bytes"] <= owner["owner_logical_bytes"]
            and bool(hits) == bool(hit_bytes) == bool(owner["owner_cached_bytes"])
            and 0 <= full <= min(hits, batches) and batches - full <= groups <= pages - hits
            and (full == batches) == (hits == pages)):
        raise ValueError("missing or inconsistent owner lease coverage")
    if full == batches and any(owner[k] for k in ("owner_native_calls", "owner_native_keys",
                                                  "owner_materialized_bytes", "owner_raw_cold_bytes",
                                                  "owner_planned_bytes")):
        raise ValueError("owner reported cold reads on fully cached batches")


def owner_all_hot(tx, rails, pages):
    batches = tx.get("read_owner_batches", 0)
    if not 0 < batches <= pages or tx.get("read_owner_batch_pages") != pages:
        return False
    owner = {k: sum(rail.get(k, 0) for rail in rails.values()) for k in GATHER}
    if owner["owner_lease_full_hit_batches"] != batches:
        return False
    _check_owner_leases(owner, True)
    return (owner["device_gather_objects"] == pages and not owner["owner_policy_mismatches"]
            and owner["device_gather_calls"] == batches and owner["owner_lease_hits"] == pages)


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
    if env.get("HISPARSE_DIRECT_ASYNC_SEAL") and data.get("decode_commits") and not tx.get("seal_confirmed"):
        raise ValueError("no asynchronous direct seals confirmed")
    if env.get("HISPARSE_SEAL_BATCH_PAGES", 1) > 1 and data.get("decode_commits"):
        if not tx.get("seal_batch_groups") or tx["seal_batch_pages"] > tx["seal_confirmed"]:
            raise ValueError("no confirmed grouped decode seals")
        calls = data.get("decode_write_multi_publish_calls", 0)
        if env.get("HISPARSE_SEAL_MULTI_PUBLISH"):
            stages = 2 if env.get("HISPARSE_PRIVATE_DATA_RECEIPT") else 3
            if calls != stages * tx["seal_batch_groups"]:
                raise ValueError("wrong number of fixed-owner group publications")
    if env.get("HISPARSE_TAIL_ARENA") and not tx.get("tail_arena_bytes"):
        raise ValueError("missing tail arena")
    if env.get("HISPARSE_TAIL_ARENA") == 2 and (
            not tx.get("tail_arena_pinned_bytes") or not tx.get("write_tail_pinned_bytes")):
        raise ValueError("pinned D2H tail writes inactive")
    limit = data.get("device_gather_limit", 0)
    rails = data.get("rail_profile", {})
    owner = {key: sum(rail.get(key, 0) for rail in rails.values()) for key in GATHER}
    require_leases = env.get("HISPARSE_REQUIRE_OWNER_LEASES")
    require_handles = env.get("HISPARSE_REQUIRE_OWNER_HANDLES")
    if (require_handles or owner["owner_handle_batches"]) and not limit:
        raise ValueError("owner handles require authenticated device gather")
    for rail in rails.values():
        check_owner_handles(rail)
    check_owner_handles(owner, require_handles)
    if owner["owner_handle_objects"] > owner["owner_local_metadata_hits"]:
        raise ValueError("owner handle lookup lacks local metadata coverage")
    if require_leases and not limit:
        raise ValueError("owner lease verification requires authenticated device gather")
    if any(type(rail.get(key, 0)) is not int or rail.get(key, 0) < 0
           for rail in rails.values() for key in (*OWNER_LEASE, "owner_coalesced_groups")):
        raise ValueError("invalid owner lease counters")
    _check_owner_leases(owner, require_leases)
    if env.get("HISPARSE_REQUIRE_OWNER_METADATA") and tx.get("read_rh2d_pages") and (
            not limit or owner["owner_local_metadata_hits"] != tx["read_rh2d_pages"]):
        raise ValueError("missing owner metadata coverage")
    if owner["owner_policy_mismatches"]:
        raise ValueError("owner read policy differs from client trial")
    if limit or tx.get("read_owner_batches") or owner["device_gather_calls"]:
        calls, pages = owner["device_gather_calls"], owner["device_gather_objects"]
        if not (type(limit) is int and 1 <= limit <= 64 and 0 < calls <= pages <= limit * calls
                and calls == tx.get("read_owner_batches")
                and pages == tx.get("read_owner_batch_pages") == tx.get("read_rh2d_pages")
                and owner["owner_logical_bytes"] >= tx.get("read_rh2d_selected_bytes", 0)
                and owner["owner_resolve_keys"] == pages
                and 0 <= owner["owner_local_metadata_hits"] <= pages
                and owner["owner_resolve_calls"] == pages - owner["owner_local_metadata_hits"]
                and 0 <= owner["owner_cached_pages"] <= pages
                and 0 <= owner["owner_read_groups"] <= pages - owner["owner_cached_pages"]):
            raise ValueError("device gather activation or accounting mismatch")
    result = {k: sdk.get(k, 0) for k in (*WRITE, *RESOLVE, *SPARSE_SDK, "materialized_bytes", "write_metadata_ns", "write_owner_ns", "write_checksum_ns",
              "read_verified_bytes", "read_exact_bytes",
              "read_native_calls", "read_native_keys", "read_native_ns", "read_checksum_ns")}
    result.update({k: tx.get(k, 0) for k in (*PACK, *CACHE, *SEAL, *SPARSE,
                   "read_pack_batches", "read_pack_fallback_batches", "read_pack_scatter_batches",
                   "read_scoped_batches", "read_scoped_pages", "read_host_cache_pages", "read_tail_pages",
                   "read_owner_batches", "read_owner_batch_pages", "read_owner_batch_ns", "read_sealing_pages",
                   "read_pack_fences", "read_pack_h2d_bytes", "read_pack_selected_bytes")})
    result.update({k: data.get(k, 0) for k in ("seal_fence_ns", "seal_release_ns", "seal_poll_ns", "publish_ns", "release_pool_ns", "placement_ns", "build_payload_ns")})
    if limit:
        result.update(owner, device_gather_limit=limit, objects_per_owner_call=pages / calls)
    prefix = "owner_sparse_" if limit else "read_sparse_"
    mode = env.get("HISPARSE_READ_POLICY", 0)
    eligible = result[prefix + "policy_pages"]
    auto = result[prefix + "auto_pages"]
    sparse = result[prefix + "pages"]
    capable = result[prefix + "capable_pages"]
    fallback = result[prefix + "fallback_pages"]
    size = result[prefix + "bytes"]
    saved = result[prefix + "saved_bytes"]
    ranges = result[prefix + "ranges"]
    logical = owner["owner_logical_bytes"] if limit else result["read_sparse_logical_bytes"]
    if (not 0 <= sparse <= capable <= eligible or not eligible - capable <= fallback <= eligible - sparse
            or auto != (eligible if mode == 2 else 0) or (not mode and eligible)
            or not sparse <= ranges <= size or not sparse <= saved or size + saved > logical
            or not 0 <= result[prefix + "pack_bytes"] <= size
            or (not sparse and (ranges or size or saved))
            or (limit and mode and eligible != pages - owner["owner_cached_pages"])):
        raise ValueError("sparse read policy or coverage accounting mismatch")
    packed = owner["owner_sparse_contiguous_bytes"] if limit else result["sparse_contiguous_bytes"]
    split = result.get("owner_sparse_split_bytes" if limit else "sparse_split_bytes", 0)
    hits = result["read_staged_cache_hits"]
    cache_bytes = (env.get("HISPARSE_STAGED_CACHE_BYTES") or env.get("HISPARSE_STAGED_RANGE_CACHE_BYTES")
                   or env.get("HISPARSE_STAGED_LEASE_BYTES", 0))
    if hits and (limit or not cache_bytes or result["read_staged_cache_capacity_bytes"] != cache_bytes
                 or result["read_staged_cache_hit_bytes"] < hits):
        raise ValueError("missing staged selection cache evidence")
    batches = result["read_staged_cache_batches"]
    full = result["read_staged_cache_full_hit_batches"]
    misses = result["read_staged_cache_misses"]
    if batches or full or env.get("HISPARSE_STAGED_LEASE_BYTES") or env.get("HISPARSE_STAGED_RANGE_CACHE_BYTES"):
        if (limit or not cache_bytes or result["read_staged_cache_capacity_bytes"] != cache_bytes
                or not 0 <= full <= min(hits, batches) or batches - full > misses
                or (full == batches) != (misses == 0) or (not batches and hits)
                or tx.get("read_staged_acquire_batches", batches) != batches
                or tx.get("read_staged_acquire_pages", hits + misses) != hits + misses
                or result["read_staged_cache_peak_bytes"] > cache_bytes):
            raise ValueError("invalid staged cache batch coverage")
    all_hot = bool(hits and staged_all_hot(tx, eligible))
    # A mixed batch may send only single ranges to the SDK. This does not prove packed delivery.
    partial = result["read_staged_cache_partial_hits"]
    partial_only = (not limit and 0 < partial <= misses and result["read_staged_cache_hit_bytes"] >= partial
                    and 0 < env.get("HISPARSE_STAGED_RANGE_CACHE_BYTES", 0) == result["read_staged_cache_capacity_bytes"])
    single_cold = ((hits or partial_only) and 0 < sdk.get("sparse_pages", 0) == sdk.get("sparse_ranges")
                   and sparse - hits <= sdk["sparse_pages"] <= min(sparse, misses))
    if env.get("HISPARSE_PACKED_INTERVALS") and ranges > sparse and (
            result[prefix + "pack_bytes"] != split or not 0 <= packed + split <= size
            or (packed + split == 0 and not (all_hot or single_cold))):
        raise ValueError("multi-range compact delivery was not observed")
    if mode == 3 or env.get("HISPARSE_INTEGRITY_MODE"):
        raw = result.get("owner_raw_cold_bytes" if limit else "read_sparse_raw_cold_bytes", 0)
        planned = result.get("owner_planned_bytes" if limit else "read_sparse_planned_bytes", 0)
        if planned < raw or (mode == 3 and env.get("HISPARSE_INTEGRITY_MODE") == 1 and planned != raw):
            raise ValueError("exact source coverage mismatch")
        if limit and owner["owner_unmeasured_integrity_groups"]:
            raise ValueError("unmeasured owner integrity coverage")
        if mode == 3 and sparse and not raw and not all_hot:
            raise ValueError("missing cold source byte coverage")
        result["planned_read_amplification"] = planned / raw if raw else 0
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
