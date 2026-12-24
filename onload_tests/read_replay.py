"""Independent receipt checks for A-initiated READ in growing-history replays."""

import json
import re
from pathlib import Path

PULL = ("pull-host", "pull-gpu")
DIRECT = ("required", "pull-gpu")
OPTIONS = ("HISPARSE_WORKER_READ", "HISPARSE_WORKER_PREPARE", "HISPARSE_REPLAY_GPU_POOL", "HISPARSE_PREPARE_BAR1", "HISPARSE_PULL_JOIN", "HISPARSE_PULL_JOIN_REQUESTS")
MATRICES = {"pull": PULL, "client": ("packed", *PULL), "direct": ("staged", "required", "pull-gpu"),
            "full": ("staged", "packed", "pull-host", "required", "pull-gpu")}


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def transport_config(path):
    cfg = json.loads(path.read_bytes())
    check(isinstance(cfg, dict) and set(cfg) == {"read_transport"}, "use an isolated read_transport overlay")
    reader = cfg["read_transport"]
    check(isinstance(reader, dict) and reader.get("foreground", "read") == "read"
          and isinstance(reader.get("provider"), str) and reader["provider"], "missing foreground READ provider")
    return reader


def configure(config, arm, path):
    if arm not in PULL:
        check(path is None and "read_transport" not in config, "use a dedicated pull-host or pull-gpu arm")
        return config
    check(path is not None and not config.get("durable") and "row_cache" not in config,
          "READ needs a transport overlay and volatile, uncached private history")
    options = {k: v for k, v in config.items() if k not in ("rh2d_provider", "rh2d_multirail", "read_transport")}
    return dict(options, read_transport=transport_config(path))


def transport_inputs(args, plan):
    paths = {}
    for arm in PULL:
        path = getattr(args, arm.replace("-", "_") + "_config", None)
        check((arm in plan["arms"]) == bool(path), f"provide {arm} config only for a planned READ arm")
        if path:
            paths[arm] = transport_config(path)
    if tuple(plan["arms"][-3:]) == MATRICES["client"]:
        check(all(spec["provider"] == "datasystem" for spec in paths.values()),
              "client matrix requires Worker-authorized DS client READ on both arms")
    factory = getattr(args, "gpu_target_factory", None)
    if factory:
        check("pull-gpu" in paths, "holder requires a GPU READ comparison")
    return dict(paths=paths, factory=factory)


def validate_client_stats(tx, expected):
    stats = {k[8:]: v for k, v in tx.items() if k.startswith("pull_ds_")}
    if not expected:
        check(not stats, "unexpected DataSystem client READ grants")
        return
    logical = stats.get("logical_bytes", stats.get("snapshot_bytes", 0))
    partition = stats.get("partition_grants", 0)
    check(all(type(v) is int and v >= 0 for v in stats.values())
          and stats.get("enabled") == 1 and 1 <= stats.get("rails", 0) <= 4
          and stats.get("granted") == stats.get("released") == tx["pull_prepared_objects"] > 0
          and stats.get("prepare_calls", 0) >= tx["pull_prepare_calls"] > 0
          and stats.get("release_calls", 0) > 0 and stats.get("sdk_prepare_ns", 0) > 0
          and 0 < logical * stats["rails"] <= stats["registered_bytes"]
          and logical == stats.get("partition_bytes", 0) + stats.get("snapshot_bytes", 0)
          and stats.get("preregistered", 0) <= partition <= stats["granted"]
          and bool(partition) == bool(stats.get("partition_bytes"))
          and (partition < stats["granted"]) == bool(stats.get("snapshot_bytes"))
          and 0 < stats["peak_registered_bytes"] <= stats["registered_bytes"]
          and not stats.get("prepare_errors") and not tx.get("pull_demand_prepare_calls")
          and all(stats.get(k) == 0 for k in ("live", "pending", "live_registered_bytes")),
          "missing or undrained client READ grants")


def validate_worker_stats(sdk, env, issued):
    stats = {k[12:]: v for k, v in sdk.items() if k.startswith("worker_read_")}
    if not env.get("HISPARSE_WORKER_READ"):
        check(not stats, "unexpected worker READ path")
        return
    check(all(type(v) is int and v >= 0 for v in stats.values())
          and stats.get("confirmed", 0) == stats.get("calls", 0)
          and stats.get("first_touches", 0) == stats.get("released_keys", 0)
          and all(stats.get(k) == 0 for k in ("live_bytes", "live_keys", "retiring", "inflight")),
          "worker READ failed or inventory not drained")
    check(bool(stats.get("prepared_keys")) == bool(env.get("HISPARSE_WORKER_PREPARE")),
          "worker READ preauthorization differs from plan")
    check(not issued or (stats.get("confirmed", 0) and stats.get("released_keys", 0)
                         and stats.get("data_bytes", 0) and stats.get("ranges", 0)),
          "missing worker READ confirmations")


def validate_policy(arm, opts, growing):
    env = opts["env"]
    if arm in PULL:
        check(growing and env.get("HISPARSE_READ_POLICY") == 3 and env.get("HISPARSE_INTEGRITY_MODE") == 1
              and not opts["host_cache_bytes"] and opts["io_workers"] == 1
              and not any(env.get(k) for k in ("HISPARSE_PACKED_INTERVALS", "HISPARSE_SCOPED_READS",
                          "HISPARSE_REQUIRE_OWNER_HANDLES", "HISPARSE_REQUIRE_OWNER_LEASES",
                          "HISPARSE_REQUIRE_OWNER_METADATA", "HISPARSE_STAGED_PIPELINE"))
              and env.get("HISPARSE_REPLAY_GPU_POOL") == 1, "READ requires exact standard, a fixed target and one issuer")
    check(not env.get("HISPARSE_WORKER_PREPARE") or env.get("HISPARSE_WORKER_READ"),
          "worker preauthorization requires worker READ")
    if env.get("HISPARSE_WORKER_READ"):
        check(arm == "packed" and env.get("HISPARSE_READ_POLICY") == 3 and env.get("HISPARSE_INTEGRITY_MODE") == 1
              and env.get("HISPARSE_PACKED_SINGLETONS") == 1 and not opts["host_cache_bytes"],
              "worker READ requires an uncached packed arm with exact standard singleton reads")
    if arm == "packed":
        check(env.get("HISPARSE_PACKED_INTERVALS") == 1, "packed comparison requires packed intervals")
    limit = env.get("HISPARSE_PULL_JOIN_REQUESTS", 0)
    check(type(limit) is int and 0 <= limit < 1 << 31 and (not limit or (arm in PULL and env.get("HISPARSE_PULL_JOIN"))),
          "bounded READ groups require joined READ")
    check(arm == "pull-gpu" or not env.get("HISPARSE_PREPARE_BAR1"), "GPU READ controls on another arm")
    check(arm in PULL or not env.get("HISPARSE_PULL_JOIN"), "joined READ on another arm")


def capacity(workload, page_bytes, row_bytes, delta_layers=0, *, append=False):
    active = min(workload["max_active"], workload["requests"])
    layers = workload["layers"] * active
    if delta_layers:
        pages = (workload["context_rows"] + workload["page_rows"] - 1) // workload["page_rows"] * layers
        if append:
            return dict(objects=pages * (2 if workload["layout"] == "split-kv" else 1),
                        payload_bytes=pages * page_bytes, hot_bytes=layers * workload["hot_rows"] * row_bytes)
        groups = (workload["layers"] + delta_layers - 1) // delta_layers
        return dict(objects=(pages + workload["steps"] * groups * active) * (2 if workload["layout"] == "split-kv" else 1),
                    payload_bytes=pages * page_bytes + workload["steps"] * layers * row_bytes,
                    hot_bytes=layers * workload["hot_rows"] * row_bytes)
    pages = (workload["context_rows"] + workload["steps"]) // workload["page_rows"] * layers
    return dict(objects=pages * (2 if workload["layout"] == "split-kv" else 1),
                payload_bytes=pages * page_bytes, hot_bytes=layers * workload["hot_rows"] * row_bytes)


def _number(values, name, default=0):
    n = values.get(name, default)
    check(type(n) is int and n >= 0, f"missing or negative {name}")
    return n


def _lane(tx, lane, expected):
    size, batches, posts, wrs, sges, completions = (
        _number(tx, lane + "_" + k) for k in ("bytes", "batches", "posts", "wrs", "sges", "completions"))
    check(size == expected and 0 < batches <= posts <= wrs <= sges <= size and wrs == completions,
          "incomplete READ transfer, WR, SGE or completion accounting")
    return batches


def target_evidence(run, arm, env):
    target = run["data"].get("gpu_target")
    check(bool(target) == bool(env.get("HISPARSE_REPLAY_GPU_POOL")), "target pool activation drift")
    if not target:
        return {}
    requests = run["workload"]["requests"]
    slots = min(requests, run["max_active"])
    check(target["slots"] == slots and target["acquisitions"] == requests and 0 < target["peak_slots"] == run["replay"]["observed_peak_active"] <= slots
          and target["reuses"] == requests - target["peak_slots"] and target["bytes"] == run["data"]["peak_hot_slot_bytes"]
          and target["pre_registered"] is bool(env.get("HISPARSE_PREPARE_BAR1"))
          and target["holder"] is run["holder_target"], "unexpected allocation, lifetime or holder")
    adm, active, closed = (target[k] for k in ("admission", "active", "after_close"))
    if arm == "pull-gpu":
        count = _number(active, "pull_bar1_registrations")
        check(count > 0 and _number(active, "pull_bar1_windows") > 0
              and _number(active, "pull_bar1_registered_bytes") >= target["bytes"]
              and _number(closed, "pull_bar1_windows", None) == 0
              and _number(closed, "pull_bar1_registered_bytes", None) == 0,
              "missing active or released BAR1 mapping")
        if target["pre_registered"]:
            check(_number(adm, "pull_bar1_registrations") == count and target["prepare_ns"] > 0,
                  "late BAR1 registration in a prepared run")
    elif any(_number(s, "pull_bar1_windows") or _number(s, "pull_bar1_registrations") for s in (adm, active, closed)):
        raise ValueError("A-side BAR1 READ registration on a control arm")
    return {"gpu_target_" + k: _number(target, k) for k in
            ("allocation_ns", "prepare_ns", "release_ns", "holder_release_ns", "drain_ns", "bytes", "slots", "reuses")}


def pull_metrics(data, arm, env):
    gpu = arm == "pull-gpu"
    tx, sdk = data["transfer"], data["sdk"]
    lane = "pull_gpu" if gpu else "pull_staged"
    other = "pull_staged" if gpu else "pull_gpu"
    rows = int(env.get("HISPARSE_JOIN_ROW_BYTES", 0))
    joined = env.get("HISPARSE_PULL_JOIN") in (1, "1")
    path = "read_rh2d" if gpu else "read_row_staged" if rows else "read_pull_staged"
    check(bool(data.get("row_cache")) == bool(rows), "row cache activation drift")
    check(not data.get("rail_profile") and not data.get("device_gather_limit") and not data.get("configured_rail_count")
          and not data.get("consumer_replica_pages_after_read") and not data.get("host_cache")
          and (rows or not tx.get("read_host_cache_pages"))
          and not any(sdk.get(k) for k in ("read_native_calls", "materializations", "materialized_bytes", "resolve_calls"))
          and not any(tx.get(k) for k in ("pull_demand_prepare_calls", "read_owner_batches", "read_owner_batch_pages",
                     "read_rh2d_fallback_pages", "read_sparse_fallback_pages",
                     "read_pull_staged_pages" if gpu else "read_rh2d_pages"))
          and not any(v for k, v in tx.items() if k.startswith(other + "_"))
          and (gpu and rows or not any(v for k, v in tx.items() if k.startswith("pull_fill_"))),
          "READ mixed with WRITE, SDK materialization, fallback or demand prepare")
    history, committed = data["created_objects"], data.get("decode_commits", 0)
    check(_number(tx, "pull_history_prepared_objects") == history
          and _number(tx, "pull_write_prepared_objects") == committed
          and _number(tx, "pull_prepared_objects") == _number(tx, "pull_retired_objects") == history + committed
          and _number(tx, "pull_live_objects", None) == 0 and _number(tx, "pull_retire_calls") > 0
          and _number(tx, "pull_prepare_calls") == _number(tx, "pull_history_prepare_calls")
          + _number(tx, "pull_write_prepare_calls") > 0, "incomplete READ grant lifecycle")
    selected = _number(tx, "pull_selected_bytes")
    unique = _number(tx, "pull_unique_bytes")
    tail = _number(tx, "read_tail_selected_bytes")
    hits = _number(tx, "row_hit_bytes")
    fill = _number(tx, "pull_fill_bytes")
    if rows:
        check(joined and tx.get("row_capacity_bytes") == rows and _number(tx, "row_slab_bytes") >= rows
              and not any(tx.get(k) for k in ("row_pending_bytes", "row_inflight", "row_resident", "row_fill_errors"))
              and selected + hits == _number(tx, "row_selected_bytes")
              and hits == _number(tx, "read_host_cache_selected_bytes")
              and _number(tx, "row_join_groups") == _number(data, "pull_join_groups")
              and _number(tx, "row_join_scopes") == _number(data, "pull_join_requests"),
              "undrained, incomplete or unjoined row cache")
        if gpu:
            check(fill == _number(tx, "row_fill_bytes"), "background fill mismatch")
            if fill:
                _lane(tx, "pull_fill", fill)
                check(sum(n for k, n in tx.items() if re.fullmatch(r"pull_fill_rail_[0-9]+_bytes", k)) == fill,
                      "background rail mismatch")
        else:
            check(unique == _number(tx, "row_direct_slot_bytes"), "staged slot accounting mismatch")
    else:
        check(not hits and not tx.get("row_batches"), "unexpected row activity")
    hot_pages = _number(tx, "read_host_cache_pages") if gpu and rows else 0
    check(0 < unique <= selected and (rows and not gpu or selected == _number(tx, path + "_selected_bytes"))
          and selected + hits + tail == data["selected_onload_bytes"]
          and _number(tx, path + "_pages") + _number(tx, "read_tail_pages") + hot_pages == data["issued_shards"]
          and _number(tx, "read_sealing_bytes") <= tail, "unaccounted direct or private-tail demand")
    sealed_rows = _number(data, "sealed_read_rows")
    misses = _number(data, "miss_rows")
    check(misses > 0 and not data["selected_onload_bytes"] % misses, "invalid READ row width")
    sealed_bytes = sealed_rows * data["selected_onload_bytes"] // misses
    append_bytes = _number(data, "append_read_rows") * data["selected_onload_bytes"] // misses
    check(append_bytes + sealed_bytes <= selected + hits and
          (not append_bytes or data.get("append") and not hits and not committed)
          and _number(tx, "pull_append_read_bytes") == append_bytes, "invalid append READ payload")
    check(sealed_bytes <= selected + hits and (not sealed_bytes or committed > 0), "invalid sealed READ payload")
    total = selected if gpu else unique
    _lane(tx, lane, total)
    rail_key = re.compile(lane + r"_rail_[0-9]+_bytes").fullmatch
    rails = {k: _number(tx, k) for k in tx if rail_key(k)}
    check(sum(rails.values()) == total, "READ rail byte mismatch")
    check(_number(tx, "pull_joined_calls") == (_number(tx, "pull_calls") if joined else 0)
          and (not gpu or not tx.get("pull_copy_ns")), "READ join policy drift or unexpected staging")
    if joined and not rows:
        check(_number(data, "pull_join_groups") == tx.get("pull_joined_calls")
              and _number(data, "pull_join_requests") == tx.get("pull_joined_scopes"), "joined scope mismatch")
        if not gpu:
            check(unique == _number(tx, "pull_joined_staged_bytes") and _number(tx, "pull_joined_tiles") > 0,
                  "joined staging did not use the registered slab")
    if "HISPARSE_NATIVE_READ" in env and not int(env["HISPARSE_NATIVE_READ"]):
        check(not tx.get(lane + "_native_issues") and not tx.get("pull_fill_native_issues"),
              "unexpected native READ issuer")
    if int(env.get("HISPARSE_NATIVE_READ", 0)):
        for channel in ([lane, "pull_fill"] if fill else [lane]):
            check(_number(tx, channel + "_native_issues") == _number(tx, channel + "_batches") > 0,
                  "native READ issue coverage mismatch")
            check(tx.get(channel + "_thread_issues", 0) == int(env.get("HISPARSE_READ_THREAD", 0)) *
                  _number(tx, channel + "_batches"), "native READ worker coverage mismatch")
    inferred = _number(tx, lane + "_inferred_cqes")
    inferred_bytes = _number(tx, lane + "_inferred_bytes")
    check(inferred <= tx[lane + "_completions"] and inferred <= inferred_bytes <= total
          and bool(inferred) == bool(inferred_bytes), "inferred READ completion mismatch")
    limit = int(env.get("HISPARSE_PULL_JOIN_REQUESTS", 0))
    check(_number(data, "pull_join_request_limit") == limit, "READ join limit drift")
    if rows:
        check(_number(tx, "pull_joined_calls") <= _number(data, "pull_join_groups")
              and _number(tx, "pull_joined_scopes") <= _number(data, "pull_join_requests"),
              "more cold joins than submitted row groups")
    if limit:
        check(0 < _number(data, "pull_join_peak_requests") <= limit, "bounded READ join mismatch")
    later = data["cache_phases"]["later"]
    steady = _number(later, "pull_selected_bytes")
    check(0 < steady <= selected and 0 < _number(later, "pull_unique_bytes") <= steady
          and _number(later, path + "_pages") > 0 and not later.get("pull_demand_prepare_calls")
          and steady + _number(later, "row_hit_bytes") + _number(later, "read_tail_selected_bytes") == later["selected_bytes"],
          "no verified steady READ or incomplete steady delivery")
    _lane(later, lane, steady if gpu else later["pull_unique_bytes"])
    metrics = {k: _number(tx, k) for k in ("read_tail_pages", "read_tail_selected_bytes",
                                          "read_sealing_pages", "read_sealing_bytes")}
    metrics.update(rails)
    metrics.update((k, _number(tx, k)) for k in tx if k.startswith("pull_ds_"))
    metrics.update((k, _number(data, k)) for k in ("pull_join_request_limit", "pull_join_groups",
                                                   "pull_join_peak_requests", "pull_join_requests"))
    for prefix, fields in (("pull_", """prepare_calls prepared_objects prepare_ns prepare_rpc_ns import_ns
            prepare_publish_ns live_objects peak_objects history_prepare_calls history_prepared_objects
            history_prepare_ns write_prepare_calls write_prepared_objects write_prepare_ns demand_prepare_calls
            binds bind_ns bind_hits bind_remaps selected_bytes unique_bytes plan_ns lookup_and_queue_ns copy_ns
            calls joined_calls joined_scopes retire_calls retired_objects retire_ns retire_rpc_ns
            bar1_window_hits bar1_registrations"""),
            (lane + "_", """bytes wrs sges posts completions transfer_ns batches wr_plan_ns native_plans inferred_cqes inferred_bytes""")):
        for field in fields.split():
            metrics[prefix + field] = _number(tx, prefix + field)
    for field in """thread_queue_ns thread_wall_ns thread_cpu_ns session_lock_ns reuse_ns post_ns cq_wait_ns cq_process_ns visible_ns cq_wait_calls
                    cq_polls cq_empty cq_nonempty cq_activity_waits""".split():
        name = lane + "_" + field
        if name in tx:
            metrics[name] = _number(tx, name)
    if not rows:
        metrics.update(pull_history_selected_bytes=selected-sealed_bytes-append_bytes, pull_sealed_selected_bytes=sealed_bytes)
        if data.get("append"):
            metrics.update(pull_append_selected_bytes=append_bytes, pull_append_read_calls=_number(tx, "pull_append_read_calls"))
    metrics.update((k, v) for k, v in tx.items() if type(v) is int and
                   (k.startswith(("row_", "pull_fill_", "pull_joined_")) or
                    k.endswith(("_issuer_pack_ns", "_thread_issues", "_native_issues", "_native_plans"))))
    metrics.update(pull_sealed_demand_bytes=sealed_bytes, pull_total_wire_bytes=total + fill,
                   pull_wire_per_demand=(total + fill) / (selected + hits),
                   pull_steady_bytes=later[lane + "_bytes"], pull_rail_count=len(rails),
                   pull_nonempty_rails=sum(bool(v) for v in rails.values()),
                   pull_bytes_per_unique=total / unique, pull_wr_per_post=tx[lane + "_wrs"] / tx[lane + "_posts"],
                   pull_sge_per_wr=tx[lane + "_sges"] / tx[lane + "_wrs"])
    if lane + "_cq_polls" in tx:
        check(_number(tx, lane + "_cq_polls") == _number(tx, lane + "_cq_empty") + _number(tx, lane + "_cq_nonempty"),
              "READ CQ polling totals differ")
    return metrics


def run_args(parser):
    parser.add_argument("--gpu-target-factory", metavar="module:factory")
    parser.add_argument("--pull-gpu-config", type=Path, help="private read_transport overlay for GPU READ")
    parser.add_argument("--pull-host-config", type=Path, help="private read_transport overlay for staged READ")
