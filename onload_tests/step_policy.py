"""Plan and audit the physical objects behind each acknowledged decode token."""

OPTIONS = tuple("HISPARSE_" + name for name in """
    DELTA_LAYERS DELTA_DEPTH DELTA_BYTES DELTA_NX_WORKERS DELTA_BOUND DELTA_PREPARE_STEP
    RETIRE_BYTES RETIRE_BATCH RETIRE_MAX_US RETIRE_RETRIES HISTORY_BOUND DELTA_WORKERS""".split())


def check(valid, reason):
    if not valid:
        raise ValueError(reason)


def validate(opts, work, row_bytes):
    env = opts["env"]
    capacity = env.get("HISPARSE_RETIRE_BYTES", 0)
    check(capacity < 1 << 63 and 1 <= env.get("HISPARSE_RETIRE_BATCH", 64) <= 500
          and env.get("HISPARSE_RETIRE_MAX_US", 2000) <= 1_000_000
          and env.get("HISPARSE_RETIRE_RETRIES", 1) <= 8
          and (capacity or not any(k in env for k in OPTIONS[7:10])), "invalid retirement policy")
    width = env.get("HISPARSE_DELTA_LAYERS", 0)
    history = env.get("HISPARSE_HISTORY_BOUND", 0)
    check(history in (0, 1) and (not history or width and env.get("HISPARSE_PRIVATE_DATA_RECEIPT") == 1
          and env.get("HISPARSE_INTEGRITY_MODE") == 1 and work["context_rows"] % work["page_rows"] == 0
          and not env.get("HISPARSE_ASYNC_WRITE_BYTES")),
          "bound history requires synchronous admission, private data receipts and standard integrity")
    workers = env.get("HISPARSE_DELTA_WORKERS", 1)
    check(workers in (1, 2, 4, 8) and (workers == 1 or width and env.get("HISPARSE_DELTA_PREPARE_STEP")
          and env.get("HISPARSE_DELTA_NX_WORKERS", 1) == 1 and workers <= env.get("HISPARSE_DELTA_DEPTH", 2)
          and workers <= (work["layers"] + width - 1) // width), "invalid concurrent delta writer policy")
    if not width:
        check(not any(k in env for k in OPTIONS[1:4]) and not env.get("HISPARSE_DELTA_BOUND")
              and not env.get("HISPARSE_DELTA_PREPARE_STEP"),
              "missing increment group size")
        return
    depth = env.get("HISPARSE_DELTA_DEPTH", 2)
    bound = env.get("HISPARSE_DELTA_BOUND", 0)
    check(work.get("decode_writeback") and width <= 256 and depth in (1, 2, 4, 8)
          and env.get("HISPARSE_DELTA_NX_WORKERS", 1) in (1, 2, 4, 8)
          and opts["host_cache_hint"] == "none"
          and not any(env.get(k) for k in ("HISPARSE_PRIVATE_TAIL_BYTES", "HISPARSE_ASYNC_SEAL_DEPTH",
                                           "HISPARSE_WRITE_PIPELINE", "HISPARSE_TAIL_ARENA")),
          "step writes require growing private history without a competing writer")
    check(env.get("HISPARSE_DELTA_PREPARE_STEP", 0) in (0, 1), "invalid READ preparation switch")
    check(bound in (0, 1) and (not bound or (env.get("HISPARSE_PRIVATE_DATA_RECEIPT") == 1
                                            and env.get("HISPARSE_INTEGRITY_MODE") == 1)),
          "bound commits need private data receipts and standard integrity")
    n = min(work["batch_size"], work["max_active"], work["requests"])
    parts = 2 if work["layout"] == "split-kv" else 1
    width = min(width, work["layers"])
    ring = min(depth, (work["layers"] + width - 1) // width)
    check(n * parts <= 256 and ring * n * width * row_bytes <= env.get("HISPARSE_DELTA_BYTES", 4 << 20) < 1 << 63,
          "increment batch or scratch budget exceeded")


def audit(data, env, work, replay):
    delta, retirement = data.get("step_delta"), data.get("retirement")
    width = env.get("HISPARSE_DELTA_LAYERS", 0)
    cap = env.get("HISPARSE_RETIRE_BYTES", 0)
    check(bool(width) == bool(delta) and bool(cap) == bool(retirement), "write policy activation drift")
    result = {}
    if delta:
        width = min(width, work["layers"])
        count = work["requests"] * work["steps"]
        batches = sum(replay["batches_by_size"].values())
        groups = (work["layers"] + width - 1) // width
        objects = groups * count * (2 if work["layout"] == "split-kv" else 1)
        bound = bool(env.get("HISPARSE_DELTA_BOUND"))
        check(delta.get("workers", 1) == env.get("HISPARSE_DELTA_WORKERS", 1)
              and delta["layers"] == width and delta["depth"] == env.get("HISPARSE_DELTA_DEPTH", 2)
              and delta["nx_workers"] == env.get("HISPARSE_DELTA_NX_WORKERS", 1) and delta["bound"] is bound
              and delta["peak_groups"] <= delta["depth"] and delta["scratch_bytes"] <= delta["peak_scratch_bytes"] <= env.get("HISPARSE_DELTA_BYTES", 4 << 20)
              and delta["ack_steps"] == count and delta["ack_batches"] == batches and delta["groups"] == batches * groups,
              "incomplete step acknowledgement or pipeline drift")
        tx = data["transfer"]
        prepare = bool(env.get("HISPARSE_DELTA_PREPARE_STEP"))
        check(delta["prepare_step"] == prepare, "READ preparation policy mismatch")
        if tx.get("pull_prepared_objects"):
            check(tx.get("pull_write_prepare_calls") == batches * (1 if prepare else groups)
                  and delta.get("step_prepares", 0) == (batches if prepare else 0), "READ prepare count mismatch")
        check(objects == delta["objects"] == data["decode_commits"] == tx["write_delta_pages"]
              and data["decode_written_bytes"] == data["decode_committed_bytes"] == delta["bytes"]
              == data["decode_write_confirm_bytes"] == tx["write_selected_bytes"]
              and not tx.get("write_base_read_bytes") and not tx.get("read_tail_selected_bytes")
              and not data.get("decode_tail_updates") and not data.get("decode_unsealed_shards"),
              "increment write amplification, missing confirmation or tail")
        check(data.get("decode_write_bound_objects", 0) == (objects if bound else 0)
              and (not bound or (data["decode_write_bound_bytes"] == delta["bytes"]
                                 and not data.get("decode_write_intent_set_keys")
                                 and not data.get("decode_write_receipt_set_keys"))), "bound commit protocol mismatch")
        if env.get("HISPARSE_HISTORY_BOUND"):
            expected = work["requests"] * work["layers"] * (work["context_rows"] // work["page_rows"])
            expected *= 2 if work["layout"] == "split-kv" else 1
            check(work["context_rows"] % work["page_rows"] == 0 and expected > 0
                  and data.get("history_write_bound_objects") == expected
                  and 0 < data.get("history_write_confirm_bytes", 0) == data.get("history_write_bound_bytes")
                  and not data.get("history_write_intent_set_keys")
                  and not data.get("history_write_receipt_set_keys"), "unconfirmed or unbound history")
        if env.get("HISPARSE_SEAL_MULTI_PUBLISH"):
            multi = sum(n for size, n in replay["batches_by_size"].items()
                        if int(size) * (2 if work["layout"] == "split-kv" else 1) > 1)
            stages = 1 + int(not bound) + int(not env.get("HISPARSE_PRIVATE_DATA_RECEIPT"))
            check(data.get("decode_write_multi_publish_calls", 0) == multi * groups * stages > 0,
                  "delta fixed-owner multi-publish count mismatch")
        result.update(("delta_" + k, int(v)) for k, v in delta.items())
    if retirement:
        r = retirement
        check(r["capacity_bytes"] == cap and r["peak_bytes"] <= cap
              and r["batch_size"] == env.get("HISPARSE_RETIRE_BATCH", 64)
              and r["max_age_us"] == env.get("HISPARSE_RETIRE_MAX_US", 2000)
              and r["retry_limit"] == env.get("HISPARSE_RETIRE_RETRIES", 1)
              and not r["pending_jobs"] and r["peak_jobs"] <= r["max_jobs"] == 4 * r["batch_size"]
              and not r["failures"] and all(not r["pending_" + k] and not r["quarantined_" + k]
              and r["submitted_" + k] == r["completed_" + k] for k in ("bytes", "objects", "scopes")),
              "incomplete retirement or retirement budget drift")
        if env.get("HISPARSE_ASYNC_CLOSE_DEPTH"):
            check(r["completed_scopes"] + r["inline_scopes"] == work["requests"], "missing request retirement")
        result.update(("retire_" + k, v) for k, v in r.items())
    return result
