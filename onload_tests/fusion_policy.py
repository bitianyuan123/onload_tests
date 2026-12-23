"""Opt-in controls and evidence for the R9 multi-request replay."""
import os

OPTIONS = ("HISPARSE_MISS_QUEUE_WIDTH", "HISPARSE_NATIVE_READ", "HISPARSE_JOIN_ROW_BYTES",
           "HISPARSE_JOIN_OVERLAP_GRANULE", "HISPARSE_JOIN_FILL_BPS", "HISPARSE_MAPPED_HISTORY_BYTES",
           "HISPARSE_JOIN_SLOT_ALIGN", "HISPARSE_JOIN_ROW_SCATTER", "HISPARSE_READ_THREAD", "HISPARSE_MISS_SIGNAL")


def validate(arm, opts, work):
    env = opts["env"]
    width, native, size, granule, rate, mapped, align, scatter, worker, signal = (env.get(k, 0) for k in OPTIONS)
    if signal and (not width or not 1 <= signal <= 65536):
        raise ValueError("invalid GPU miss signal budget")
    if worker not in (0, 1) or worker and not native:
        raise ValueError("READ thread requires native READ")
    if native not in (0, 1) or max(size, mapped, rate) >= 2**63:
        raise ValueError("invalid native issue or memory/rate budget")
    if scatter not in (0, 1) or scatter and not size:
        raise ValueError("batched scatter needs a row cache")
    if width or native or size or granule or rate or align:
        if arm not in ("pull-gpu", "pull-host") or not env.get("HISPARSE_PULL_JOIN"):
            raise ValueError("fusion requires a joined READ arm")
        if width and not work["topk"] <= width <= 65536:
            raise ValueError("queue width must fit top-k")
        if align and (not size or align & (align-1) or not 32 <= align <= 4096 or granule not in (0, align)):
            raise ValueError("invalid slot alignment")
        if granule and (not size or granule & (granule-1) or not 32 <= granule <= 4096):
            raise ValueError("overlap needs a row cache and confirmed power-of-two granule")
        if bool(rate) != bool(size and arm == "pull-gpu"):
            raise ValueError("GPU cache requires an explicit background READ byte rate")
    if mapped and (arm != "ds-local" or opts["host_cache_bytes"] or opts["io_workers"] != 1
                   or opts["host_cache_hint"] != "none" or work["context_rows"] < work["page_rows"]
                   or any(env.get(k) for k in ("HISPARSE_ASYNC_WRITE_BYTES", "HISPARSE_STAGED_PIPELINE",
                           "HISPARSE_STAGED_CACHE_BYTES", "HISPARSE_STAGED_LEASE_BYTES",
                           "HISPARSE_STAGED_RANGE_CACHE_BYTES"))):
        raise ValueError("mapping requires local history and no competing cache")


def cache_options(arm, shape, env):
    size = int(env.get("HISPARSE_JOIN_ROW_BYTES", 0))
    if not size:
        return None
    granule = int(env.get("HISPARSE_JOIN_OVERLAP_GRANULE", 0))
    unit = shape.row_bytes // (2 if shape.layout == "split-kv" else 1)
    align = int(env.get("HISPARSE_JOIN_SLOT_ALIGN", granule)) or 1
    stride = (unit+align-1)//align*align
    if stride > size or arm not in ("pull-host", "pull-gpu"):
        raise ValueError("invalid joined row budget or transport")
    opts = dict(capacity_bytes=size, slot_bytes=stride,
                batched_scatter=bool(int(env.get("HISPARSE_JOIN_ROW_SCATTER", 0))))
    if arm == "pull-host":
        opts.update(staged_overlap_granule_bytes=granule)
    else:
        rate = int(env.get("HISPARSE_JOIN_FILL_BPS", 0))
        burst = min(size, max(stride, 65536))
        opts.update(overlap_granule_bytes=granule, background_read=dict(
            rate_bytes_per_sec=rate, burst_bytes=burst, max_batch_bytes=burst, max_pending_bytes=min(size, 4*burst)))
    return opts


def configure(arm, shape, config):
    if os.getenv("HISPARSE_NATIVE_READ") == "0":
        os.environ["HISPARSE_READ_ISSUER"] = "python"
    if os.getenv("HISPARSE_NATIVE_READ") == "1":
        if arm not in ("pull-host", "pull-gpu"):
            raise ValueError("native READ requires the registered READ provider")
        os.environ.update(HISPARSE_READ_ISSUER="native", HISPARSE_READ_PLANNER="native")
    rows = cache_options(arm, shape, os.environ)
    return dict(config, row_cache=rows) if rows else config


def audit(data, env):
    width = env.get("HISPARSE_MISS_QUEUE_WIDTH", 0)
    budget = env.get("HISPARSE_MAPPED_HISTORY_BYTES", 0)
    queue = data.get("miss_queue", {})
    if bool(width) != bool(queue) or bool(budget) != bool(data.get("mapped_history_mode")):
        raise ValueError("queue or mapping policy drift")
    totals = {}
    tx = data.get("transfer", {})
    tiles = tx.get("pull_joined_tiles", 0)
    if tiles and (tx.get("pull_joined_cuda_kernels") != tiles or tx.get("pull_joined_cuda_fallbacks")):
        raise ValueError("joined staging requires one CUDA scatter per tile")
    moved = tx.get("row_direct_slot_bytes", 0) or tx.get("row_hit_bytes", 0)
    if bool(tx.get("row_scatter_cuda_kernels")) != bool(moved and env.get("HISPARSE_JOIN_ROW_SCATTER")):
        raise ValueError("batched row scatter coverage mismatch")
    if queue:
        if queue.get("signal_batches", 0) != (queue["batches"] if env.get("HISPARSE_MISS_SIGNAL") else 0):
            raise ValueError("GPU queue signal coverage mismatch")
        if (queue["device"] != "cuda" or queue["width"] != width or queue["miss_rows"] != data["miss_rows"]
                or queue["batches"] != data["attention_batches"] or queue["input_rows"] != data["topk_rows"]
                or queue["record_bytes"] != 8 * (queue["requests"] + queue["miss_rows"])):
            raise ValueError("missing or incomplete GPU miss queue")
        if env.get("HISPARSE_NATIVE_READ") and queue.get("native_groups", 0) != queue["requests"] - queue["empty"]:
            raise ValueError("native miss grouping coverage mismatch")
        totals.update(("miss_queue_" + k, n) for k, n in queue.items() if type(n) is int)
    if budget:
        m = {k.removeprefix("mapped_history_"): n for k, n in data.items() if k.startswith("mapped_history_")}
        if (m["mode"] != "cuda-shm" or not 0 < m["peak_registered_bytes"] <= m["budget_bytes"] == budget
                or not 0 < m["peak_lease_bytes"] <= budget or not m["shm_leases"]
                or m["registrations"] != m["unregistrations"]
                or any(m.get(k) for k in ("registered_bytes", "lease_bytes", "leases", "table_bytes",
                                           "plan_bytes_per_side", "quarantined"))
                or not 0 < m["gather_bytes"] == tx.get("read_mapped_history_selected_bytes", 0)
                or not tx.get("read_mapped_history_pages")):
            raise ValueError("local SHM mapping missing, not used, or not drained")
        totals.update(("mapped_history_" + k, n) for k, n in m.items() if type(n) is int)
    return totals
