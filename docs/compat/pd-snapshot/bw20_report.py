"""Recheck original step ledgers, pair every placement and render self-contained curves."""

import csv
import html
import json
from dataclasses import asdict
from hashlib import sha256
from math import ceil
from statistics import median

from bw5_native import check
from bw20_sources import placement


def pct(values, p):
    return sorted(values)[ceil(len(values) * p / 100) - 1]


def metrics(report, c):
    from bw20_runtime import trace

    rows = report["samples"]
    check(
        report["schema"] == 20
        and report["case"] == asdict(c)
        and len(rows) == c.steps == 128
        and report["stop"] > report["start"]
        and report["actual_gpu_peak_bytes"] >= c.footprint()["hbm"]
        and len(report["runtime_sha"]) == 64
        and report["drain_ns"] >= 0,
        "invalid runtime identity or extent",
    )
    tag = sha256()
    local = placement(c.batch, c.local_pct, c.seed)
    local_misses = 0
    for i, (r, logical) in enumerate(zip(rows, trace(c), strict=True)):
        tag.update(logical)
        m = r["misses_by_request"]
        check(
            r["step"] == i
            and len(m) == c.batch
            and min(m) >= 0
            and max(m) <= c.topk
            and sum(m) == r["misses"]
            and (c.mode != "hbm" or not sum(m))
            and r["verified_rows"] == (c.verify_rows or c.topk) * c.batch,
            "missing step, verification or actual residency",
        )
        check(
            r["wall_ns"] == sum(r[k + "_ns"] for k in ("prepare", "onload", "write", "finish"))
            and all(
                type(r[k + "_ns"]) is int and r[k + "_ns"] >= 0
                for k in (
                    "prepare",
                    "onload",
                    "write",
                    "finish",
                    "gpu_prepare",
                    "gpu_onload",
                    "gpu_write",
                    "gpu_span",
                    "cpu",
                    "process_cpu",
                    "verify",
                )
            )
            and min(r["wall_ns"], r["cpu_ns"], r["verify_ns"], r["gpu_span_ns"]) > 0,
            "bad synchronized stage clocks",
        )
        local_misses += sum(m[j] for j in local)
    check(report["trace"] == tag.hexdigest(), "wrong logical top-k replay")
    info = report["info"]
    misses = sum(r["misses"] for r in rows)
    if c.mode != "hbm":
        check(misses > 0, "expected at least the cold first step")
    n = info.get("native", {})
    routes = info.get("routes", {})
    if c.mode in ("local", "mixed", "remote"):
        check(
            info["local_requests"] == len(local)
            and info["remote_requests"] == c.batch - len(local)
            and info["retire_ns"] > 0
            and info["cached_bytes"] == c.footprint()["cache"],
            "wrong source pools",
        )
        if local:
            stats = info["local_map"]
            check(
                stats["mapped_history_mode"] == "cuda-shm"
                and stats["mapped_history_lease_bytes"] == len(local) * c.row_bytes * c.context
                and stats["mapped_history_shm_leases"] == len(local) * c.context // 4096
                and routes.get("shm_rows", 0) > 0,
                "missing SHM evidence",
            )
            check(routes["shm_rows"] + routes.get("local_dynamic", 0) == local_misses, "local path mismatch")
        if local or c.cache_pages:
            check(
                routes.get("routed_rows", 0) == misses
                and routes.get("remote_dynamic", 0) + routes.get("cache_rows", 0) == misses - local_misses,
                "route rows do not balance",
            )
        if c.cache_pages:
            check(routes.get("cache_rows", 0) > 0, "empty DRAM cache experiment")
        if c.mode != "local":
            check(
                n.get("wrs", 0) == n.get("completed")
                and n.get("bytes", 0) > 0
                and not n.get("read_rpc_calls")
                and not n.get("rpc_write_batches")
                and info["remote_tx"].get("read_index_batches", 0) > 0,
                "missing direct indexed READ evidence",
            )
            if c.pattern != "seal":
                for key, counter in (
                    ("PHYSICAL_INDEX", "physical_index_batches"),
                    ("LINEAR_PLAN", "linear_plan_batches"),
                ):
                    if report["settings"].get("DS_NATIVE_READ_" + key) == "1":
                        check(n.get(counter, 0) > 0, "requested fast path inactive: " + counter)
                expected = (misses - local_misses - routes.get("cache_rows", 0)) * c.row_bytes
                check(not n.get("bind_rpc_calls") and not n.get("refreshes"), "cold bind on prebound history")
                check(n["bytes"] == expected, "remote bytes diverged from exact history")
    if report["settings"].get("HISPARSE_VERIFY_MAPPED") == "1" and c.mode in ("remote", "mixed"):
        tx = info["remote_tx"]
        evidence = {k: v for k, v in tx.items() if k.startswith((
            "read_ds_map_", "read_row_decline_", "read_row_single_", "read_row_prefetch_calls",
            "read_row_layers", "read_row_mapped_layers")) and v}
        evidence["received"] = n.get("bytes", 0)
        reason = json.dumps(evidence, sort_keys=True)
        check(tx.get("read_row_layers",0) > 0
              and tx.get("read_row_layers") == tx.get("read_row_mapped_layers")
              and not any(v for k,v in tx.items() if k.startswith("read_ds_map_fallback_")),
              "unproven mapped READ, fallback or partial coverage " + reason)
        if c.pattern != "seal":
            check(tx.get("read_ds_map_bytes") == n["bytes"],"missing mapped bytes " + reason)
        if report["settings"].get("HISPARSE_CPU_PLANS") == "1":
            check(tx.get("read_ds_map_linear_batches",0)>0,"no native window plans " + reason)
    active = sum(r["wall_ns"] for r in rows)
    check(report["replay_ns"] >= active + report["drain_ns"], "invalid replay interval")
    workload = c.footprint()
    steady = [r for r in rows if r["step"] > 0 and (r["step"] + 1) % 64]
    result = {
        "mode": c.mode,
        "batch": c.batch,
        "context": c.context,
        "topk": c.topk,
        "hot_rows": c.hot_rows,
        "pattern": c.pattern,
        "seed": c.seed,
        "local_pct": c.local_pct,
        "cache_pages": c.cache_pages,
        "export": c.export,
        "overlap": c.overlap,
        "commit_bind": c.commit_bind,
        "steps": c.steps,
        "row_bytes": c.row_bytes,
        "verify_rows": c.verify_rows,
        "history_request_B": workload["history_per_request"],
        "history_total_B": c.batch * workload["history_per_request"],
        "local_history_B": len(local) * workload["history_per_request"] if c.mode in ("local", "mixed") else 0,
        "remote_history_B": (c.batch - len(local)) * workload["history_per_request"] if c.mode in ("remote", "mixed") else 0,
        "shm_registered_B": info.get("local_map", {}).get("mapped_history_registered_bytes", 0),
        "hbm_payload_B": workload["hbm"],
        "pinned_payload_B": workload["pinned"],
        "cache_B": workload["cache"],
        "measured_steps_ns": active,
        "gap_us": (report["replay_ns"] - active - report["drain_ns"]) / 1000,
        "post_step_us": sum(r["verify_ns"] for r in rows) / 1000,
        "steady_hits": 1 - sum(s["misses"] for s in steady) / (len(steady) * c.batch * c.topk),
        "hits": 1 - misses / (c.steps * c.batch * c.topk),
        "misses": misses,
        "local_miss_pct": 100 * local_misses / misses if misses else 0,
        "cache_rows": routes.get("cache_rows", 0),
        "index_batches": info.get("remote_tx", {}).get("read_index_batches", 0),
        "physical_hits": n.get("physical_index_hits", 0),
        "physical_fallbacks": n.get("physical_index_fallbacks", 0),
        "linear_batches": n.get("linear_plan_batches", 0),
        "plan_shards": n.get("parallel_plan_shards", 0),
        "ur_bytes": n.get("bytes", 0),
        "wrs": n.get("wrs", 0),
        "posts": n.get("posts", 0),
        "binds": n.get("binds", 0),
        "refreshes": n.get("refreshes", 0),
        "kv_steps_s": c.batch * c.steps * 1e9 / (active + report["drain_ns"]),
        "replay_steps_s": c.batch * c.steps * 1e9 / report["replay_ns"],
        "bind_rpc": n.get("bind_rpc_calls", 0),
        "rpc": n.get("rpc_calls", 0),
        "active_GBps": n.get("bytes", 0) / active,
        "drain_us": report["drain_ns"] / 1000,
        "peak_mib": report["actual_gpu_peak_bytes"] / 1048576,
        "first_us": rows[0]["wall_ns"] / 1000,
        "steady_us": median(r["wall_ns"] for r in steady) / 1000,
        "seal_max_us": max(rows[63]["wall_ns"], rows[127]["wall_ns"]) / 1000,
    }
    for k in (
        "wall",
        "cpu",
        "process_cpu",
        "prepare",
        "onload",
        "write",
        "finish",
        "gpu_onload",
        "gpu_write",
        "gpu_span",
    ):
        values = [r[k + "_ns"] for r in rows]
        for p in (50, 95, 99):
            result[f"{k}_p{p}_us"] = pct(values, p) / 1000
    for k in (
        "plan_ns",
        "plan_wait_ns",
        "acquire_ns",
        "read_row_gather_ns",
        "read_row_release_ns",
        "route_ns", "native_route_batches", "local_submit_ns",
        "read_row_layers", "read_row_mapped_layers",
        "read_ds_map_prepare_ns", "read_ds_map_submit_ns", "read_ds_map_register_ns",
        "read_ds_map_hits", "read_ds_map_evictions", "read_ds_map_bytes",
        "read_ds_map_linear_batches", "read_ds_map_linear_blocks", "read_ds_map_split_rows",
        "read_pack_allocate_ns", "read_pack_cpu_ns", "read_pack_reuse_hits", "read_pack_reuse_misses",
        "read_row_window_wait_release_ns",
        "write_tail_batches",
        "write_tail_batch_rows",
    ):
        result[k + "_sum"] = sum(r.get(k, 0) for r in rows)
    return result


def chart(series, field, axis):
    width, height = 570, 285
    xmax = max(1, max(r[axis] for r in series))
    ymax = max(1, max(r[field] for r in series))
    labels = ["ds"] if axis == "local_pct" else ["hbm", "pinned", "local", "remote"]
    pieces = [f'<svg viewBox="0 0 {width} {height}" width="{width}"><text x="12" y="22">{field}</text>']
    for i in range(5):
        y = 238 - 46 * i
        pieces.append(
            f'<path stroke="#dddddd" d="M72 {y} H550"/><text x="68" y="{y + 4}" text-anchor="end">{ymax * i / 4:.3g}</text>'
        )
    xlist = sorted({r[axis] for r in series})

    def pos(x):
        return 80 + 450 * (x / xmax if axis == "local_pct" else xlist.index(x) / max(1, len(xlist) - 1))

    for x in xlist:
        pieces.append(f'<text x="{pos(x)}" y="256" text-anchor="middle">{x}</text>')
    pieces.append(f'<text x="290" y="278">{axis}</text>')
    for i, (name, color) in enumerate(
        zip(labels, ("#137576", "#4166b2", "#b26309", "#c12247"), strict=False)
    ):
        points = sorted(
            (pos(r[axis]), 238 - 184 * r[field] / ymax, r[field])
            for r in series
            if name == "ds" or r["mode"] == name
        )
        line = " ".join(f"{x},{y}" for x, y, _ in points)
        pieces.append(
            f'<text fill="{color}" x="{214 + 81 * i}" y="41">{name}</text>'
            f'<polyline fill="none" stroke-width="2" stroke="{color}" points="{line}"/>'
        )
        pieces.extend(
            f'<circle fill="{color}" cx="{x}" cy="{y}" r="4"><title>{val:.4g}</title></circle>'
            for x, y, val in points
        )
    return "".join(pieces) + "</svg>"


def audit(matrix, out, group):
    rows, missing, reference, identities = [], [], {}, set()
    for c in matrix:
        path = out / (c.key() + ".json")
        if not path.exists():
            missing.append(c.key())
            continue
        check(not path.with_suffix(".private").exists() and not path.with_suffix(".unchecked").exists(),
              "unresolved private recovery state or unchecked run")
        doc = json.loads(path.read_text())
        check(
            doc["group"] == group and all(len(doc["builds"][k]) == 40 for k in ("VLLM", "DS_B089", "ONLOAD")),
            "wrong campaign or missing build record",
        )
        r = metrics(doc, c)
        rows.append(r)
        identities.add(
            (
                doc["runtime_sha"],
                json.dumps(doc["builds"], sort_keys=True),
                doc["device"],
                doc["torch"],
                json.dumps(doc["budget"], sort_keys=True),
                json.dumps(doc["settings"], sort_keys=True),
            )
        )
        if c.mode != "hbm":
            k = (doc["trace"], c.hot_rows)
            counts = [s["misses_by_request"] for s in doc["samples"]]
            check(counts == reference.setdefault(k, counts), "different actual misses for matched inputs")
    check(not missing, f"missing {len(missing)} runs {missing}")
    check(len(identities) == 1, "changed runtime binary, GPU, budget or process settings")
    with (out / (group + ".csv")).open("w") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    if group in ("batch", "mixed", "mixed128", "holdout", "working", "long", "fixedhot", "knee"):
        axis = "local_pct" if group.startswith("mixed") else {"working": "context", "fixedhot": "topk"}.get(group, "batch")
        body = "".join(
            chart(rows, k, axis)
            for k in (
                "kv_steps_s",
                "wall_p50_us",
                "wall_p99_us",
                "gpu_onload_p99_us",
                "process_cpu_p50_us",
                "active_GBps",
            )
        )
        (out / (group + ".html")).write_text(
            '<!DOCTYPE html><meta charset="utf-8"><style>body{font:14px system-ui;'
            "margin:auto;max-width:1160px}svg{max-width:100%}</style><h1>HiSparseRuntime · "
            + html.escape(group)
            + "</h1><p>单层 KV 路径，128 步。吞吐含末次排空。active_GBps 为 READ 字节除以同步步骤总时间。"
            "GPU 事件跨度包含主机供给间隙。除本地占比外，横轴按实测档位等距排列。</p>" + body
        )
    print(json.dumps({"checked": len(rows), "group": group, "status": "verified"}))
