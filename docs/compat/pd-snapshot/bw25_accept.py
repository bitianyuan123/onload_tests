"""Recompute matched Runtime decisions from raw 128-step ledgers, including all deferred work."""

import argparse
import json
from pathlib import Path
from statistics import median

from bw20_runtime import cases
from bw23_review import collect, digest, inspect_runtime, provenance
from probe_pd import require

LIMITS = dict(mean_us=0.95, wall_p99_us=1.05, cpu_total_ns=1.10)
INLINE = ("inline1", "inline2", "inline4")
BW30_FLAGS = {
    "runs": ("HISPARSE_DS_MAP_RUNS", 1),
    "mirror": ("HISPARSE_MIRROR_PLAN", 1),
    "alias": ("HISPARSE_PACK_ALIAS_REUSE", 1),
    "slices": ("DS_NATIVE_READ_INSTALL_SLICES", 1),
    "ordinal": ("DS_NATIVE_READ_WIDE_ORDINALS", 1),
    "overflow": ("DS_NATIVE_READ_BIND_OVERFLOW", 1),
    "scratch": ("DS_NATIVE_READ_SCRATCH_KIB", 512),
}
VARIANTS = ("pairs", *INLINE, *BW30_FLAGS, "write", "read", "local", "combined", "map", "purge", "receipt", "drain", "stream", "fusion")
ROUND = ("r1", "r2", "r3", "hold")


def activation(doc):
    cfg, info = doc["settings"], doc["info"]
    c = doc["case"]
    ds = c["mode"] in ("local", "remote", "mixed")
    counts = {}
    for name in ("sdk", "local_sdk"):
        for k, v in info.get(name, {}).items():
            counts[k] = counts.get(k, 0) + v
    tx = info.get("remote_tx", {})
    active = info.get("routes", {})
    native = info.get("native", {})
    n = counts.get("read_index_async_calls", 0)
    if c["mode"] in ("remote", "mixed"):
        for k in ("index_before", "index_after"):
            table = info[k]
            require(table["storage_bytes"] > 0 and table["chunks"] > 0, "missing page table")
            if cfg.get("DS_NATIVE_READ_COMPACT_CHUNKS") == "1":
                require(table["compact_chunks"] and table["two_run_chunks"] > 0, "compaction not active")
            if cfg.get("DS_NATIVE_READ_CLIENT_RANGES") == "1":
                require(table.get("client_ranges"), "missing Client interval support")
            if cfg.get("DS_NATIVE_READ_SPARSE_TAIL") == "1":
                require(table["sparse_tail"] and 0 <= table["tail_chunks"] <= table["chunks"]
                        and table["tail_entries"] >= table["tail_chunks"], "sparse index not available")
    require(n == counts.get("read_index_async_retired", 0), "lease not retired")
    require(
        sum(info["drain_stages"].values()) == doc["drain_ns"]
        and min(info["drain_stages"].values()) >= 0
        and info["drain_cpu_ns"] >= 0,
        "bad drain ledger",
    )
    require(not counts.get("seal_native_active"), "writer still active")
    if c["mode"] in ("local", "remote", "mixed") and cfg.get("HISPARSE_TAIL_BOUNDARIES") == "1":
        writes = [info.get(x, {}) for x in ("remote_tx", "local_tx")]
        if c["batch"] >= 16:
            require(
                sum(w.get("seal_confirmed", 0) + w.get("seal_inline", 0) for w in writes) == 2 * c["batch"],
                "unconfirmed closed page",
            )
    require(not int(cfg.get("DS_NATIVE_SEAL_PROFILE", 0)), "writer tracing entered score")
    require(
        not any(native.get(k) for k in ("read_rpc_calls", "rpc_write_batches", "physical_index_fallbacks")),
        "unexpected read control or fallback",
    )
    gaps = []
    single_rows = info.get("plan", {}).get("mirror_single_rows", 0)
    aliases = sum(info.get(k, {}).get("read_pack_alias_hits", 0) for k in ("routes", "local_tx", "remote_tx"))
    installed = info.get("remote_admit_counts", {}).get("history_batches", 0)
    if ds and cfg.get("DS_NATIVE_SEAL_PAIRS") == "1":
        if (counts.get("write_pair_keys", 0) != c["batch"] * 2
                or counts.get("write_pair_receipts", 0) != c["batch"] * 2
                or counts.get("write_pair_retry_keys", 0) or counts.get("write_receipt_set_keys", 0)):
            gaps.append("unconfirmed or inactive seal pairs")
    if ds and cfg.get("HISPARSE_MIRROR_PLAN") == "1" and not single_rows:
        gaps.append("no single-row mirror plan")
    if ds and cfg.get("HISPARSE_PACK_ALIAS_REUSE") == "1" and not aliases:
        gaps.append("no reused CUDA descriptor address")
    if c["mode"] in ("remote", "mixed") and cfg.get("DS_NATIVE_READ_INSTALL_SLICES") == "1":
        if not installed or installed != info["remote_requests"] * c["context"] // 4096:
            gaps.append("incomplete batched history installation")
    if (cfg.get("DS_NATIVE_READ_SPARSE_TAIL") == "1" and c["mode"] == "remote"
            and c.get("context") == 16384 and c["batch"] >= 64):
        after = info["index_after"]
        if after.get("dense_chunks") or not after.get("tail_chunks"):
            gaps.append("tail compression inactive after seal")
    if ds and c["batch"] >= 16 and int(cfg.get("DS_NATIVE_SEAL_WRITERS", 0)) > 1:
        if not counts.get("seal_native_keys") or not counts.get("seal_native_batches"):
            gaps.append("no native writes")
        elif not any(info.get(k, {}).get("seal_native_peak", 0) > 1 for k in ("sdk", "local_sdk")):
            gaps.append("no concurrent writes observed")
    if cfg.get("HISPARSE_RESIDENT_DIRECT") == "1" and c["mode"] == "local" and c["pattern"] != "seal":
        if not active.get("shm_rows") or active["shm_rows"] != active.get("local_direct_rows", 0):
            gaps.append("unproven direct pinned descriptors")
    if int(cfg.get("DS_NATIVE_READ_ASYNC_THREADS", 0)) and c["mode"] in ("remote", "mixed"):
        small = tx.get("read_row_small_windows", 0)
        single = tx.get("read_row_single_windows", 0)
        require(not small or (int(cfg.get("HISPARSE_INDEX_NATIVE_MIN_WINDOWS", 1)) > 1 and
                              0 < tx.get("read_row_small_pipeline", 0) <= small), "invalid short pipeline")
        require(not single or cfg.get("HISPARSE_INDEX_ADAPTIVE") == "1", "unexpected single window")
        if (not (n or single or small) or tx.get("read_row_prefetch_native", 0) != n
                or n + small != tx.get("read_row_prefetch_calls", 0)):
            gaps.append("inactive or partial native pipeline")
        if not counts.get("read_index_async_owner", 0) == n:
            gaps.append("not retired by originating reader")
    if int(cfg.get("DS_NATIVE_READ_RING_PULL", 0)) and c["mode"] in ("remote", "mixed"):
        if not native.get("sq_ring_pulls"):
            gaps.append("no extra SQ work pulled")
    if c["mode"] in ("remote", "mixed"):
        if cfg.get("HISPARSE_DS_MAP_RUNS") == "1" and not (
                tx.get("read_ds_map_run_hits") == tx.get("read_ds_map_run_batches", 0) > 0):
            gaps.append("no mapped run hits")
        lanes = int(cfg.get("DS_NATIVE_READ_CALLER_SQS", 0))
        submitted = native.get("caller_sq_batches", 0)
        if lanes and (not submitted or native.get("caller_sq_lanes") != lanes * submitted
                      or native.get("caller_sq_fallbacks") or native.get("issuer_team_busy")
                      or native.get("issuer_team_dedicated")):
            gaps.append("incomplete caller SQ path")
    if cfg.get("HISPARSE_DS_MAP_DIRECT") == "1" and c["mode"] in ("remote", "mixed"):
        if not tx.get("read_ds_map_direct_batches"):
            gaps.append("no direct registered window")
    if cfg.get("HISPARSE_DECODE_DATA_RECEIPT") == "1" and ds and c["batch"] >= 16:
        if counts.get("write_data_receipts") != c["batch"] * 2 or counts.get("write_receipt_set_keys"):
            gaps.append("data-only confirmation unproven")
    require(not any(info.get(k, {}).get("seal_failed_groups") for k in ("local_tx", "remote_tx")),
            "failed seal group")
    return dict(
        inactive=gaps, mirror_rows=single_rows, alias_hits=aliases, history_batches=installed,
        pipeline={k: v for k, v in tx.items() if k.startswith(("read_row_small", "read_row_single",
                  "read_row_early", "read_row_prefetch", "read_ds_map_direct", "read_ds_map_run", "read_ds_map_fallback"))},
        transport={k: v for k, v in native.items() if k.startswith(("issuer_team", "caller_sq_", "sq_ring", "peak_",
                   "credit_", "physical_index")) or k in ("wrs", "bytes", "completed", "posts", "bind_rpc_calls")},
        confirmation={k: v for k, v in counts.items() if k.startswith(("write_decode_batch", "write_data_receipt",
                      "write_intent_set", "write_receipt_set", "write_pair_", "seal_native_"))},
        ready_drains=sum(info.get(k, {}).get("seal_ready_drain_groups", 0) for k in ("local_tx", "remote_tx")),
        jobs=n,
        index_before=info.get("index_before"),
        index_after=info.get("index_after"),
        seal_peak=max(info.get(k, {}).get("seal_native_peak", 0) for k in ("sdk", "local_sdk")),
        writes=counts.get("seal_native_keys", 0),
        direct=active.get("local_direct_rows", 0),
        pulls=native.get("sq_ring_pulls", 0),
        owner=counts.get("read_index_async_owner", 0),
        deferred=counts.get("read_index_async_deferred", 0),
        purge=info.get("purge", {}).get("pd_offline_tickets", 0),
    )


def summarize(doc):
    provenance(doc)
    row, phases = inspect_runtime(doc, True)
    evidence = activation(doc)
    cpu = row["process_cpu_ns"] + doc["info"]["drain_cpu_ns"]
    replay_cpu = doc["info"]["replay_cpu_ns"]
    require(replay_cpu >= cpu, "process CPU ledger inconsistent")
    identity = digest(
        [doc["builds"], doc["settings"], doc["cpu_placement"], doc["runtime_sha"], doc["budget"]]
    )
    return dict(
        **row,
        last_step_plus_drain_ns=doc["samples"][-1]["wall_ns"] + row["drain_ns"],
        **{k: doc["info"].get("native", {}).get(k, 0)
           for k in ("wrs", "posts", "completed", "binds", "refreshes", "bind_rpc_calls",
                     "read_rpc_calls", "rpc_calls", "trim_rpc_calls", "drop_rpc_calls")},
        acquire_total_ns=sum(x.get("acquire_ns", 0) for x in doc["samples"]),
        onload_total_ns=sum(x["onload_ns"] for x in doc["samples"]),
        write_total_ns=sum(x["write_ns"] for x in doc["samples"]),
        admission_ns=sum(doc["info"].get(k + "_admit_ns", 0) for k in ("local", "remote")),
        outliers=[{k: v for k, v in x.items() if k in ("step", "wall_ns", "process_cpu_ns",
                  "cpu_ns", "gpu_span_ns", "gpu_write_ns", "onload_ns", "write_ns", "acquire_ns", "read_row_gather_ns", "route_ns")}
                  for x in sorted(doc["samples"], key=lambda x: -x["wall_ns"])[:6]],
        seal_step_ns=[doc["samples"][i]["wall_ns"] for i in (63, 127)],
        cpu_total_ns=cpu,
        replay_cpu_ns=replay_cpu,
        gap_cpu_ns=replay_cpu - cpu,
        gap_ns=doc["replay_ns"] - row["wall_ns"] - doc["drain_ns"],
        replay_ns=doc["replay_ns"],
        phases=phases,
        drain=doc["info"]["drain_stages"],
        lifetime_ns=doc["stop"] - doc["start"],
        start=doc["start"],
        stop=doc["stop"],
        policy=identity,
        evidence=evidence,
        sha=digest(doc),
    )


def round_report(out, group, index, variant, label):
    require(label in (*ROUND, "extra"), "unknown Runtime round")
    seed = {"hold": 3037, "extra": 4109}.get(label, 2027)
    paths = [out / label / str(i) for i in range(4)]
    collect(paths, True)
    order = "BAAB" if label == "r2" else "ABBA"
    rows, ids = [], {}
    baseline = None
    expected = cases(group, seed=seed)
    require(0 <= index < len(expected), "unknown case")
    for kind, path in zip(order, paths):
        items = list(path.glob("*.json"))
        require(len(items) == 1, "expected one Runtime workload")
        doc = json.loads(items[0].read_text())
        c = dict(vars(expected[index]), local_mib=doc["budget"]["local_mib"])
        require(doc["group"] == group and doc["case"] == c, "unexpected workload, verification or seed")
        cfg = doc["settings"]
        require(variant in VARIANTS, "unsupported variant")
        factor = {"pairs": "DS_NATIVE_SEAL_PAIRS", "runs": "HISPARSE_DS_MAP_RUNS",
                  **dict.fromkeys(INLINE, "DS_NATIVE_READ_CALLER_SQS")}.get(variant)
        if factor:
            other = digest([doc["builds"], doc["runtime_sha"], doc["budget"], doc["cpu_placement"],
                            {k: v for k, v in cfg.items() if k != factor}])
            baseline = baseline or other
            require(other == baseline, "single-factor comparison changed other controls")
        if variant in BW30_FLAGS:
            for name, (key, value) in BW30_FLAGS.items():
                require(int(cfg.get(key, 0)) == (value if kind == "B" and name == variant else 0),
                        "unexpected BW30 switch " + key)
        write = variant == "pairs" or (kind == "B" and variant in ("write", "combined"))
        require(int(cfg.get("DS_NATIVE_SEAL_PAIRS", 0)) == int(kind == "B" and variant == "pairs"),
                "seal pairs require native writers in both arms")
        local = kind == "B" and variant in ("local", "combined")
        read = variant in INLINE or (kind == "B" and variant in ("read", "combined", "stream", "fusion"))
        if variant in INLINE:
            require(int(cfg.get("DS_NATIVE_READ_CALLER_SQS", 0)) == (int(variant[-1]) if kind == "B" else 0),
                    "caller SQ comparison requires stream as control")
        for name, flag in (("receipt", "HISPARSE_DECODE_DATA_RECEIPT"),
                           ("drain", "HISPARSE_SEAL_READY_DRAIN"), ("map", "HISPARSE_DS_MAP_DIRECT")):
            if kind != "B" or variant != "fusion":
                require(int(cfg.get(flag, 0)) == int(kind == "B" and variant == name),
                        "unexpected " + flag)
        if variant == "purge":
            require((int(cfg["DS_NATIVE_READ_PURGE_BATCH"]) > 1) == (kind == "B"), "purge order")
        require(
            (int(cfg["DS_NATIVE_SEAL_WRITERS"]) > 0) == write
            and int(cfg["HISPARSE_RESIDENT_DIRECT"]) == int(local)
            and (int(cfg["DS_NATIVE_READ_ASYNC_THREADS"]) > 0) == read,
            "unexpected profile or order",
        )
        result = summarize(doc)
        require(ids.setdefault(kind, result["policy"]) == result["policy"], "arm drift")
        if kind == "B":
            ev = result["evidence"]
            if variant == "drain" and not ev["ready_drains"]:
                ev["inactive"].append("no ready seal groups drained")
            if variant == "purge" and not ev["purge"]:
                ev["inactive"].append("no purge observed")
            if variant in ("stream", *INLINE) and not ev["jobs"]:
                ev["inactive"].append("no native READ jobs in target")
        rows.append(result)
    require(ids["A"] != ids["B"], "identical profiles")
    require(variant != "local" or rows[0]["mode"] == "local", "wrong local experiment")
    require(variant not in ("slices", "ordinal", "overflow", "scratch", "runs", *INLINE) or
            (rows[0]["mode"] in ("remote", "mixed") and all(r["wrs"] > 0 for r in rows)),
            "requires real remote READs")
    require(variant not in ("stream", "fusion", "map", "purge", "read") or rows[0]["mode"] in ("remote", "mixed"), "wrong read experiment")
    require(rows[0]["mode"] in ("local", "remote", "mixed"), "no DS work in either arm")
    a, b, c, d = rows if order == "ABBA" else [rows[i] for i in (1, 0, 3, 2)]
    ratios = {
        k: median((b[k] / a[k], c[k] / d[k]))
        for k in (*LIMITS, "replay_ns", "replay_cpu_ns", "lifetime_ns", "last_step_plus_drain_ns")
    }
    return dict(
        order=order,
        seed=seed,
        runs=rows,
        policy=ids,
        ratios=ratios,
        active=not any(r["evidence"]["inactive"] for r in rows),
    )


def decision(rounds):
    require(
        len(rounds) == 4
        and [r["order"] for r in rounds] == ["ABBA", "BAAB", "ABBA", "ABBA"]
        and all(r["policy"] == rounds[0]["policy"] for r in rounds)
        and [r["seed"] for r in rounds] == [2027, 2027, 2027, 3037],
        "missing round or policy drift",
    )
    starts = [(x["start"], x["stop"]) for r in rounds for x in r.get("runs", [])]
    require(all(a < b for (_, a), (b, _) in zip(starts, starts[1:])), "reused or overlapping round")
    train = {k: median(r["ratios"][k] for r in rounds[:3]) for k in LIMITS}
    hold = rounds[-1]["ratios"]
    eligible = all(r["active"] for r in rounds) and all(
        max(train[k], hold[k]) <= v for k, v in LIMITS.items()
    )
    return dict(status="verified", retain=eligible, train=train, hold=hold, limits=LIMITS, rounds=rounds)


def matrix(root, groups):
    require(len(groups) == len(set(groups)), "duplicate matrix group")
    rows, identities = [], set()
    for g in groups:
        case_set = cases(g, seed=3037)
        folder = root / g
        files = list(folder.glob("*.json"))
        require(
            len(files) == len(case_set)
            and not list(folder.glob("*.private"))
            and not list(folder.glob("*.unchecked")),
            f"{g} incomplete or extra",
        )
        by_key = {}
        for path in files:
            doc = json.loads(path.read_text())
            key = digest(dict(doc["case"], local_mib=0))
            require(key not in by_key and doc["group"] == g, "duplicate or mislabelled case")
            by_key[key] = doc
        misses = {}
        for c in case_set:
            d = by_key[digest(vars(c))]
            if c.mode != "hbm":
                m = digest([s["misses_by_request"] for s in d["samples"]])
                require(misses.setdefault((d["trace"], c.hot_rows), m) == m, "different misses")
            row = summarize(d)
            identities.add(row["policy"])
            rows.append(row)
    require(len(identities) == 1, "changed final configuration")
    intervals = sorted((row["start"], row["stop"]) for row in rows)
    require(all(a < b for (_, a), (b, _) in zip(intervals, intervals[1:])), "overlapping final runs")
    core = {"smoke", "batch", "mixed", "pressure", "boundary"}
    return dict(
        status="verified",
        groups=groups,
        count=len(rows),
        rows=rows,
        missing_core=sorted(core - set(groups)),
        inactive=sum(bool(row["evidence"]["inactive"]) for row in rows),
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    cmd = p.add_subparsers(dest="cmd", required=True)
    m = cmd.add_parser("matrix")
    m.add_argument("root", type=Path)
    m.add_argument("groups", nargs="+")
    for name in ("pair", "final"):
        q = cmd.add_parser(name)
        q.add_argument("root", type=Path)
        q.add_argument("group")
        q.add_argument("id", type=int)
        q.add_argument("variant", choices=VARIANTS)
        if name == "pair":
            q.add_argument("round", choices=(*ROUND, "extra"))
    a = p.parse_args()
    if a.cmd == "matrix":
        output = matrix(a.root, a.groups)
    else:
        reports = [
            round_report(a.root, a.group, a.id, a.variant, r)
            for r in (ROUND if a.cmd == "final" else [a.round])
        ]
        output = decision(reports) if a.cmd == "final" else dict(status="screen", **reports[0])
    print(json.dumps(output, allow_nan=False))
