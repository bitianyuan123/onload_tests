"""Verify the source ledgers before comparing 128-step Runtime or SDK results."""

import argparse
import csv
import json
import re
import warnings
from hashlib import sha256
from pathlib import Path
from statistics import median

from bw20_linear import BATCHES, Shape, audit
from bw20_report import metrics, pct
from bw20_runtime import Case
from probe_pd import require


def phase(i):
    return (
        "cold"
        if i == 0
        else "new"
        if i % 64 == 0
        else "seal"
        if i % 64 == 63
        else "after_new"
        if i % 64 == 1
        else "append"
    )


def digest(value):
    return sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def unobserved(doc):
    cfg, info = doc["settings"], doc.get("info", {})
    flags = ("LANE_STATS", "PROFILE", "TRACE", "PLAN_TRACE", "QUEUE_STATS", "SCOPE", "POLL_STATS")
    keys = (
        *flags,
        *("DS_NATIVE_READ_" + s for s in flags),
        "DS_URMA_POLL_STATS",
        "DS_NATIVE_SEAL_PROFILE",
        "HISPARSE_BW23_DIAGNOSTIC",
        "HISPARSE_BW23_PROFILE",
        "HISPARSE_READ_PROFILE",
        "HISPARSE_WRITE_PROFILE",
        "DS_NATIVE_PD_PROFILE", "PD_PROFILE",
        "DS_NATIVE_READ_FLIGHT_EDGES",
        "FLIGHT_EDGES",
        "HISPARSE_READ_TIMELINE",
        "HISPARSE_SEAL_TIMING",
        "HISPARSE_GC_TRACE",
        "HISPARSE_PROFILE",
    )
    require(
        str(cfg.get("HISPARSE_INDEX_TIMING", "0")) == "0"
        and not any(int(cfg.get(k, 0)) for k in keys)
        and not doc.get("diag_seconds")
        and not doc.get("diag_io_only")
        and not doc.get("observed")
        and "pairs_digest" not in info
        and "post_drain" not in info,
        "diagnostics entered score",
    )

    def profiled(native):
        return any(native.get(k) for k in ("profile_batches", "trace_batches", "client_total_ns"))

    require(
        not profiled(info.get("native", {}))
        and not any(
            profiled(s.get("native", {})) or "mirror_plan_ns" in s or "transport_wrs" in s
            for s in doc["samples"]
        ),
        "profiled counters in score",
    )


def inspect_runtime(doc, score=False):
    c = Case(**doc["case"])
    rows = doc["samples"]
    metrics(doc, c)
    cfg, info = doc["settings"], doc["info"]
    stage = int(cfg.get("HISPARSE_BW23_DIAGNOSTIC", 0))
    detail = int(cfg.get("HISPARSE_BW23_PROFILE", 0)) == 1
    if score:
        unobserved(doc)
    counters = {}
    for layer in ("remote_tx", "local_tx"):
        for k, v in info.get(layer, {}).items():
            if type(v) is int:
                counters[k] = counters.get(k, 0) + v
    if c.mode in ("remote", "local", "mixed"):
        require(counters.get("seal_submitted", 0) == counters.get("seal_confirmed", 0), "incomplete seal")
        if stage == 2:
            require(
                not counters.get("write_tail_batches") and not counters.get("seal_submitted"),
                "unexpected write",
            )
        elif cfg.get("HISPARSE_TAIL_BOUNDARIES") == "1" and c.batch >= 4 and c.mode != "mixed":
            require(
                counters.get("write_tail_new_pages") == counters.get("write_tail_full_pages") == c.batch * 2
                and counters.get("write_tail_batch_rows") == c.batch * 128,
                "unbatched boundary",
            )
            if int(cfg.get("HISPARSE_ASYNC_SEAL_DEPTH", 0)):
                require(
                    counters.get("seal_confirmed", 0) + counters.get("seal_inline", 0) == c.batch * 2,
                    "missing private seal",
                )
            if (
                cfg.get("HISPARSE_TAIL_PINNED") == "1"
                and int(cfg.get("HISPARSE_TAIL_SLAB_PAGES", 0)) >= c.batch
            ):
                require(
                    counters.get("write_tail_pinned_rows", 0) == c.batch * 128,
                    "direct pinned tail not active",
                )
        if detail:
            require(
                "post_drain" in info and (stage == 2 or any("mirror_plan_ns" in r for r in rows)),
                "missing detailed mirror timing",
            )
    active = sum(t["wall_ns"] for t in rows)
    by_phase = {}
    for name in ("cold", "new", "seal", "after_new", "append", "all"):
        steps = [r for r in rows if name == "all" or phase(r["step"]) == name]
        record = {
            "n": len(steps),
            "wall_p50_us": median(r["wall_ns"] for r in steps) / 1e3,
            "wall_p99_us": pct([r["wall_ns"] for r in steps], 99) / 1e3,
            "misses": sum(r["misses"] for r in steps),
        }
        for key in sorted(set().union(*steps)):
            if key.endswith("_ns") or key in ("transport_wrs", "transport_bytes", "transport_posts"):
                record[key] = sum(r.get(key, 0) for r in steps)
        by_phase[name] = record
    return dict(
        mode=c.mode,
        batch=c.batch,
        context=c.context,
        topk=c.topk,
        local_pct=c.local_pct,
        pattern=c.pattern,
        export=c.export,
        overlap=c.overlap,
        commit_bind=c.commit_bind,
        trace=doc["trace"],
        diag=stage,
        detail=int(detail),
        misses=by_phase["all"]["misses"],
        wall_ns=active,
        drain_ns=doc["drain_ns"],
        retire_ns=info.get("retire_ns", 0),
        wall_p99_us=by_phase["all"]["wall_p99_us"],
        process_cpu_ns=by_phase["all"]["process_cpu_ns"],
        read_bytes=info.get("native", {}).get("bytes", 0),
        commit_batches=counters.get("seal_batch_calls", 0),
        pinned_writes=counters.get("write_tail_pinned_rows", 0),
        prefetch=counters.get("read_row_prefetch_calls", 0),
        deferred=info.get("routes", {}).get("local_deferred_batches", 0),
        mean_us=(active + doc["drain_ns"]) / 128000,
        throughput=c.batch * 128e9 / (active + doc["drain_ns"]),
    ), by_phase


def inspect_sdk(doc, score=False):
    shape = Shape(**doc["shape"])
    if score:
        unobserved(doc)
        require("session_peaks" in doc, "missing session peaks")
        require(
            shape.batch in BATCHES
            and shape.context in (16384, 131072)
            and 0 <= shape.seed < 2**32
            and 128 <= shape.windows <= 1024
            and shape.chunk in range(64, 8193, 64)
            and 1 <= doc["settings"].get("WAVE", 1) <= doc["settings"].get("CONCURRENCY", 1) <= 8,
            "invalid scored geometry",
        )
    row = audit(doc, shape)
    # Per-job timers can overlap. Only consecutive waves contribute to end-to-end elapsed time.
    elapsed = sum(t["ns"] for s in doc["samples"] for t in (s.get("waves") or s["calls"]))
    peaks = doc.get("session_peaks", {})
    peak = peaks.get("peak_inflight", peaks.get("peak_active_reads", 0))
    windows = []
    for i, sample in enumerate(doc["samples"]):
        units = sample.get("waves") or sample["calls"]
        windows.append(dict(
            step=i, calls=sample["calls"], waves=sample.get("waves", []),
            read_ns=sum(c["ns"] for c in units), release_ns=sum(c["release_ns"] for c in units),
            process_cpu_ns=sum(c["cpu_ns"] for c in units),
            release_cpu_ns=sum(c["release_cpu_ns"] for c in units)
            if all("release_cpu_ns" in c for c in units) else None,
            verify_ns=sum(c["verify_ns"] for c in sample["calls"]),
            sdk=sample["sdk"], native=sample["native"],
        ))
    stalled = min(row["wave"], row["calls_per_batch"]) > 1 and (peak < 2 or row["max_overlap"] < 2)
    if stalled:
        warnings.warn(
            f"b{shape.batch} chunk={shape.chunk} parallel READs requested but concurrent session "
            f"activity is unproven (session peak={peak}, max_overlap={row['max_overlap']})",
            RuntimeWarning,
        )
    row.update(
        wall_ns=elapsed,
        mean_us=elapsed / shape.windows / 1000,
        summed_call_ns=sum(c["ns"] for s in doc["samples"] for c in s["calls"]),
        peak_inflight=peaks.get("peak_inflight"),
        peak_active_reads=peaks.get("peak_active_reads"),
        async_calls=sum(s["sdk"].get("read_index_async_calls", 0) for s in doc["samples"]),
        async_retired=sum(s["sdk"].get("read_index_async_retired", 0) for s in doc["samples"]),
        overlap_unproven=int(stalled),
        pulls=sum(s["native"].get("sq_ring_pulls", 0) for s in doc["samples"]),
        pull_pieces=sum(s["native"].get("sq_ring_pull_pieces", 0) for s in doc["samples"]),
        **{key: sum(s["native"].get(key, 0) for s in doc["samples"]) for key in (
            "caller_sq_batches", "caller_sq_shared", "caller_sq_lanes", "caller_sq_fallbacks")},
        team_busy=sum(s["native"].get("issuer_team_busy", 0) for s in doc["samples"]),
        team_dedicated=sum(s["native"].get("issuer_team_dedicated", 0) for s in doc["samples"]),
        sq_ring_batches=sum(s["native"].get("sq_ring_batches", 0) for s in doc["samples"]),
        sq_ring_posts=sum(s["native"].get("sq_ring_posts", 0) for s in doc["samples"]),
        sq_ring_refills=sum(s["native"].get("sq_ring_refills", 0) for s in doc["samples"]),
    )
    return row, dict(windows=windows, index_before=doc.get("index_before"), index_after=doc.get("index_after"),
                     settings=doc["settings"], pid=doc["pid"], executor=doc.get("executor"),
                     builds=doc.get("builds", {}), profile_label=doc.get("profile_label"))


def provenance(doc):
    require(doc.get("observed") is False, "missing unobserved measurement marker")
    builds = doc.get("builds", {})
    names = ("DS_B089", "ONLOAD", "VLLM") if doc["schema"] == 20 else ("DS_B089", "ONLOAD")
    for name in names:
        require(
            re.fullmatch("[0-9a-f]{40}", builds.get(name, ""))
            and re.fullmatch("[0-9a-f]{64}", builds.get(name + "_diff", "")),
            f"missing build identity for {name}",
        )
    return digest((builds, doc.get("runtime_sha"), doc["settings"], doc.get("case", doc.get("shape"))))


def workload(doc, score):
    if doc["schema"] == 20:
        case = doc["case"].copy()
        if score:
            for field in ("export", "overlap", "commit_bind"):
                del case[field]
        return (
            case,
            doc["device"],
            doc["torch"],
            doc["budget"],
            [r["misses_by_request"] for r in doc["samples"]],
        )
    shape = doc["shape"].copy()
    if score:
        del shape["chunk"]
    return shape


def collect(paths, score):
    if score:
        require(
            len(paths) == len({p.resolve() for p in paths}) == 4, "need four distinct A1 B1 B2 A2 directories"
        )
    variants, arms, stops = [], {}, {}
    for leg, directory in enumerate(paths):
        require(
            not (list(directory.glob("*.unchecked")) + list(directory.glob("*.private"))), "unfinished state"
        )
        cases = {}
        for path in sorted(directory.glob("*.json")):
            doc = json.loads(path.read_text())
            if not isinstance(doc, dict) or doc.get("schema") not in (20, "bw20-linear-656"):
                continue
            runtime = doc["schema"] == 20
            row, detail = (inspect_runtime if runtime else inspect_sdk)(doc, score)
            fingerprint = digest((doc["schema"], doc["trace"], workload(doc, score)))
            label = ("runtime" if runtime else "sdk") + f"-b{row['batch']}-" + fingerprint[:16]
            key = (label, fingerprint)
            require(
                key not in cases,
                "duplicate workload in one leg, split arm variants into separate directories",
            )
            if score:
                arm = ("ABBA"[leg], key)
                signature = provenance(doc)
                require(arms.setdefault(arm, signature) == signature, "same-arm build or configuration drift")
                row["arm_sha256"] = signature
                if not runtime:
                    cfg = dict(doc["shape"])
                    del cfg["seed"]
                    row.update(
                        policy_sha256=digest((doc["builds"], doc["settings"], cfg)),
                        started_ns=doc["start"], stopped_ns=doc["stop"],
                        evidence_sha256=digest(doc),
                    )
                require(
                    stops.get(key, 0) < doc.get("start", 0) < doc.get("stop", 0),
                    "missing, overlapping or unordered ABBA legs",
                )
                stops[key] = doc["stop"]
            cases[key] = row, detail
        require(
            cases and (not variants or cases.keys() == variants[0].keys()), "incomplete or unmatched inputs"
        )
        variants.append(cases)
    if score:
        for key in variants[0]:
            if key[0].startswith("sdk-"):
                require(arms["A", key] != arms["B", key], "identical SDK configurations in both arms")
    return variants


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("paths", type=Path, nargs="+")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument(
        "--score", action="store_true", help="compare four independent unobserved A1 B1 B2 A2 directories"
    )
    a = p.parse_args()
    variants = collect(a.paths, a.score)
    a.out.mkdir(parents=True, exist_ok=False)
    with (a.out / "trials.csv").open("w") as f, (a.out / "phases.jsonl").open("w") as phases:
        fields = list(dict.fromkeys(k for cases in variants for row, _ in cases.values() for k in row))
        writer = csv.DictWriter(f, fieldnames=["leg", "case", *fields])
        writer.writeheader()
        for i, cases in enumerate(variants):
            for key, (row, detail) in cases.items():
                writer.writerow(dict(leg=i, case=key[0], **row))
                if "windows" in detail:
                    for window in detail["windows"]:
                        print(json.dumps(dict(leg=i, case=key[0], **window)), file=phases)
                elif detail:
                    print(json.dumps(dict(leg=i, case=key[0], phases=detail)), file=phases)
    if a.score:
        with (a.out / "abba.csv").open("w") as f:
            writer = csv.writer(f)
            writer.writerow(
                [
                    "case",
                    "metric",
                    "a1",
                    "b1",
                    "b2",
                    "a2",
                    "first_B_over_A",
                    "second_B_over_A",
                    "median_B_over_A",
                ]
            )
            for key in variants[0]:
                rows = [v[key][0] for v in variants]
                for field in (
                    "read_release_us",
                    "read_release_p99_us",
                    "read_release_cpu_us",
                    "read_release_GBps",
                    "release_cpu_us",
                    "mean_us",
                    "wall_p99_us",
                    "process_cpu_ns",
                    "drain_ns",
                    "retire_ns",
                    "p50_us",
                    "p99_us",
                    "cpu_us",
                    "call_GBps",
                    "series_GBps",
                    "throughput",
                ):
                    if any(r.get(field) is None for r in rows):
                        continue
                    x, y, z, w = [r[field] for r in rows]
                    if min(x, w) > 0:
                        writer.writerow([key[0], field, x, y, z, w, y / x, z / w, median((y / x, z / w))])
    print(len(variants), "matched legs of", len(variants[0]), "cases")


if __name__ == "__main__":
    main()
