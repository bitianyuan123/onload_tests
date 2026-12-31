"""Audit a batch-size comparison without attributing overlapping CPU, CUDA and I/O time twice."""

import argparse
import json
from pathlib import Path
from bisect import bisect_right

from bw23_review import phase, digest, inspect_runtime
from bw23_system import check
from bw25_system import read, write

STAGES = ("prepare", "onload", "write", "finish")


def enabled(cfg, key):
    return int(cfg.get(key, 0)) == 1


def cpu_view(row):
    wall = row["wall_ns"]
    check(wall > 0 and min(row["cpu_ns"], row["process_cpu_ns"], row["misses"]) >= 0, "invalid_cpu_totals")
    return dict(
        caller_cores=row["cpu_ns"] / wall,
        process_cores=row["process_cpu_ns"] / wall,
        caller_nonrunning_ns=wall - row["cpu_ns"],
        process_ns_per_missing_row=row["process_cpu_ns"] / row["misses"] if row["misses"] else None,
    )


def summarize(rows, width):
    check(rows, "empty_run")
    total = {
        k: sum(r.get(k, 0) for r in rows) for k in set().union(*rows) if k.endswith("_ns") or k == "misses"
    }
    result = dict(
        count=len(rows),
        **cpu_view(total),
        mean_wall_ms=total["wall_ns"] / len(rows) / 1e6,
        mean_read_ms=total["onload_ns"] / len(rows) / 1e6,
        mean_event_ms=total["gpu_onload_ns"] / len(rows) / 1e6,
        useful_read_GBs=total["misses"] * width / total["onload_ns"] if total["onload_ns"] else None,
        missing_rows=total["misses"],
    )
    if "onload_thread_cpu_ns" in total:
        for key, clock in (("thread", "cpu_ns"), ("process", "process_cpu_ns")):
            for r in rows:
                check(
                    sum(r[s + "_" + key + "_cpu_ns"] for s in STAGES) == r[clock], "incorrect_segment_cpu_sum"
                )
        result["stages"] = {
            s: dict(
                mean_ns=total[s + "_ns"] / len(rows),
                thread_ns=total[s + "_thread_cpu_ns"] / len(rows),
                process_ns=total[s + "_process_cpu_ns"] / len(rows),
            )
            for s in STAGES
        }
    return result


def timeline(t, expected, width):
    check(t and not t["pending_pages"] and not t["dropped"], "lost_write_events")
    groups = sorted(t["groups"], key=lambda g: g["group"])
    check(
        [g["group"] for g in groups] == list(range(1, len(groups) + 1))
        and sum(g["pages"] for g in groups) == expected,
        "missing_write_group",
    )
    workers, records = {}, []
    base = min(g["submitted_ns"] for g in groups)
    for g in groups:
        a, b, c, d, e, f = [
            g[k + "_ns"]
            for k in ("submitted", "worker_start", "worker_end", "result_start", "result_end", "installed")
        ]
        check(
            a <= b <= c <= e <= f
            and a <= d <= e
            and g["pages"] > 0
            and g["bytes"] == g["pages"] * 64 * width,
            "invalid_write_clock_or_bytes",
        )
        sdk = {}
        if "sdk" in g:
            s = g["sdk"]
            phases = ("begin", "hashed", "encoded", "intents", "data", "verified", "done")
            clocks = [b, *(s[name] for name in phases), c]
            check(clocks == sorted(clocks) and 0 <= s["pairs"] <= g["pages"]
                  and (s["paired"] or not s["pairs"])
                  and min(s["data_service_ns"], s["receipt_service_ns"]) >= 0, "bad SDK seal timeline")
            names = ("hash", "encode", "intents", "pairs" if s["paired"] else "data", "verify", "receipts")
            sdk = dict(zip(names, (s[y] - s[x] for x, y in zip(phases, phases[1:]))))
            sdk.update(first_created=s["pairs"], data_service_ns=s["data_service_ns"],
                       receipt_service_ns=s["receipt_service_ns"], start_offset_ns=s["begin"] - base)
        records.append(
            dict(
                sdk=sdk,
                group=g["group"],
                pages=g["pages"],
                worker=workers.setdefault(g["worker_tid"], len(workers)),
                reason=g["reason"],
                submit_offset_ns=a - base,
                prepare_ns=g["prepare_end_ns"] - g["prepare_start_ns"] if "prepare_start_ns" in g else None,
                pending_before=g.get("pending_before"),
                queue_ns=b - a,
                service_ns=c - b,
                worker_cpu_ns=g["worker_cpu_ns"],
                result_wait_ns=e - d,
                result_cpu_ns=g["result_cpu_ns"],
                ready_to_install_ns=f - c,
                install_ns=f - e,
                install_cpu_ns=g["install_cpu_ns"],
            )
        )
    waits = []
    for x in t["waits"]:
        check(x["end_ns"] >= x["start_ns"] and x["cpu_ns"] >= 0, "invalid_writer_wait")
        waits.append(
            dict(
                reason=x["reason"],
                wall_ns=x["end_ns"] - x["start_ns"],
                cpu_ns=x["cpu_ns"],
                pending=x["pending_pages"],
            )
        )
    return dict(
        groups=records,
        waits=waits,
        elapsed_ns=max(g["installed_ns"] for g in groups) - base,
        service_sum_ns=sum(r["service_ns"] for r in records),
    )


def windows(t, steps):
    check(
        t and t["clock"] == "perf_counter_ns" and not t["dropped"] and len(t["records"]) == t["seen"] > 0,
        "lost_or_missing_read_windows",
    )
    starts = [x["step_start_mono"] for x in steps]
    result, seen = {}, set()
    for r in t["records"]:
        check(r["window"] not in seen and r["rows"] > 0, "invalid_window_id")
        seen.add(r["window"])
        i = bisect_right(starts, r["issue_start_ns"]) - 1
        check(
            i >= 0
            and r["issue_start_ns"]
            <= r["issue_end_ns"]
            <= r["result_start_ns"]
            <= r["result_end_ns"]
            <= r["submit_start_ns"]
            <= r["submit_end_ns"]
            <= r["close_start_ns"]
            <= r["close_end_ns"]
            <= starts[i] + steps[i]["wall_ns"],
            "invalid_read_window_clock",
        )
        check(
            r["issue_start_ns"] <= r["reader_start_ns"] <= r["reader_end_ns"] <= r["result_end_ns"],
            "invalid_reader_clock",
        )
        record = result.setdefault(
            i + 1,
            dict(
                windows=0,
                rows=0,
                events=0,
                event_wait_ns=0,
                lease_ns=0,
                queue_ns=0,
                reader_ns=0,
                future_ns=0,
                active=[],
                submissions=[],
                first_close_ns=r["close_start_ns"],
                native_windows=0,
                native_cpu_ns=0,
                native_cpu_samples=0,
            ),
        )
        record["windows"] += 1
        record["submissions"].append(r["submit_end_ns"])
        record["first_close_ns"] = min(record["first_close_ns"], r["close_start_ns"])
        record["native_windows"] += int(r.get("native", False))
        if "reader_cpu_ns" in r:
            record["native_cpu_ns"] += r["reader_cpu_ns"]
            record["native_cpu_samples"] += 1
        record["rows"] += r["rows"]
        record["queue_ns"] += r["reader_start_ns"] - r["issue_start_ns"]
        record["reader_ns"] += r["reader_end_ns"] - r["reader_start_ns"]
        record["future_ns"] += r["result_end_ns"] - r["result_start_ns"]
        if "event_start_ns" in r:
            check(
                r["close_start_ns"] <= r["event_start_ns"] <= r["event_end_ns"] <= r["close_end_ns"],
                "bad_event_clock",
            )
            record["event_wait_ns"] += r["event_end_ns"] - r["event_start_ns"]
            record["events"] += r["events"]
        check(
            r["close_start_ns"] <= r["lease_start_ns"] <= r["lease_end_ns"] <= r["close_end_ns"],
            "bad_lease_clock",
        )
        record["lease_ns"] += r["lease_end_ns"] - r["lease_start_ns"]
        record["active"].extend(((r["reader_start_ns"], 1), (r["reader_end_ns"], -1)))
    for step, row in result.items():
        before = row.pop("first_close_ns")
        row["submissions_before_first_close"] = sum(x <= before for x in row.pop("submissions"))
        if not row["native_cpu_samples"]:
            row["native_cpu_ns"] = None
        busy = peak = concurrent = 0
        prev = starts[step - 1]
        for stamp, delta in sorted(row.pop("active")):
            if concurrent:
                busy += stamp - prev
            concurrent += delta
            peak = max(peak, concurrent)
            prev = stamp
        check(
            busy > 0 and not concurrent and row["rows"] <= steps[step - 1]["misses"], "incorrect_window_total"
        )
        row.update(reader_union_ns=busy, peak_readers=peak, mean_readers_while_active=row["reader_ns"] / busy)
        if not row["events"]:
            row["event_wait_ns"] = None
    return result


def analyze(doc):
    row, _ = inspect_runtime(doc)
    steps, info, cfg = doc["samples"], doc["info"], doc["settings"]
    ordinary = [s for s in steps if phase(s["step"]) == "append"]
    check(len(ordinary) == 122, "missing_ordinary_steps")
    width = doc["case"]["row_bytes"]
    mode, stage = row["mode"], row["diag"]
    ds = mode in ("local", "remote", "mixed")
    expected = row["batch"] * 2
    if stage == 3:
        check(
            mode in ("remote", "local")
            and info["before_close_pages"] == {"queued": expected, "flushed": 0}
            and info["private_cache"]
            == dict(pages=expected, flushed=expected, peak_payload_bytes=expected * 64 * width),
            "bad_local_barrier",
        )
    result = dict(
        shape=doc["case"],
        diag=stage,
        trace=row["trace"],
        sha=digest(doc),
        miss_hash=digest([s["misses_by_request"] for s in steps]),
        ordinary=summarize(ordinary, width),
        step64=summarize([steps[63]], width),
        step128=summarize([steps[-1]], width),
        close=info["drain_stages"],
        close_cpu_ns=info["drain_cpu_ns"],
        all_ms=(row["wall_ns"] + row["drain_ns"]) / 1e6,
        final_wait_ms=row["drain_ns"] / 1e6,
    )
    if enabled(cfg, "HISPARSE_READ_TIMELINE") and mode == "remote":
        result["windows"] = windows(info.get("read_timeline"), steps)
        if (
            doc.get("group") in ("pressure", "equalrows")
            and row["batch"] >= 64
            and doc["case"]["pattern"] in ("scatter", "reuse50", "reuse75")
        ):
            check(
                all(result["windows"].get(i, {}).get("rows") == s["misses"] for i, s in enumerate(steps, 1)),
                "missing_profiled_rows",
            )
    if row["detail"]:
        check("stages" in result["ordinary"], "missing_stage_cpu")
    if ds and enabled(cfg, "HISPARSE_SEAL_TIMING") and stage != 2:
        raw = info.get("seal_timeline")
        result["writes"] = timeline(raw, expected, width)
        starts = [s["step_start_mono"] for s in steps]

        def when(stamp):
            i = bisect_right(starts, stamp) - 1
            check(i >= 0, "write_before_decode")
            return i + 1 if stamp < starts[i] + steps[i]["wall_ns"] else ("close" if i == 127 else "between")

        by_id = {g["group"]: g for g in raw["groups"]}
        for x in result["writes"]["groups"]:
            g = by_id[x["group"]]
            x.update(
                submitted_at=when(g["submitted_ns"]),
                completed_at=when(g["worker_end_ns"]),
                installed_at=when(g["installed_ns"]),
            )
        for item, sample in zip(result["writes"]["waits"], raw["waits"], strict=True):
            item["start_at"] = when(sample["start_ns"])
    post = info.get("post_drain", {})
    if "seal_notifications" in info:
        result["seal_notifications"] = info["seal_notifications"]
    if ds and str(cfg.get("HISPARSE_INDEX_TIMING", 0)) != "0" and stage != 2:
        check(
            post.get("meta_install_page_calls", 0) >= expected
            and not post.get("meta_indexes_changed")
            and not any(v for k, v in post.items() if k.startswith("meta_") and k.endswith("_failures")),
            "missing_or_changed_index",
        )
    if ds and enabled(cfg, "HISPARSE_READ_PROFILE"):
        check(
            any(k.startswith("read_stage_") and k.endswith("_calls") and v for k, v in post.items()),
            "missing_read_stages",
        )
    if ds and enabled(cfg, "HISPARSE_WRITE_PROFILE") and stage != 2:
        check(post.get("write_stage_tail_plan_calls", 0) > 0 and post.get("write_stage_tail_wait_calls", 0) > 0,
              "missing_tail_write_trace")
        if enabled(cfg, "HISPARSE_SEAL_TIMING") and row["batch"] >= 16 and stage != 3:
            groups = result["writes"]["groups"]
            check(all(g["sdk"] for g in groups if g["pages"] > 1), "missing_group_service_times")
            if enabled(cfg, "DS_NATIVE_SEAL_PAIRS"):
                check(sum(g["sdk"].get("first_created", 0) for g in groups) == expected,
                      "incomplete_native_receipt_creation")
    result["post"] = {
        k: v
        for k, v in post.items()
        if k.startswith(
            (
                "meta_",
                "mirror_index_", "read_row_gpu_", "far_read_index_lane_", "here_read_index_lane_",
                "read_stage_",
                "seal_",
                "write_tail_", "write_stage_",
                "transport_",
                "read_row_prefetch_",
                "far_write_",
                "here_write_",
            )
        )
    }
    names = sorted(
        {
            k
            for s in steps
            for k in s
            if (k.endswith("_ns") and k != "step_start_mono")
            or k in ("step", "misses")
            or k.startswith(("meta_", "read_stage_", "seal_", "mirror_index_", "read_row_gpu_"))
        }
    )
    result["curve"] = dict(columns=names, values=[[s.get(k) for k in names] for s in steps])
    return result


def equal_work(docs):
    from bw23_review import unobserved

    expected = {64: "scatter", 128: "reuse50", 256: "reuse75"}
    check(len(docs) == 3 and {d["case"]["batch"] for d in docs} == set(expected), "need_three_batch_sizes")
    common = set()
    for d in docs:
        unobserved(d)
        c = d["case"]
        b = c["batch"]
        check(
            c["mode"] in ("remote", "local", "pinned")
            and c["pattern"] == expected[b]
            and c["row_bytes"] == 656
            and c["topk"] == c["hot_rows"] == 1024
            and c["context"] == 16384
            and not c["cache_pages"]
            and not c["verify_rows"],
            "wrong_fixed_shape",
        )
        common.add(
            digest(
                [
                    {k: v for k, v in c.items() if k not in ("batch", "pattern")},
                    *(
                        d[k]
                        for k in (
                            "settings",
                            "cpu_placement",
                            "builds",
                            "budget",
                            "runtime_sha",
                            "source_sha",
                            "device",
                        )
                    ),
                ]
            )
        )
        check(
            len(d["samples"]) == 128
            and all(
                r["misses_by_request"] == [65536 // b if i else 1024] * b for i, r in enumerate(d["samples"])
            ),
            "actual_missing_rows_differ",
        )
        if c["mode"] == "remote":
            check(
                d["info"]["native"]["bytes"] == (b * 1024 + 127 * 65536) * 656,
                "unexpected_read_amplification",
            )
    check(len(common) == 1, "fixed_work_configuration_changed")
    return {"steady_rows": 65536, "steady_bytes": 65536 * 656, "batches": sorted(expected)}


def experiment(docs, require_modes=False):
    reports = [analyze(d) for d in docs]
    populations, settings = {}, set()
    for doc, r in zip(docs, reports, strict=True):
        key = digest(
            [
                doc["case"],
                doc["builds"],
                doc["runtime_sha"],
                doc["cpu_placement"],
                doc["budget"],
                {k: v for k, v in doc["settings"].items() if k != "HISPARSE_BW23_DIAGNOSTIC"},
            ]
        )
        settings.add(key)
        k = (r["trace"], r["shape"]["hot_rows"])
        if r["shape"]["mode"] != "hbm":
            check(populations.setdefault(k, r["miss_hash"]) == r["miss_hash"], "different_missing_rows")
    check(len(set(r["sha"] for r in reports)) == len(reports), "duplicate_trial")
    if require_modes:
        check(
            len(reports) == 4
            and len(settings) == 1
            and {r["diag"] for r in reports} == {0, 1, 2, 3}
            and all(d["case"]["mode"] in ("local", "remote") and not d.get("observed") for d in docs),
            "unpaired_diagnostic_modes",
        )
    return dict(schema="bw27-evidence-v1", reports=reports)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, required=True)
    group = p.add_mutually_exclusive_group()
    group.add_argument("--require-modes", action="store_true")
    group.add_argument("--equal-rows", action="store_true")
    p.add_argument("paths", type=Path, nargs="+")
    a = p.parse_args()
    docs = [read(x) for x in a.paths]
    result = experiment(docs, a.require_modes)
    if a.equal_rows:
        result["equal_work"] = equal_work(docs)
    write(a.out, result)
    for r in result["reports"]:
        x = r["ordinary"]
        print(
            r["shape"]["mode"],
            r["shape"]["batch"],
            r["diag"],
            json.dumps({k: v for k, v in x.items() if k != "stages"}),
        )


if __name__ == "__main__":
    main()
