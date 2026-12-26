"""Recompute indexed READ bandwidth over matched B089 bursts, keeping concurrent spans separate."""

import argparse
import json
from pathlib import Path

from indexed_bandwidth import ROW, totals
from probe_pd import require


def summarize(result, reference):
    cfg = result["config"]
    samples = result["samples"]
    require(result["status"] == "pass" and len(samples) == cfg["windows"] > 0, "missing timed windows")
    key = ("requests", "rows", "pages", "pattern", "windows", "burst", "warmup", "traced")
    signature = (result["trace_sha256"], *(cfg[name] for name in key), result["client_settings"].get("PROFILE", 0))
    require(signature == reference.setdefault("trace", signature), "different logical traces or profile settings")
    processes = result.get("processes", 1)
    require(1 <= processes <= 8, "invalid process count")
    burst = processes * cfg["burst"]
    size = ROW * cfg["requests"] * cfg["rows"] * burst
    for sample in samples:
        native = sample["native"]
        require(sample["logical_bytes"] == size and 0 < native["bytes"] <= size
                and (cfg["pattern"] in ("hot", "mixed") or native["bytes"] == size), "altered byte counts")
        require(native["batches"] == len(sample["call_ns"]) and burst == len(sample["batch_ns"])
                and native["wrs"] == native["completed"] and native["wrs"] >= native["posts"] > 0
                and not native.get("binds") and not native.get("refreshes")
                and native.get("rpc_calls", 0) == (0 if cfg["mode"] == "client" else native["batches"]),
                "incomplete READ or unexpected RPC")
        writes = native.get("rpc_write_batches", 0)
        transport = cfg.get("transport", "read")
        require(0 <= writes <= native["batches"] and (not writes or cfg["mode"] == "worker")
                and (transport == "auto" or writes == (native["batches"] if transport == "write" else 0)),
                "transfer route changed")
        if "transport" in cfg:
            require(sum(native.get(f"rail_{i}_bytes", 0) for i in range(4)) == native["bytes"],
                    "missing per-rail evidence")
        intervals = {}
        for step, start, length in zip(sample["call_step"], sample["call_start_ns"], sample["call_ns"], strict=True):
            require(0 <= step < burst and 0 <= start < start + length <= sample["elapsed_ns"],
                    "invalid call boundaries")
            lo, hi = intervals.get(step, (start, start + length))
            intervals[step] = min(lo, start), max(hi, start + length)
        require(len(intervals) == burst and min(lo for lo, _ in intervals.values()) == 0
                and max(hi for _, hi in intervals.values()) == sample["elapsed_ns"]
                and all(sample["batch_ns"][step] == hi - lo for step, (lo, hi) in intervals.items()),
                "logical latency differs from the captured call windows")
        require(all(0 < x <= sample["elapsed_ns"] for x in sample["batch_ns"] + sample["call_ns"]),
                "invalid call or logical batch latency")
    computed = totals(samples)
    timing = {"series_ns", "series_GBps", "duty_cycle"}
    legacy = "cycle_windows" not in cfg and not timing.intersection(result)
    require(all(result.get(k) == v for k, v in computed.items() if not (legacy and k in timing)),
            "stored summary differs from measured windows")
    counts = computed["totals"]
    batches = cfg["windows"] * burst
    baseline = reference.setdefault("baseline", computed)
    return dict(config=cfg, series_GBps=computed.get("series_GBps"), duty_cycle=computed.get("duty_cycle"),
                payload_bytes=counts["bytes"], logical_batches=batches,
                cpu_ns_per_batch=computed["process_cpu_ns"] / batches,
                process_cpu_per_active_wall=computed["process_cpu_ns"] / computed["elapsed_ns"],
                processes=processes, common_windows=result.get("common_windows"),
                start_skew_ns=result.get("start_skew_ns"), client_settings=result["client_settings"], lifetime_peaks=result["lifetime_peaks"],
                GBps=computed["GBps"], logical_GBps=computed["logical_GBps"],
                logical_rate_ratio=computed["logical_GBps"] / baseline["logical_GBps"],
                batch_ns=computed["batch_ns"], call_ns=computed["call_ns"],
                p99_ratio=computed["batch_ns"]["p99"] / baseline["batch_ns"]["p99"],
                million_wrs_per_second=computed["million_wrs_per_second"],
                posts_per_parallel_dispatch=(counts.get("parallel_posts", 0) / counts["parallel_post_groups"]
                                             if counts.get("parallel_post_groups") else None),
                active_bytes_per_wr=counts["bytes"] / counts["wrs"],
                wrs_per_post=counts["wrs"] / counts["posts"],
                per_batch={k: counts.get(k, 0) / batches for k in
                           ("bytes", "wrs", "posts", "batches", "rpc_calls", "credit_stalls", "ready_reaps",
                            "selected_jetty_sum", "observed_jetty_sum", "effective_chain_sum", "multi_jetty_groups",
                            "parallel_post_groups", "parallel_posts", "parallel_overlap_groups",
                            "rpc_write_batches", "rpc_write_ns", "rpc_write_plan_ns", "rpc_write_spans")},
                summed_ns_per_wr={k: counts.get(k, 0) / counts["wrs"] for k in ("post_ns", "wait_ns", "read_ns")},
                logical_rails={k: v for k, v in counts.items() if k.startswith("rail_") and k.endswith("_bytes")},
                ports=computed["ports"], trace_overlap_batches=counts.get("trace_overlap_batches", 0))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+", type=Path)
    args = parser.parse_args()
    reference = {}
    reports = [summarize(json.loads(path.read_text()), reference) for path in args.runs]
    for i, report in enumerate(reports):
        print(json.dumps(dict(trial=i, **report), separators=(",", ":")))
