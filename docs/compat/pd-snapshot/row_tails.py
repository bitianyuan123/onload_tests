"""Offline, same-step attribution of C4 row-lease tails. No extra clocks on the measured path."""
from statistics import fmean

from compare_extents import quantiles
from probe_pd import require


def validate_trace(data, enabled, serial):
    def value(key):
        return data.get(key, 0)

    if not enabled:
        require(not any(v for k, v in data.items() if k.startswith("trace_")), "instrumented issuer in timing run")
        return
    posts = value("posts")
    require(value("trace_batches") == value("batches") > 0 and value("trace_chains") == posts > 0,
            "incomplete issuer trace, check A Worker / direct client and protocol")
    require(value("trace_wait_ready") + value("trace_wait_pending") == posts, "missing wait observation")
    require(value("trace_pending_ns") + value("trace_notify_to_return_ns") == value("wait_ns"),
            "wait accounting mismatch")
    require(value("trace_windows") <= min(posts, 16 * value("trace_batches"))
            and value("trace_overlap_batches") <= min(value("trace_windows"), value("trace_batches"))
            and bool(value("trace_overlap_batches")) == bool(value("trace_overlap_ns")),
            "invalid overlap evidence")
    require(not serial or not value("trace_overlap_batches"), "overlap on serial control")


def check_events(data, events, metrics, large=False):
    wrs = data["wrs"]
    blocks = data.get("trace_event_blocks", 0)
    entries = data.get("trace_event_entries", 0)
    routes = data.get("trace_event_routes", 0)
    detail = (f"requested DS_NATIVE_READ_EVENTS={events}, observed WR={wrs}, "
              f"blocks={blocks}, routes={routes}, TBB entries={entries}")
    require(data.get("trace_wr_metric_samples", 0) == metrics * wrs, "wrong per-WR metric sampling")
    require(0 <= entries <= wrs and (events in (2, 3) or entries == wrs), f"wrong TBB event entry count: {detail}")
    groups = data.get("completion_groups", 0)
    require(blocks == (groups if events else 0), f"wrong event block count: {detail}, completion groups={groups}")
    require(0 <= routes <= blocks and (events == 3 or not routes), f"wrong event route count: {detail}")
    if events == 3:
        require((entries == wrs if not routes else entries <= wrs - 2 * routes),
                f"route/TBB counts disagree: {detail}")
    if large and events and wrs > data["posts"]:
        require(blocks and (events != 2 or entries < wrs) and (events != 3 or routes),
                f"no grouped or direct event evidence on large batch: {detail}")


def check_event_mode(data, requested, mode):
    observed = {k: v for k, v in data.items() if k.startswith("event_mode_") and v}
    issuer = "A Worker" if mode == "worker" else "direct D Client"
    require(observed == {f"event_mode_{requested}_batches": 1},
            f"DS_NATIVE_READ_EVENTS={requested} requested by D, {issuer} reported {observed or 'no mode counters'}. "
            f"Check the {issuer} startup environment, D replay environment and matching SDK/Worker builds.")


def access_summary(samples, planes):
    totals = {k: sum(s["access"][k] for s in samples) for k in samples[0]["access"]}
    actual = sum(s["native"].get("c4_plane_batches", 0) for s in samples)
    totals.update(dedup_fraction=1 - totals["unique_rows"] / totals["requested_rows"],
                  logical_bytes=584 * totals["requested_rows"], plane_batches=actual,
                  plane_fallback_batches=len(samples) - actual if planes else 0)
    return totals


def amortization(records, samples, baseline, candidate):
    if "lifecycle" not in records[baseline]:
        return None
    costs = {}
    for arm in (baseline, candidate):
        run, group = records[arm], samples[arm]
        life = run["lifecycle"]
        setup = life["write_ns"] + life["handoff_ns"] + run["materialize_ns"] + run["index_build_ns"]
        active = sum(s["wall_plus_release_ns"] for s in group)
        costs[arm] = dict(setup_ns=setup, read_release_ns=active, setup_and_reads_ns=setup + active,
                          with_cleanup_ns=setup + active + run["index_clear_ns"] + life["retire_ns"])
    setup_delta = costs[candidate]["setup_ns"] - costs[baseline]["setup_ns"]

    def paired(pairs):
        n = len(pairs)
        saved = sum(a["wall_plus_release_ns"] - b["wall_plus_release_ns"] for a, b in pairs)
        # A crossing requires positive read savings. Use integer arithmetic for partial steps.
        crossing = max(0, (setup_delta * n + saved - 1) // saved) if saved > 0 else None
        return dict(steps=n, read_saving_ns=saved, mean_read_saving_ns=saved / n,
                    estimated_break_even_steps=crossing)

    pairs = list(zip(samples[baseline], samples[candidate], strict=True))
    mixed = paired(pairs)
    large = paired([(a, b) for a, b in pairs if (a["requests"], a["rows"]) == (4, 64)])
    return dict(arms=costs, setup_delta_ns=setup_delta, measured_mix=mixed,
                measured_net_saving_ns=mixed["read_saving_ns"] - setup_delta,
                estimated_4x64=large)


def phases(sample):
    sdk = sample["sdk"]
    plan = sample["plan_ns"] + sdk.get("read_index_plan_ns", 0) + sdk.get("read_row_plan_ns", 0)
    plan += sdk.get("read_row_scope_ns", 0)
    native = sdk["read_native_ns"]
    return dict(plan_ns=plan, native_ns=native, other_ns=sample["wall_ns"] - plan - native)


def evidence(sample):
    native = sample["native"]
    events = sample.get("gc")
    row = {k: sample[k] for k in ("step", "wall_ns", "cpu_ns", "release_ns", "release_cpu_ns")}
    row.update(phases(sample))
    if "access" in sample:
        row.update(access=sample["access"], row_input_sha256=sample["row_input_sha256"])
    for key, value in native.items():
        if key.startswith(("trace_", "client_", "event_mode_")) or key in (
                "wrs", "posts", "dst_sges", "queue_wait_ns", "post_ns", "wait_ns", "read_ns", "intervals"):
            row[key] = value
    row["credit_stalls"] = native.get("credit_stalls", 0)
    if "gc" in sample:
        row["wall_gc_ns"] = sum(v for e in events or () for k, v in e["phase_ns"].items() if k != "release")
    return row


def windows(samples, selected):
    spans = []
    for sample in samples:
        if sample["step"] in selected:
            if not spans or spans[-1]["end"] != sample["step"] - 1:
                spans.append(dict(start=sample["step"], count=0, wall_ns=0))
            spans[-1]["end"] = sample["step"]
            spans[-1]["count"] += 1
            spans[-1]["wall_ns"] += sample["wall_ns"]
    return sorted(spans, key=lambda s: (-s["count"], -s["wall_ns"], s["start"]))[:8]


def tail(samples, matched):
    limit = quantiles([s["wall_ns"] for s in samples])["p99"]
    slow = [s for s in samples if s["wall_ns"] >= limit]
    rest = [s for s in samples if s["wall_ns"] < limit]
    fields = ("wall_ns", "cpu_ns", "release_ns", "plan_ns", "native_ns", "other_ns",
              "post_ns", "wait_ns", "credit_stalls", "read_ns", "client_proxy_rpc_ns",
              "client_direct_execute_ns", "queue_wait_ns", "trace_credit_wait_ns", "trace_pending_ns",
              "trace_proxy_alloc_ns", "trace_proxy_assemble_ns", "trace_proxy_publish_ns", "trace_proxy_window_ns",
              "trace_prepare_ns", "trace_event_build_ns", "trace_group_wait_ns", "trace_event_reap_ns",
              "trace_post_cpu_ns", "trace_wait_cpu_ns", "trace_event_alloc_ns", "trace_event_index_ns")
    delta = {}
    if rest:
        a, b = ([evidence(s) for s in group] for group in (slow, rest))
        for key in fields:
            if any(key in s for s in a) or any(key in s for s in b):
                delta[key] = fmean(s.get(key, 0) for s in a) - fmean(s.get(key, 0) for s in b)
    per_wr = ("trace_post_call_ns", "trace_prepare_ns", "trace_event_build_ns", "trace_event_reap_ns",
              "trace_event_alloc_ns", "trace_event_index_ns", "trace_post_cpu_ns", "trace_wait_cpu_ns")
    total = {k: sum(s["native"].get(k, 0) for s in samples)
             for k in ("wrs", "posts", "post_ns", "wait_ns", "trace_chains", *per_wr)}
    cost = {}
    for key, divisor in (("post_ns", "wrs"), ("wait_ns", "posts"), ("wrs", "posts"),
                         ("trace_post_call_ns", "trace_chains"), *((k, "wrs") for k in per_wr)):
        if total[divisor] and (not key.startswith("trace_") or total["trace_chains"]):
            unit = {"wrs": "wr", "posts": "post", "trace_chains": "chain"}[divisor]
            cost[f"{key}_per_{unit}"] = total[key] / total[divisor]
    other = {s["step"]: s for s in matched}
    cases = []
    for s in sorted(slow, key=lambda r: -r["wall_ns"])[:12]:
        peer = other[s["step"]]
        cases.append(dict(evidence(s), peer=evidence(peer), minus_peer_ns=s["wall_ns"] - peer["wall_ns"]))
    return dict(threshold_ns=limit, n=len(slow), mean_delta_vs_rest=delta, at_or_above_p99=cases,
                slowest_release=evidence(max(samples, key=lambda r: r["release_ns"])), cost=cost)


def slow_windows(samples, shapes):
    groups = [samples[i::len(shapes)] for i in range(len(shapes))]
    selected = set()
    for group in groups:
        threshold = quantiles([s["wall_ns"] for s in group])["p99"]
        selected.update(s["step"] for s in group if s["wall_ns"] >= threshold)
    return windows(samples, selected)
