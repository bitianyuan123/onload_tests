"""Replay the BW18 application checks against the producers' original files."""

import argparse
from hashlib import sha256
import json
from math import ceil
import os
import multiprocessing as mp
from pathlib import Path
from random import Random
import re
from uuid import uuid4

TRACE = "ce16eda5db6c0ec963a9fcd8a6ccec44a5e39589133dcd660053fdcac68778bf"
PHASES = {12: ("smoke", 2, 1, "strict"), 128: ("paired", 8, 3, "light"), 260: ("rollover", 8, 1, "strict")}
MODES = ("client", "worker")
LEASES = ("resident_keys", "held_keys", "grant_sets", "pending_drops")
FAULTS = {"untrusted": "Direct Client READ disabled",
          "stale": "HiSparse P/D prompt, generation or layout mismatch",
          "revoked": "private request closed"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def positive(*values):
    return all(type(v) is int and v > 0 for v in values)


def digest(value):
    return bool(re.fullmatch("[a-f0-9]{64}", value))


def single(paths):
    require(len(paths) == 1, "expected one file or directory")
    return paths[0]


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def drained(stats):
    require(all(stats[key] == 0 for key in LEASES) and not stats.get("inflight"), "outstanding native leases")


def timing(values, *, allow_zero=False):
    series = sorted(values)
    require(series and all(type(x) is int and x >= int(not allow_zero) for x in series), "missing timing")
    return dict(total=sum(series), p50=series[ceil(.5 * len(series)) - 1], p99=series[ceil(.99 * len(series)) - 1])


def rows(paths):
    from row_decode import SHAPES, compare, check_pair

    root = single(paths)
    runs, orders, previous = [], [], 0
    for name, arms in (("ab", ("native_rows", "indexed")), ("ba", ("indexed", "native_rows"))):
        result = compare(root / name, "indexed")
        summary = {}
        for arm in arms:
            report = result["runs"][arm]
            require(previous < report["opened_ns"] < report["retired_ns"], "wrong AB/BA order or replayed arm")
            previous = report["retired_ns"]
            require(report["window_used"] == 0 and report["table"] == "local", "wrong host table or leaked window")
            drained(report["closed_stats"])
            if runs:
                check_pair(runs[0], report)
            runs.append(report)
            groups = {}
            for shape, record in result["by_shape"].items():
                stats = record[arm]
                native = stats["native"]["total"]
                require(native["rpc_calls"] == stats["n"] * (report["mode"] == "worker")
                        and native["binds"] == 0 and not native.get("refreshes"), "unexpected steady READ RPC")
                require(positive(*(stats[key]["p50"] for key in ("wall_ns", "cpu_ns", "acquire_ns", "release_ns"))),
                        "missing row CPU or stages")
                groups[shape] = {key: stats[key] for key in ("wall_ns", "cpu_ns", "plan_ns", "acquire_ns",
                                                              "release_ns", "wall_plus_release_ns", "cpu_plus_release_ns")}
                groups[shape].update({k: native[k] for k in ("bytes", "wrs", "posts", "completed", "rpc_calls")})
                groups[shape].update(calls=stats["n"], useful_rows=native["bytes"] // 584,
                                     call_GBps=native["bytes"] / stats["wall_ns"]["total"],
                                     d_cpu_ns_per_unique_row=584 * stats["cpu_ns"]["total"] / native["bytes"])
            summary[arm] = dict(groups=groups, raw_sha256=report["raw_sha256"],
                                setup_ns=report["materialize_ns"] + report.get("index_build_ns", 0),
                                clear_ns=report.get("index_clear_ns", 0), lifecycle=report["lifecycle"])
        orders.append(summary)
    base = runs[0]
    require(len({x["raw_sha256"] for x in runs}) == 4, "duplicated row samples")
    return dict(mode=base["mode"], layout=base["layout"], pattern=base["pattern"],
                cycles=base["steps"] // len(SHAPES), digest=base["digest"], orders=orders)


def extent(paths):
    from compare_extents import summarize
    from extent_decode import selected, page, PAGE

    data = load(single(paths))
    count, n, steps = data["concurrency"], data["pages"], data["steps"]
    mode, pattern, combined = data["mode"], data["pattern"], data["commit_bind"]
    require(positive(count, steps, data["mib"]) and steps == 128 and data["extent_pages"] == 64
            and data["index_format"] == "hsp4" and data["parallel_publish"] is True and data["policy"] == "all"
            and data["trusted_client"] is (mode == "client") and (not combined or mode == "client")
            and n == ceil((data["mib"] << 20) / PAGE) and n > 2 * steps
            and data["live_bytes"] == count * (n + steps // 64) * PAGE
            and pattern in ("cold", "mixed") and (pattern != "cold" or n >= 128 * steps), "wrong Extent workload")
    require(len(data["retire_ns"]) == len(data["purge_ns"]) == count and positive(
        *data["retire_ns"], *data["purge_ns"], data["publish_cohort_ns"], data["handoff_cohort_ns"], data["cohort_ns"]),
        "missing Extent retirement, purge or publication")
    out = summarize(data, {})
    out.update(mib=data["mib"], steady_rpc=0, seal_rpc=0, boundary=[], digests=[])
    for rank, d in enumerate(data["decode"]):
        drained(d["before_release"])
        drained(d["native"])
        require(d["window_used"] == 0 and positive(d["claim_ns"], d["prepare_ns"], d["handoff_cpu_ns"],
                d["close_ns"], data["publish"][rank]["write_cpu_ns"]), "missing handoff or live window")
        expected = sha256()
        for s in d["samples"]:
            i, native = s["step"], s["native"]
            seal = i % 64 == 0
            require(positive(s["read_wall_ns"], s["release_ns"], s["payload_copy_ns"], s["lookup_ns"],
                             s["lookup_to_release_cpu_ns"], native["wrs"]) and native["batches"] == 1,
                    "missing READ timing, CPU or batch")
            require((positive(s["seal_cpu_ns"], s["seal_ns"]) if seal else
                     s["seal_ns"] == s["seal_cpu_ns"] == 0 and not s["publication"]), "misplaced private seal")
            if seal and combined:
                require(s["publication"]["commit_bind_installed"] == 1, "commit-bind inactive")
            if not seal or combined:
                require(native["binds"] == 0 and native["rpc_calls"] == int(mode == "worker")
                        and not native.get("refreshes"), "unexpected READ RPC or rebind")
            out["seal_rpc" if seal else "steady_rpc"] += native["rpc_calls"]
            j = i - 1
            positions = list(selected(j, n, pattern))
            if seal:
                positions.append(n + j)
            row = j * 17 % 64
            for pos in positions:
                src = page((rank << 40) + pos)
                expected.update(src[row * 576:(row + 1) * 576] + src[36864 + row * 8:36872 + row * 8])
            if i in (63, 64, 65, 127, 128):
                out["boundary"].append(dict(rank=rank, step=i, seal_ns=s["seal_ns"], read_ns=s["read_wall_ns"],
                                            read_rpc=native["rpc_calls"], binds=native["binds"]))
        require(d["digest"] == expected.hexdigest(), "Extent C4 content mismatch")
        out["digests"].append(d["digest"])
    out["sum_rank_read_ns"] = sum(s["read_wall_ns"] for d in data["decode"] for s in d["samples"])
    out["bytes_per_sum_rank_ns"] = out["bytes"] / out["sum_rank_read_ns"]
    out["cohort_GBps"] = out["bytes"] / data["cohort_ns"]
    for field in ("lookup_to_release_cpu_ns", "payload_copy_ns"):
        out[field] = timing(s[field] for d in data["decode"] for s in d["samples"])
    return out


def probe(record):
    mode = record["mode"]
    require(record["status"] == "pass" and record["object_kind"] == ".m.data3." and record["window_used"] == 0
            and record["page_bytes"] == 37440 and record["row"] == 37, "wrong SDK probe")
    raw = Random(4090).randbytes(37440)
    for i, sample in enumerate(record["samples"]):
        spans = [[37 * 576 + 7, 1]] if i == 0 else [[37 * 576, 576], [36864 + 37 * 8, 8]]
        payload = b"".join(raw[a:a + n] for a, n in spans)
        require(sample["ranges"] == spans and sample["bytes"] == len(payload)
                and sample["sha256"] == sha256(payload).hexdigest() and positive(sample["acquire_ns"]),
                "SDK probe payload or timing")
    cold, end, final = record["after_cold"], record["after"], record["after_close"]
    require(len(record["samples"]) == 4 and cold["resident_keys"] == end["resident_keys"] == 1
            and final["resident_keys"] == 0 and final["releases"] - end.get("releases", 0) == 1,
            "SDK probe lifetime")
    for a, b, n, size in ((record["before"], cold, 1, 1), (cold, end, 3, 3 * 584)):
        diff = {key: value - a.get(key, 0) for key, value in b.items()}
        require(diff["batches"] == n and diff["bytes"] == size and diff["wrs"] == diff["completed"] > 0
                and diff["binds"] == int(n == 1), "SDK probe incomplete READ")
    require(diff["hits"] == 3 and diff["rpc_calls"] == 3 * (mode == "worker"), "SDK probe hot RPC")
    return dict(mode=mode, framework="sdk", phase="probe", writeback="none", hot_bytes=diff["bytes"],
                hot_rpc=diff["rpc_calls"])


def adapter(paths):
    data = [load(p) for p in paths]
    first = data[0]
    if first["scope"] == "native-read-probe":
        return probe(single(data))
    mode, framework, write = first["mode"], first["framework"], first["writeback"]
    steps, batch = first["steps"], first["requests"]
    phase, warmup, rounds, check = PHASES[steps]
    require(batch == 4 and len(data) == rounds and write in ("append", "frozen")
            and (write == "append" or phase == "paired"), "wrong adapter workload")
    modules = {"vllm": ("vllm.v1.hisparse.external_source", "vllm.v1.hisparse.plan_export"),
               "sglang": ("sglang.srt.managers.hisparse_page_source",)}[framework]
    for name in (*modules, "hisparse_onload.row_batch", "hisparse_onload.bridge", "hisparse_onload.ops",
                 "hisparse_onload.batch_groups", "yr.datasystem.hisparse", "yr.datasystem.kv_client",
                 "yr.datasystem.lib.libds_client_py"):
        require(digest(first["modules"][name]["sha256"]), "adapter import missing")
    timings = ("mirror_ns", "plan_export_ns", "gather_host_ns", "fence_ns", "total_ns", "process_cpu_ns")
    summaries, fingerprints = [], set()
    for run in data:
        require(run["status"] == "pass" and run["scope"] == "adapter-replay" and run["device"].startswith("cuda")
                and run["warmup"] == warmup and run["check"] == check and run["capture_steps"] is True
                and run["trace_sha256"] == TRACE and run["layout"] == "linear" and run["row_bytes"] == 584
                and run["integrity"] == "standard" and run["scoped_reads"] and run["read_policy"] == "exact"
                and run["native_rows_min"] == 1 and run["native_index_enabled"] and run["native_rows_enabled"]
                and all(run["settings"][k] == "required" for k in ("HISPARSE_NATIVE_ROWS", "HISPARSE_NATIVE_INDEX"))
                and all(run[k] == first[k] for k in ("framework", "mode", "device", "settings", "seed", "steps",
                                                     "requests", "modules", "writeback")), "wrong adapter, trace or policy")
        samples = run["samples"]
        require(len(samples) == steps, "truncated adapter steps")
        fingerprints.add(tuple(s["total_ns"] for s in samples))
        for i, s in enumerate(samples, 1):
            append = batch if write == "append" and i % 4 == 0 else 0
            history = batch * (512 if i == 1 else 108 if i == 2 else 107)
            require(s["step"] == i and s["warmup"] == (i <= warmup) and s["append_rows"] == append
                    and s["history_misses"] == history and s["misses"] == history + append
                    and s["selected_bytes"] == s["misses"] * 584 and bool(s["mirror_ns"]) == bool(append),
                    "changed HS-023 miss stream")
            require(all(type(s[k]) is int and s[k] >= 0 for k in timings)
                    and positive(s["process_cpu_ns"], s["total_ns"], s["gather_host_ns"], s["plan_export_ns"], s["fence_ns"])
                    and s["gather_ns"] == s["gather_host_ns"] + s["fence_ns"]
                    and s["ready_ns"] == s["plan_export_ns"] + s["gather_ns"]
                    and s["total_ns"] == s["mirror_ns"] + s["ready_ns"], "adapter CPU/stage mismatch")
            if check == "strict" or i == steps:
                require(digest(s["sha256"]) and s["sha256"] == first["samples"][i - 1]["sha256"],
                        "unverified or inconsistent GPU result")
            transfer, sdk, native = (s["delta"][section] for section in ("transfer", "sdk", "native"))
            require(transfer["read_index_batches"] == sdk["read_index_batches"] == transfer["read_row_batches"]
                    == sdk["read_native_row_batches"] == 1 and sdk["read_native_calls"] >= 1
                    and sdk["read_native_" + mode + "_calls"] >= 1 and sdk["read_index_bytes"] == native["bytes"]
                    and native["wrs"] == native["completed"] > 0 and native["bytes"] > 0,
                    "adapter row was not served through native indexed READ")
        closed, after = run["native_after_close"], run["after"]["native"]
        require(closed["resident_keys"] == 0 and closed["releases"] > after.get("releases", 0)
                and positive(run["close_ns"], run["open_and_plan_ns"], run["prefill_ns"]), "adapter lifetime")
        for key in ("bytes", "wrs", "completed", "batches", "rpc_calls"):
            require(after[key] - run["after_warmup"]["native"].get(key, 0)
                    == sum(s["delta"]["native"].get(key, 0) for s in samples[warmup:]), "adapter native totals differ")
        require(run["after"]["sdk"]["read_native_" + mode + "_calls"] > 0
                and not run["after"]["sdk"].get("read_native_" + mode + "_failures"), "wrong native mode")
        measured = samples[warmup:]
        calls = sum(s["total_ns"] for s in measured)
        selected = sum(s["selected_bytes"] for s in measured)
        summaries.append(dict(samples=len(measured), history_misses=sum(s["history_misses"] for s in measured),
                              selected_bytes=selected, selected_call_GBps=selected / calls,
                              d_cpu_ns_per_selected_row=584 * sum(s["process_cpu_ns"] for s in measured) / selected,
                              native_bytes=sum(s["delta"]["native"]["bytes"] for s in measured),
                              native_rpc=sum(s["delta"]["native"].get("rpc_calls", 0) for s in measured),
                              stages={k: timing((s[k] for s in measured), allow_zero=k == "mirror_ns") for k in timings}))
    require(len(fingerprints) == rounds, "duplicated adapter run")
    return dict(mode=mode, framework=framework, phase=phase, requests=batch, steps=steps, writeback=write,
                runs=summaries, output_sha256=first["samples"][-1]["sha256"], trace_sha256=TRACE)


def denied_child(cfg, key, pipe):
    from hisparse_onload import open_store

    d = open_store(cfg)
    before = d.native_read_stats()
    try:
        d._native_reader.native_read_intervals("client", [(key, 0, 1)], trusted=True)
    except RuntimeError as exc:
        if FAULTS["untrusted"] not in str(exc):
            raise
        pipe.send(dict(before=before, after_reject=d.native_read_stats(), rejection=FAULTS["untrusted"]))
        return
    d.release_native_reads()
    raise RuntimeError("direct BIND unexpectedly authorized")


def denied(cfg, ticket):
    from hisparse_onload import open_store
    from probe_pd import META, ROLES, publish

    p = open_store(dict(cfg, native_read_mode="worker", native_read_trusted=False, native_read_prebind="lazy"))
    result = dict(scope="bw18-sdk-fault", mode="client", case="untrusted", publish_ns=publish(p, ticket))
    claim = p.claim_request(ticket, uuid4().hex, expected_metadata=META)
    ctx = mp.get_context("spawn")
    rx, tx = ctx.Pipe(duplex=False)
    process = ctx.Process(target=denied_child, args=(cfg, claim.shards[ROLES[0]].key, tx))
    process.start()
    tx.close()
    try:
        require(rx.poll(120), "no BIND denial response")
        result.update(rx.recv())
    finally:
        rx.close()
        process.join(30)
    require(process.exitcode == 0, "denied process did not exit cleanly")
    result["child_exit"] = process.exitcode
    claim.abort()
    result["terminal"] = p.request_status(ticket)
    p.finish_request(ticket)
    p.release_native_reads()
    p.purge_requests_offline([ticket])
    result.update(window_used=p.window_used, purged_session=p.request_session(ticket))
    return result


def fault_case(p, d, case, ticket):
    from probe_pd import META, ROLES, publish

    mode = d.native_read_mode
    result = dict(scope="bw18-sdk-fault", mode=mode, case=case, publish_ns=publish(p, ticket))
    result["before"] = d.native_read_stats()

    def rejected(fn, expected, error):
        try:
            fn()
        except error as exc:
            require(expected in str(exc), "unexpected refusal, preserve original error in private logs")
            return expected
        raise ValueError("operation was not rejected")

    if case == "stale":
        result["rejection"] = rejected(
            lambda: d.claim_request(ticket, uuid4().hex, expected_metadata=dict(META, generation=2)),
            FAULTS[case], ValueError)
        result["post_reject_status"] = p.request_status(ticket)
    claim = d.claim_request(ticket, uuid4().hex, expected_metadata=META)
    reader = claim.adopt()
    ref = claim.shards[ROLES[0]]
    request = [(ref, ((0, 576), (36864, 8)))]
    result["prepared"] = reader.prepare_native_reads()
    result["bound"] = d.native_read_stats()
    if case == "stale":
        claim.ack()
    leases, _ = reader.acquire_sparse_reads(request)
    try:
        result["sha256"] = sha256(leases[0].view).hexdigest()
        if case == "revoked":
            result["live_abort"] = rejected(claim.abort, "drain adopted reads and cache guards first", BufferError)
    finally:
        for lease in leases:
            lease.release()
    result["after_read"] = d.native_read_stats()
    if case == "revoked":
        claim.abort()
        result["rejection"] = rejected(lambda: reader.acquire_read(ref), FAULTS[case], ValueError)
        result["after_reject"] = d.native_read_stats()
    reader.close()
    result["terminal"] = p.request_status(ticket)
    p.finish_request(ticket)
    d.release_native_reads()
    p.release_native_reads()
    p.purge_requests_offline([ticket])
    result.update(final=d.native_read_stats(), window_used=d.window_used + p.window_used,
                  purged_session=p.request_session(ticket))
    return result


def check_fault(data):
    from probe_pd import history

    case, mode = data["case"], data["mode"]
    require(data["scope"] == "bw18-sdk-fault" and positive(data["publish_ns"]) and data["window_used"] == 0
            and data["purged_session"] is None and data["rejection"] == FAULTS[case]
            and data["terminal"] == ("acked" if case == "stale" else "aborted"), "wrong fault outcome")
    before = data["before"]
    if case == "untrusted":
        failed = data["after_reject"]
        require(mode == "client" and failed["bind_rpc_calls"] > before.get("bind_rpc_calls", 0)
                and data["child_exit"] == 0 and failed["resident_keys"] == failed["held_keys"] == 0
                and failed["grant_sets"] == 0 and not any(failed.get(k) for k in ("wrs", "bytes", "completed")),
                "failed to isolate denial")
        return dict(mode=mode, case=case, terminal=data["terminal"], rejection=data["rejection"],
                    denied_bind_rpcs=failed["bind_rpc_calls"] - before.get("bind_rpc_calls", 0),
                    local_pending_at_exit=failed.get("pending_drops"), read_bytes=0, wrs=0)
    else:
        drained(data["final"])
        bound, after = data["bound"], data["after_read"]
        raw = history(0)
        require(data["prepared"] == bound["held_keys"] == 4 and bound["grant_sets"] == 1
                and data["sha256"] == sha256(raw[:576] + raw[36864:36872]).hexdigest()
                and after["bytes"] - bound.get("bytes", 0) == 584
                and after["wrs"] == after["completed"] > 0
                and after["rpc_calls"] - bound["rpc_calls"] == (mode == "worker"),
                "missing successful control READ")
        if case == "stale":
            require(data["post_reject_status"] == "offered", "stale claim consumed offer")
        else:
            require(data["live_abort"] == "drain adopted reads and cache guards first"
                    and all(after[k] == data["after_reject"][k] for k in ("wrs", "bytes", "completed"))
                    and data["after_reject"]["held_keys"] == 0, "active lease or revoked READ was accepted")
    return dict(mode=mode, case=case, terminal=data["terminal"], read_bytes=data["final"].get("bytes", 0),
                wrs=data["final"].get("wrs", 0), rejection=data["rejection"])


def run_fault(args):
    from hisparse_onload import open_store

    cfg = load(args.config)
    require(cfg["owner"] != cfg["local"] and cfg["integrity_mode"] == "standard"
            and cfg.get("backend", "datasystem") == "datasystem" and cfg["native_read_trusted"] is False
            and not cfg.get("durable") and not cfg.get("host_cache") and cfg["namespace"]
            and args.trusted_client == (args.mode == "client") and (args.case != "untrusted" or args.trusted_client),
            "use dedicated two-worker SDK configuration and explicit client opt-in")
    namespace, ticket = cfg["namespace"] + "-" + uuid4().hex, uuid4().hex
    cfg.update(namespace=namespace, native_read_mode=args.mode, native_read_trusted=args.trusted_client,
               native_read_prebind="all", native_read_prebind_bytes=0, native_commit_bind=False, profile=True)
    journal = args.output.with_suffix(".private")
    with args.output.open("x") as output:
        with os.fdopen(os.open(journal, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
            json.dump([namespace, ticket], f)
            f.flush()
            os.fsync(f.fileno())
        if args.case == "untrusted":
            data = denied(cfg, ticket)
        else:
            data = fault_case(open_store(dict(cfg, native_read_prebind="lazy")), open_store(cfg), args.case, ticket)
        summary = check_fault(data)
        json.dump(data, output, allow_nan=False)
    journal.unlink()
    return summary


def inspect(kind, paths):
    try:
        functions = dict(rows=rows, extent=extent, adapter=adapter, fault=lambda p: check_fault(load(single(p))))
        result = functions[kind]([Path(p) for p in paths])
        require(result["mode"] in MODES, "unexpected mode")
        json.dumps(result, allow_nan=False)
        return result
    except (KeyError, IndexError, AttributeError, TypeError, RuntimeError, ZeroDivisionError, OSError) as exc:
        raise ValueError(f"{kind} incomplete or inconsistent evidence: {exc}") from exc


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="kind", required=True)
    for name in ("rows", "extent", "adapter", "fault"):
        commands.add_parser(name).add_argument("paths", type=Path, nargs="+")
    command = commands.add_parser("fault-run")
    command.add_argument("--mode", choices=MODES, required=True)
    command.add_argument("--case", choices=FAULTS, required=True)
    command.add_argument("--config", type=Path, required=True)
    command.add_argument("--trusted-client", action="store_true")
    command.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = run_fault(args) if args.kind == "fault-run" else inspect(args.kind, args.paths)
    print(json.dumps(result, separators=(",", ":"), allow_nan=False))


if __name__ == "__main__":
    main()
