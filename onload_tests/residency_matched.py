"""Run matched path controls or explicitly different residency strategies with the existing matrix runner."""

import argparse
import json
from pathlib import Path
from statistics import mean, stdev
import sys
from uuid import uuid4

from . import residency_matrix as matrix, read_replay
from .field_archive import strict_json
from .field_budget import Deferred, budget_args
from .residency_matrix import require


PAIR = ("staged", "required")
TAIL = "HISPARSE_PRIVATE_TAIL_BYTES"
MIN_SAMPLES = 1000


def _scope(p, group):
    if "pull-gpu" in p["arms"]:
        require(group == "strategy" and any(tuple(p["arms"]) == local + routes
                for routes in read_replay.MATRICES.values() for local in ((), matrix.ARMS[:3])),
                "READ comparisons require --group strategy and a complete route set")
    else:
        require(group in ("path", "strategy") and tuple(p["arms"]) in (PAIR, matrix.ARMS),
                "expected staged/required or all five arms")
    if group == "path":
        shared = p["policies"]["staged"]
        require(all(opts == shared for opts in p["policies"].values()),
                "different policies require --group strategy")
        require(not shared["host_cache_bytes"], "hybrid read caches require --group strategy")


def plan(case="origin", *, five=False, group="path", workload=None, shared_policy=None, policies=None,
         rounds=3, diagnostic=False, pinned_copy="vllm", system_interval_ms=0, read_matrix=None,
         join_read=False, lazy_bar1=False):
    arms = matrix.ARMS if five else PAIR
    if read_matrix:
        arms = (matrix.ARMS[:3] if five else ()) + read_replay.MATRICES[read_matrix]
    else:
        require(not (join_read or lazy_bar1), "READ options need --read-matrix")
    work = dict(workload or {})
    work.setdefault("decode_writeback", True)
    if case in ("origin", "split"):
        work.setdefault("requests", 64)
    reference = matrix.plan(case, ["hbm"], workload=work)
    args = reference["workload"]
    env = {}
    if work["decode_writeback"] and args["page_rows"] > 1:
        require(args["context_rows"] % args["page_rows"] == 0, "growing direct reads require aligned history")
        pages = args["context_rows"] // args["page_rows"]
        env[TAIL] = reference["request_kv_bytes"] // pages * min(args["requests"], args["max_active"])
    shared, overrides = shared_policy or {}, policies or {}
    require(set(overrides) <= set(arms) & set(matrix.DS_ARMS), "unexpected policy arm")
    combined = {}
    for arm in arms:
        if arm in matrix.DS_ARMS:
            source = {"pull-gpu": "required", "pull-host": "staged", "packed": "staged"}.get(arm, arm)
            if read_matrix and arm == "ds-local":
                source = "staged"
            patch = overrides.get(arm, overrides.get(source, {}))
            flags = {**env, **shared.get("env", {}), **patch.get("env", {})}
            if flags.get("HISPARSE_DELTA_LAYERS") and TAIL not in shared.get("env", {}) and TAIL not in patch.get("env", {}):
                flags[TAIL] = 0
            if read_matrix:
                flags.setdefault("HISPARSE_READ_POLICY", 3)
                flags.setdefault("HISPARSE_INTEGRITY_MODE", 1)
                require(flags["HISPARSE_READ_POLICY"] == 3 and flags["HISPARSE_INTEGRITY_MODE"] == 1,
                        "match exact reads and standard integrity on every READ comparison")
                flags.update(HISPARSE_REPLAY_GPU_POOL=1, HISPARSE_PACKED_INTERVALS=int(arm == "packed"))
                if arm == "pull-gpu":
                    flags.update(HISPARSE_PREPARE_BAR1=int(not lazy_bar1))
                    flags.setdefault("HISPARSE_PULL_JOIN", int(join_read))
            combined[arm] = {**shared, **patch, "env": flags}
    p = matrix.plan(case, arms, work, combined, pinned_copy, diagnostic, rounds, system_interval_ms)
    _scope(p, group)
    return p


def _write_signature(row):
    return tuple(row.get(k, 0) for k in (
        "decode_commits", "decode_tail_updates", "decode_committed_bytes", "decode_base_read_bytes",
        "decode_unsealed_bytes", "decode_unsealed_shards", "write_intent_set_keys",
        "write_indexed_objects", "write_indexed_bytes", "write_chunk_count", "write_chunk_base64_bytes",
        "write_data_set_keys", "write_receipt_set_keys", "write_data_receipts", "write_bound_objects", "delta_layers", "delta_ack_steps",
        "append_owner", "append_chunk_steps", "append_depth", "append_written_bytes", "append_seal_calls",
        "append_sealed_bytes", "append_control_calls", "append_read_rows"))


def _assess(p, result, group, cv_limit):
    _scope(p, group)
    require(0 <= cv_limit < 100, "invalid CV threshold")
    reasons, variability = set(), {}
    if p["diagnostic"]:
        reasons.add("diagnostic_only")
    if p["case"] == "screen":
        reasons.add("screening_only")
    if p["rounds"] < 3:
        reasons.add("insufficient_repeats")
    if "pinned" in p["arms"] and p["pinned_copy"] != "vllm":
        reasons.add("proxy_pinned")
    signatures, final_states = set(), set()
    for arm, rows in result["trials"].items():
        require(len(rows) == p["rounds"], "missing trials")
        variability[arm] = {}
        for row in rows:
            env = p["policies"].get(arm, {}).get("env", {})
            if arm in read_replay.PULL:
                if env.get("HISPARSE_APPEND_MODE") and not row.get("append_read_rows"):
                    reasons.add("no_append_readback")
                if env.get("HISPARSE_APPEND_MODE") and not row.get("append_provider_rpc_audited"):
                    reasons.add("unaudited_append_provider")
                require(row.get("pull_steady_bytes", 0) > 0, "missing steady READ bytes")
            elif env.get("HISPARSE_MAPPED_HISTORY_BYTES"):
                require(row.get("mapped_history_gather_bytes", 0) > 0, "missing local device table gather")
            elif env.get("HISPARSE_READ_POLICY"):
                prefix = "owner_sparse_" if arm == "required" else "read_sparse_"
                if row.get("steady_all_hot"):
                    reasons.add("all_hot_no_steady_cold_evidence")
                elif not row.get(prefix + "pages") or not row.get("sparse_steady_pages"):
                    reasons.add("no_verified_sparse_read")
                if env.get("HISPARSE_PACKED_INTERVALS") and not row.get("steady_all_hot"):
                    field = "owner_sparse_contiguous_bytes" if arm == "required" else "sparse_contiguous_bytes"
                    split = row.get("owner_sparse_split_bytes" if arm == "required" else "sparse_split_bytes", 0)
                    if not (row.get(field) or split) or row.get(prefix + "pack_bytes", 0) != split:
                        reasons.add("no_verified_packed_read")
                if env.get("HISPARSE_READ_PROMOTE_RANGES") and not row.get("read_sparse_promoted_pages"):
                    reasons.add("no_worker_promotion")
                sampled = row.get("owner_sampled_pages" if arm == "required" else "read_sparse_sampled_pages", 0)
                if sampled:
                    reasons.add("sampled_full_reads")
                if row.get(prefix + "fallback_pages", 0) != sampled or row.get("owner_unmeasured_groups"):
                    reasons.add("unmeasured_or_fallback_read")
            if row["samples"] < MIN_SAMPLES:
                reasons.add("insufficient_steady_layers")
            if row.get("steady_batch_samples", 0) < MIN_SAMPLES:
                reasons.add("insufficient_distinct_batch_intervals")
            if row.get("steady_itl_samples", 0) < MIN_SAMPLES:
                reasons.add("insufficient_steady_itls")
            if arm in matrix.DS_ARMS and p["workload"].get("decode_writeback"):
                signatures.add(_write_signature(row))
                final_states.add((row.get("decode_unsealed_bytes", 0), row.get("decode_unsealed_shards", 0)))
        if len(rows) < 2:
            continue
        for metric in ("tokens_per_s", "steady_batch_tokens_per_s", "steady_itl_p99_ms", "onload_p99_ms"):
            if ("p99" in metric and p["case"] == "screen") or (arm == "hbm" and metric == "onload_p99_ms"):
                continue
            values = [r[metric] for r in rows if metric in r]
            if len(values) != len(rows) or not all(v > 0 for v in values):
                reasons.add("missing_timing")
                continue
            cv = 100 * stdev(values) / mean(values)
            variability[arm][metric] = cv
            if cv > cv_limit:
                reasons.add("unstable_trials")
    if group == "path" or "pull-gpu" in p["arms"]:
        require(len(signatures) <= 1, "actual write protocol or end state differs")
    elif len(final_states) > 1:
        reasons.add("inconsistent_unsealed_end_state")
    return reasons, variability


def review(directory, group="path", cv_limit=5, *, result=None):
    p = strict_json((directory / "plan.json").read_bytes())
    if result is None:
        result = matrix.compare(directory)
    require(result["plan_id"] == matrix._hash(p), "plan identity changed")
    reasons, variability = _assess(p, result, group, cv_limit)
    pair_arms = PAIR if "staged" in p["arms"] else read_replay.PULL
    for phase in ["check", *(f"r{i+1}" for i in range(p["rounds"]))]:
        pair = [strict_json((directory / f"{phase}-{arm}.json").read_bytes()) for arm in pair_arms]
        left, right = [r["provenance"] for r in pair]
        if "pull-gpu" in p["arms"]:
            for arm in p["arms"]:
                if arm not in matrix.DS_ARMS or arm == "ds-local":
                    continue
                other = strict_json((directory / f"{phase}-{arm}.json").read_bytes())
                proof = other["provenance"]
                require(left.get("store_client_id") and left["store_client_id"] == proof.get("store_client_id")
                        and left["placement_id"] == proof["placement_id"]
                        and other["holder_target"] == pair[0]["holder_target"],
                        "READ comparison changed the common client, holder or placement")
        require(left["placement_id"] == right["placement_id"], "placement changed")
        # Diagnostic direct reads enable provider-specific control timing.
        if not p["diagnostic"] and pair_arms == PAIR:
            require(left.get("client_id") and left["client_id"] == right.get("client_id"), "client config changed")
            if group == "path":
                require(left["common_config_id"] == right["common_config_id"], "common config changed")
        if phase != "check" and not pair[1]["data"]["cache_phases"]["later"].get("read_rh2d_pages"):
            reasons.add("no_confirmed_steady_direct_read")
    scope = "PATH" if group == "path" else "STRATEGY"
    status = "EXPLORATORY_ONLY" if reasons else f"{scope}_COMPARISON"
    return dict(status=status, group=group, exclusions=sorted(reasons), cv_pct=variability,
                cv_limit_pct=cv_limit, decode_writeback=p["workload"].get("decode_writeback", False),
                plan_id=result["plan_id"], notes=result["notes"], medians=result["medians"],
                paired_changes=result["paired_changes"])


def trial_rows(directory, group, cv_limit):
    """Keep the policy and independent trial with each distribution, without site identifiers."""
    from .r9_batch_tail import analyze

    result = matrix.compare(directory)
    report = review(directory, group, cv_limit, result=result)
    plan = strict_json((directory / "plan.json").read_bytes())
    require(result["plan_id"] == matrix._hash(plan), "trial plan changed")
    fields = set("""tokens_per_s tokens_per_s_with_teardown cpu_ms_per_token samples selected_bytes
        steady_active_batch_p50_ms steady_active_batch_p95_ms steady_active_batch_p99_ms
        steady_active_batches steady_active_s steady_batch_tokens_per_s steady_batch_s steady_batch_samples
        steady_batch_p99_ms decode_active_s onload_p50_ms onload_p95_ms onload_p99_ms
        publish_ns release_pool_ns build_payload_ns placement_ns seal_submitted seal_confirmed seal_inline
        seal_wait_ns seal_commit_ns seal_prepare_ns seal_release_ns seal_poll_ns seal_fence_ns seal_backpressure_ns
        seal_batch_groups seal_batch_pages read_native_calls read_native_ns sparse_copy_bytes
        owner_native_calls owner_native_ns device_rpc_ns owner_transfer_ns""".split())
    for index, (phase, arm) in enumerate(plan["jobs"]):
        if phase == "check":
            continue
        name = f"{phase}-{arm}"
        run = strict_json((directory / (name + ".json")).read_bytes())
        require(run["capture_id"] == matrix._hash([plan, name]), "foreign trial")
        metrics = result["trials"][arm][int(phase[1:]) - 1]
        keep = {k: v for k, v in metrics.items() if k in fields or k.startswith((
            "miss_queue_", "mapped_history_", "row_", "delta_", "append_", "retire_", "decode_write_", "history_write_", "batch_index_", "pull_", "gpu_target_", "gc_", "read_tail_",
            "read_sealing_", "steady_itl_", "ttft_proxy_", "tpot_"))}
        row = dict(plan_id=report["plan_id"], status=report["status"], exclusions=report["exclusions"],
                   case=plan["case"], phase=phase, job=index, arm=arm, diagnostic=plan["diagnostic"],
                   env=plan["policies"].get(arm, {}).get("env", {}), metrics=keep)
        if plan["workload"].get("decode_writeback"):
            intervals = run["replay"]["steady_decode"]["intervals"]
            if not intervals["rotated"]["samples"] and not intervals["admit_or_release"]["samples"]:
                row["tail"] = analyze(run)
        yield row


def _input(path):
    data = strict_json(path.read_bytes()) if path else {}
    require(isinstance(data, dict), "expected a JSON object")
    return data


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("plan", "run", "compare"):
        cmd = commands.add_parser(name)
        cmd.add_argument("--group", choices=("path", "strategy"), default="path")
        if name != "plan":
            cmd.add_argument("--out", type=Path, required=True)
            cmd.add_argument("--max-cv-pct", type=float, default=5)
        if name == "compare":
            cmd.add_argument("--trial-rows", action="store_true", help="one compact JSON record per timed arm and round")
            continue
        cmd.add_argument("--case", choices=matrix.CASES, default="origin")
        cmd.add_argument("--five", action="store_true", help="add HBM, framework pinned and local DataSystem")
        cmd.add_argument("--read-matrix", choices=tuple(read_replay.MATRICES),
                         help="pull compares the two READ routes, full adds staged, packed and owner WRITE")
        cmd.add_argument("--join-read", action="store_true", help="one GPU READ plan per layer across request slots")
        cmd.add_argument("--lazy-bar1", action="store_true", help="register the destination on first GPU READ")
        cmd.add_argument("--workload", type=Path)
        cmd.add_argument("--shared-policy", type=Path, help="one DataSystem policy shared by all routes")
        cmd.add_argument("--policies", type=Path, help="per-arm policy overrides in residency_matrix format")
        cmd.add_argument("--rounds", type=int, choices=(1, 3, 5), default=3)
        cmd.add_argument("--pinned-copy", choices=("vllm", "packed", "spans"), default="vllm")
        cmd.add_argument("--diagnostic", action="store_true")
        cmd.add_argument("--system-interval-ms", type=int, default=0)
        if name == "run":
            budget_args(cmd)
            read_replay.run_args(cmd)
            cmd.add_argument("--resume", action="store_true", help="reuse signed verification jobs after exit 75, before any timing jobs")
            for flag in ("config", "deployment-manifest", "evidence-key-file"):
                cmd.add_argument("--" + flag, type=Path, required=True)
            cmd.add_argument("--consumer-id", required=True)
            cmd.add_argument("--owner-id", required=True)
    a = parser.parse_args(argv)
    try:
        if a.command == "compare":
            if a.trial_rows:
                rows = [json.dumps(r, allow_nan=False, separators=(",", ":"))
                        for r in trial_rows(a.out, a.group, a.max_cv_pct)]
                print("\n".join(rows))
                return 0
            result = review(a.out, a.group, a.max_cv_pct)
        else:
            result = plan(a.case, five=a.five, group=a.group, workload=_input(a.workload),
                          shared_policy=_input(a.shared_policy), policies=_input(a.policies),
                          rounds=a.rounds, diagnostic=a.diagnostic, pinned_copy=a.pinned_copy,
                          system_interval_ms=a.system_interval_ms, read_matrix=a.read_matrix,
                          join_read=a.join_read, lazy_bar1=a.lazy_bar1)
            if a.command == "run":
                require(0 <= a.max_cv_pct < 100, "invalid CV threshold")
                result["trial_id"] = uuid4().hex
                result = review(a.out, a.group, a.max_cv_pct, result=matrix.run(a, result))
        print(json.dumps(result, allow_nan=False))
    except Deferred as exc:
        return exc.report()
    except (OSError, KeyError, ValueError, TypeError, ArithmeticError, AttributeError) as exc:
        message = str(exc) if type(exc) is ValueError else type(exc).__name__
        print(f"Rejected matched comparison ({message})", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
