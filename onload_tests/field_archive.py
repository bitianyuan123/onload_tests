"""Build or recheck a bounded, local-only text review of explicitly selected field runs."""

import argparse
from contextlib import ExitStack
import hashlib
import heapq
import json
import math
import os
from pathlib import Path
import re
import stat
import sys
from tempfile import TemporaryDirectory
import unicodedata

from . import residency_counters as counters
from .replay_diagnose import diagnose
from .replay_workload import _quantiles, request_latency_samples


MAX_FILES = 50
MAX_LINES = 5000
MAX_LINE_BYTES = 16384
ARMS = ("hbm", "pinned", "ds-local", "staged", "required")
ROUNDS = ("check", "r1", "r2", "r3", "r4", "r5")
TOOLS = ("perf", "stat", "spe", "sched", "bpf", "ftrace", "syscall", "rail", "cuda", "stage")
ROLES = ("a-client", "a-worker", "a-plugin", "b-owner", "b-plugin", "system")
REVIEW = ("method", "analysis", "coverage", "commands", "patch")
DIGEST = re.compile(r"[0-9a-f]{64}")
NAME = re.compile(r"(runs|sources|samples-[0-9]{2})\.jsonl|review-[0-9]{2}-(method|analysis|coverage|commands)\.md|review-[0-9]{2}-patch\.patch")
UNSAFE = re.compile(
    r"(?i)-----BEGIN .*PRIVATE KEY|GIT binary patch|^literal \d+$|^Binary files |"
    r"\b(?:https?|ssh|file|grpc)://|\b[\w.-]+@[\w.-]+\b|\b(?:\d{1,3}\.){3}\d{1,3}\b|"
    r"(?:[\da-f]{2}:){5}[\da-f]{2}|(?:[\da-f]{1,4}:){4}|\b0x[\da-f]{9,}\b|"
    r"(?<![\w.])/(?:[\w.~-]+/){1,}|"
    r"(?:password|passwd|private[_-]?key|authorization|api[_-]?key|secret|"
    r"(?:access|auth|session|site|rpc|dualreg|api)[_-]?token|credential)"
    r"[\x22']?\s*[:=]\s*\S+|\bbearer\s+\S+|[A-Za-z0-9+/=_-]{120,}"
)
TRANSFER = """
sdk_read_native_ns sdk_read_checksum_ns sdk_host_cache_registered_fill_ns sdk_host_cache_registered_checksum_ns
sdk_write_metadata_ns sdk_write_owner_ns sdk_write_checksum_ns native_pinned_plan_ns native_pinned_submit_ns
native_pinned_drain_ns native_pinned_plan_bytes native_pinned_kernel_calls source_acquire_ns export_and_bind_ns
post_ack_ns cq_wait_ns visibility_ns release_ns posted_wrs posted_sges cq_batches owner_fill_calls owner_fill_rpc_ns
owner_zero_length_cqes owner_acquire_ns owner_bind_ns owner_queue_ns owner_transfer_ns owner_release_ns
acquire_ns gather_submit_ns gather_drain_release_ns read_ns read_pages read_selected_bytes read_object_bytes
read_host_cache_pages read_host_cache_selected_bytes read_rh2d_pages read_rh2d_selected_bytes read_rh2d_fallback_pages
read_direct_groups read_direct_pages read_direct_serial_pages read_direct_peak_depth read_direct_plan_ns
read_direct_reserve_ns read_direct_queued_ns read_direct_failed_groups read_direct_overlap_splits
read_direct_destination_splits read_direct_window_splits read_pack_batches read_pack_pages read_pack_fences read_pack_h2d_bytes read_pack_selected_bytes
read_pack_scatter_batches read_pack_prepare_ns read_pack_cpu_ns read_pack_fallback_batches
read_staging_pages read_mapped_pages host_cache_lookup_ns host_cache_pending_lookup_ns host_cache_pipeline_wait_ns
host_cache_admission_ns host_cache_submit_ns host_cache_drain_release_ns host_cache_hit_pages host_cache_hit_selected_bytes
host_cache_miss_pages host_cache_miss_selected_bytes host_cache_batch_pages host_cache_batch_fences
write_pipeline_pages write_pipeline_wait_ns write_pipeline_bypass_pages write_pipeline_peak
write_base_read_ns write_bind_ns write_submit_ns write_drain_ns commit_ns
read_scoped_batches read_scoped_pages read_scoped_window_splits write_base_read_bytes
read_rh2d_spans read_owner_batches read_owner_batch_pages read_owner_batch_ns read_sealing_pages read_sealing_bytes
write_tail_fork_bytes write_tail_budget_bypasses write_tail_flush_bytes write_tail_pages read_tail_pages
tail_capacity_bytes tail_used_bytes tail_peak_bytes write_selected_bytes write_object_bytes write_ns
"""
TRANSFER += " ".join((*counters.SPARSE, *counters.CACHE, *counters.PACK, *counters.SEAL, *counters.GATHER,
                      *("sdk_" + k for k in (*counters.WRITE, *counters.SPARSE_SDK) if k.endswith("_ns"))))
PROFILE_NUMBERS = set("""
line cpu thread request_id step layer time_ns end_ns duration_ns count period weight value pct samples
lost offset cycles instructions bytes wr sge cqe doorbell errors running_pct latency_ns runqueue_ns
offcpu_ns sleep_ns cache_miss cache_refill tlb_miss branch_miss user_ns sys_ns calls retries
""".split())
PROFILE_NAMES = {"event", "symbol", "dso", "opcode", "unit", "state"}
PROFILE_TAG = re.compile(r"[A-Za-z0-9_.$:+~<>\[\](),@* -]{1,160}")


class Rejected(ValueError):
    pass


def require(ok, message):
    if not ok:
        raise Rejected(message)


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":"))


def digest(data):
    return hashlib.sha256(data).hexdigest()


def regular(path):
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, "expected an unlinked regular input file")
    return path


def source(base, name):
    part = Path(name)
    require(not part.is_absolute() and ".." not in part.parts, "source must be below plan directory")
    path = base
    for piece in part.parts:
        path /= piece
        require(not path.is_symlink(), "source includes a symlink")
    return path


def strict_json(data):
    def obj(items):
        value = dict(items)
        require(len(value) == len(items), "ambiguous JSON keys")
        return value

    return json.loads(data.decode("utf-8"), object_pairs_hook=obj)


def check_line(line):
    require(0 < len(line) <= MAX_LINE_BYTES and line.endswith(b"\n"), "oversize or incomplete text line")
    text = line[:-1].decode("utf-8")
    require(not any(ch != "\t" and unicodedata.category(ch) in {"Cc", "Cf", "Zl", "Zp"} for ch in text),
            "unexpected control character or line separator")
    require(not UNSAFE.search(text), "unsafe text pattern, perform local review")


def output(path):
    return os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb")


def write_line(stream, record):
    data = (encode(record) + "\n").encode()
    check_line(data)
    stream.write(data)


def inventory(path):
    sha = hashlib.sha256()
    n = size = 0
    with regular(path).open("rb") as f:
        for line in f:
            n += 1
            require(n <= MAX_LINES, "file exceeds line limit")
            if path.suffix != ".patch" or line not in (b"--- /dev/null\n", b"+++ /dev/null\n"):
                check_line(line)
            if path.suffix == ".jsonl":
                require(isinstance(strict_json(line), dict), "expected JSONL objects")
            sha.update(line)
            size += len(line)
    require(n > 0, "empty artifact")
    return dict(sha256=sha.hexdigest(), lines=n, bytes=size)


def numbers(record, fields):
    result = {}
    for key in fields.split():
        v = (record or {}).get(key)
        if v is not None:
            require(type(v) in (int, float, bool) and math.isfinite(v), "invalid numeric field")
            result[key] = v
    return result


def percentiles(values):
    stats = _quantiles(values) or {}
    if len(values) < 256:
        stats.pop("p99", None)
    return dict(samples=len(values), **stats)


def run_summary(run):
    work, replay, data = run["workload"], run["replay"], run["data"]
    samples = request_latency_samples(replay["per_request"], work)
    require(replay["completed_requests"] == work["requests"]
            and replay["generated_tokens"] == work["requests"] * work["steps"], "incomplete replay")
    require(type(run.get("verify")) is bool, "unknown verification mode")
    require(data.get("verified_attention_outputs", 0) ==
            (replay["generated_tokens"] * work["layers"] if run["verify"] else 0), "verification count mismatch")
    ids = {k: replay[k] for k in ("trace_id", "batch_schedule_id")}
    proof = run.get("provenance") or {}
    ids.update({k: proof[k] for k in ("software_id", "common_config_id", "placement_id", "route_config_id",
                                      "residency_environment_id", "client_id")
                if proof.get(k) is not None})
    require(all(DIGEST.fullmatch(v) for v in ids.values()), "malformed run fingerprint")
    shape = run["shape"]
    require(shape["layout"] in ("linear", "padded", "head-major", "plane-major", "split-kv")
            and shape["dtype"] in ("float16", "float32", "bfloat16")
            and work["pattern"] in ("controlled", "hotspot", "window", "uniform", "recorded"),
            "unsupported workload or layout")
    runtime = numbers(run, "max_active batch_size io_workers verify layer_trace_enabled decode_writeback session_wall_ns window_bytes "
                      "peak_window_bytes process_maxrss_bytes cuda_peak_allocated_bytes request_kv_bytes owner_fill")
    for key, allowed in {"backend": ("local", "fixture", "datasystem", "hbm"),
                         "mode": ("local", "fixture", "staged", "required", "hbm", "ds-local"),
                         "device": ("cpu", "cuda"), "host_cache_fill": ("copy", "dualreg"),
                         "local_memory": ("hbm", "pinned", "pageable"), "local_copy": ("packed", "spans", "vllm")}.items():
        if run.get(key) is not None:
            require(run[key] in allowed, "unsupported route label")
            runtime[key] = run[key]
    policy = run.get("host_cache_policy") or {}
    warm = policy.get("warmup_steps", 0)
    require(type(warm) is int and 0 <= warm < work["steps"], "invalid warmup")
    samples["steady_itl_ms"] = [b - a for req in replay["per_request"]
                                for a, b in zip(req["token_ms"][warm:], req["token_ms"][warm + 1:])]
    window = replay.get("steady_decode")
    decoded = {}
    if window is not None:
        require(window["schema"] == 1 and window["warmup_steps"] == warm, "unexpected decode timing schema")
        steady = numbers(window, "schema warmup_steps batches batch_layers tokens active_ns active_tokens_per_s process_cpu_ns")
        steady["active_batch_ms"] = numbers(window["active_batch_ms"], "p50 p95 p99")
        steady["intervals"] = {
            k: numbers(window["intervals"][k], "samples tokens elapsed_ns tokens_per_s p50_ms p95_ms p99_ms")
            for k in ("stable", "same_batch", "rotated", "admit_or_release")
        }
        decoded["steady_decode"] = steady
    timing = data.get("residency_timings") or {}
    phase = numbers(timing, "samples shadow_miss_rows")
    for key in ("onload_ns", "attention_ns", "layer_ns", "writeback_ns"):
        if timing.get(key):
            phase[key] = numbers(timing[key], "p50 p95 p99" if phase["samples"] >= 256 else "p50 p95")
    for group in ("writeback_boundary", "writeback_partial"):
        key = group + "_ns"
        if timing.get(key):
            count = phase[group + "_samples"] = timing[group + "_samples"]
            phase[key] = numbers(timing[key], "p50 p95 p99" if count >= 256 else "p50 p95")
    cache = data.get("host_cache") or {}
    phases = {k: numbers(v, "batch_layers request_layers selected_rows hbm_miss_rows selected_bytes "
                            "shard_demands sampled_demand_objects already_on_a_objects host_cache_hit_pages "
                            "host_cache_hit_selected_bytes read_host_cache_pages read_host_cache_selected_bytes "
                            "read_sparse_pages read_sparse_bytes read_sparse_saved_bytes read_rh2d_pages "
                            "process_onload_cpu_ns main_thread_onload_cpu_ns miss_batch_samples "
                            + " ".join((*counters.STAGED_PHASE, *counters.OWNER_PHASE)))
              for k, v in (data.get("cache_phases") or {}).items() if k in ("initial", "later", "mixed_steps")}
    reg = cache.get("registration") or {}
    rails = {}
    for name, collection in (("device", data.get("rail_profile")), ("host", reg.get("rail_profile"))):
        rails[name] = {k: numbers(v, "posted_bytes completed_bytes posted_wrs completed_wrs posted_sges cq_batches "
                                 "cq_errors source_acquire_ns export_and_bind_ns post_ack_ns cq_wait_ns "
                                 "visibility_ns release_ns finish_cq_calls " + " ".join(counters.GATHER))
                       for k, v in (collection or {}).items() if re.fullmatch(r"rail_[0-9]+", k)}
    return dict(ids=ids, gaps=len(proof.get("evidence_gaps", [])), runtime=runtime,
                shape=dict(numbers(shape, "page_rows heads head_dim"), layout=shape["layout"], dtype=shape["dtype"]),
                layout_sha256=digest(encode(run["source_layouts"]).encode()) if "source_layouts" in run else None,
                workload=dict(numbers(work, "requests steps layers context_rows topk hot_rows repeats miss_count "
                                      "arrival_interval_ms seed locality_rows hotspot_fraction"), pattern=work["pattern"]),
                policy=numbers(policy, "capacity_bytes admission_hits group_lookahead warmup_steps"),
                occupancy=numbers(run.get("capacity"), "owner_checked_pages owner_only_pages_at_admission "
                                  "consumer_replica_pages_after_read post_read_checked_pages observed_peak_active"),
                stage=phase, phases=phases, request={k: percentiles(v) for k, v in samples.items()},
                lifecycle=numbers(data.get("lifecycle"), "write_bytes close_depth history_enabled retire_enabled "
                                  "foreground_reserve_bytes history_window_bypasses history_submitted "
                                  "history_completed history_failures history_worker_ns history_wait_ns "
                                  "peak_pending_histories retire_submitted retire_completed retire_failures "
                                  "retire_worker_ns retire_wait_ns peak_retiring_bytes history_decode_overlap_ns "
                                  "retire_decode_overlap_ns peak_accounted_source_bytes pending_histories pending_retirements "
                                  "history_thread_cpu_ns retire_thread_cpu_ns peak_accounted_requests"),
                throughput=numbers(replay, "wall_s decode_active_s decode_active_tokens_per_s tokens_per_s "
                                   "requests_per_s completed_requests generated_tokens peak_batch"),
                cpu=dict(numbers(run.get("replay_cpu"), "process_ns main_thread_ns"),
                         **numbers(replay, "decode_active_process_cpu_ns")), **decoded,
                counters=numbers(data, "build_payload_ns created_object_bytes created_objects publish_ns placement_ns "
                                 "batch_index_batches batch_index_h2d_calls batch_index_h2d_bytes batch_index_scratch_bytes "
                                 "batch_index_device_scratch_bytes batch_index_gather_calls batch_index_pack_ns "
                                 "batch_index_submit_ns hbm_upload_calls hbm_upload_bytes hbm_upload_scratch_bytes "
                                 "attention_index_ns attention_compute_submit_ns attention_wait_ns "
                                 "decode_source_prepare_ns decode_source_peak_bytes decode_write_receipts_ns "
                                 "decode_writeback_ns decode_written_rows verified_decode_rows decode_written_bytes decode_commits "
                                 "decode_committed_bytes decode_tail_updates decode_superseded_objects "
                                 "decode_replace_discard_ns decode_write_metadata_ns decode_write_owner_ns "
                                 "decode_write_checksum_ns decode_unsealed_bytes decode_unsealed_shards final_kv_bytes_per_request "
                                 "issued_shards referenced_shard_bytes topk_rows unique_selected_rows miss_rows "
                                 "onload_ns attention_ns attention_batches release_pool_ns hot_hit_unique_rows "
                                 "duplicate_selections selected_onload_bytes verification_ns verified_attention_outputs "
                                 "publish_workers publish_layers close_batch_size sdk_current_window_bytes configured_rail_count device_gather_limit "
                                 "native_pinned_allocate_ns native_pinned_pool_bytes native_pinned_registered_bytes "
                                 "native_pinned_kernel_calls native_pinned_plan_bytes native_pinned_plan_ns "
                                 "native_pinned_submit_ns native_pinned_drain_ns native_pinned_unregisters native_pinned_unpin_ns "
                                 "peak_device_history_bytes peak_local_source_bytes peak_pool_source_bytes peak_hot_slot_bytes " + " ".join(counters.RUN)
                                 + " " + " ".join("decode_" + k for k in counters.WRITE)),
                transfer=numbers(data.get("transfer"), TRANSFER),
                sdk=numbers(data.get("sdk"), "commits committed_bytes write_checksum_ns write_owner_ns write_metadata_ns "
                            "write_batch_groups write_batch_verify_calls close_batch_groups close_batch_ops "
                            "read_native_calls read_native_keys read_native_ns materializations materialized_bytes "
                            "read_checksum_ns read_batches read_batch_reads host_cache_registered_fills "
                            "host_cache_registered_bytes host_cache_registered_fill_ns host_cache_registered_checksum_ns "
                            + " ".join((*counters.WRITE, *counters.RESOLVE, *counters.SPARSE_SDK))),
                cache=numbers(cache, "lookups hits misses admissions admission_bytes evictions prefetch_submitted "
                              "prefetch_useful_hits prefetch_failures registered_fill_pages registered_fill_bytes "
                              "cpu_copy_bytes quarantined_bytes pipeline_peak_active pipeline_submitted pipeline_pending "
                              "pipeline_failures fill_workers reuse_window_bytes stale_observations"),
                owner=numbers(reg, "owner_fill_calls owner_fill_rpc_ns owner_zero_length_cqes owner_acquire_ns "
                              "owner_bind_ns owner_queue_ns owner_transfer_ns owner_release_ns"), rails=rails)


def request_rows(run):
    for row in run["replay"]["per_request"]:
        previous = row["arrival_ms"]
        for first in range(0, len(row["token_ms"]), 64):
            times = row["token_ms"][first:first + 64]
            score = max(b - a for a, b in zip([previous] + times, times))
            yield score, dict(numbers(row, "request_id arrival_ms admit_ms history_ready_ms"),
                              first_step=first, previous_ms=previous, token_ms=times)
            previous = times[-1]


def profile_row(row, score):
    require(set(row) <= PROFILE_NUMBERS | PROFILE_NAMES and "event" in row and score in row,
            "profile needs normalized, reviewed fields")
    for k, v in row.items():
        if k in PROFILE_NAMES:
            require(PROFILE_TAG.fullmatch(v) and not UNSAFE.search(v), "unsafe profile symbol")
        else:
            require(type(v) in (int, float) and 0 <= v and math.isfinite(v), "invalid profile metric")
    require(row.get("offset", 0) < 2**32, "use symbol-relative offsets")
    return row[score], row


def stream(path, state):
    sha = hashlib.sha256()
    with regular(path).open("rb") as f:
        for i, raw in enumerate(f, 1):
            sha.update(raw)
            yield i, strict_json(raw)
    state["sha256"] = sha.hexdigest()


SYSTEM_FIELDS = """
sample_count threads threads_sampled workers_compared group_changed read_ns late_ns main_runtime_ns
main_runqueue_ns main_slices worker_runtime_ns worker_runqueue_ns worker_max_runqueue_ns worker_slices
group_usage_usec group_system_usec group_user_usec group_nr_periods group_nr_throttled group_throttled_usec
layer_overlap_ns peak_attention_ns peak_layer peak_ordinal layers_ended slow_attention_ends
""" + " ".join(f"{scope}_{name}_{mode}_usec" for scope in ("group", "host")
               for name in ("cpu", "memory", "io") for mode in ("some", "full"))


def system_rows(path, job, run, keep):
    summary = None
    last = None
    seen = 0
    for _, row in stream(path, job):
        require(summary is None, "system data after summary")
        if row["event"] == "system_summary":
            summary = row
            continue
        start, end = row["start_ns"], row["end_ns"]
        require(row["event"] == "system_interval" and type(start) is int and type(end) is int
                and end > start and last in (None, start), "invalid system interval")
        if last is None:
            origin = start
        last = end
        seen += 1
        clean = numbers(row, SYSTEM_FIELDS)
        clean.update(event="system_interval", time_ns=start - origin, end_ns=end - origin)
        keep(clean.get("peak_attention_ns", 0), clean)
    require(summary and seen == summary["samples"] > 0 and summary["status"] == "DIAGNOSTIC"
            and summary["clock"] == "monotonic_ns" and summary.get("replay_returncode") == 0
            and summary["trace"]["run_id"] == run["run_id"] and not summary["trace"]["partial_tail"]
            and summary["trace"]["run_start_ns"] == run["replay"]["run_start_ns"]
            and summary["trace"]["layers_seen"] == job["layers"] and summary["trace"]["layers_overlapping"] > 0
            and summary["start_ns"] == origin and summary["end_ns"] == last, "unmatched system observation")
    require(not job.get("expected_interval_ms") or summary.get("interval_ms") == job["expected_interval_ms"],
            "system interval differs from plan")
    job.update(numbers(summary, "interval_ms raw_samples max_merged_samples sampler_cpu_ns max_read_ns "
                       "schedstat_samples cpu_stat_samples group_psi_samples host_psi_samples"))
    job.update(numbers(summary["trace"], "layers_overlapping layers_ended"))
    job["replay_start_offset_ns"] = summary["trace"]["run_start_ns"] - origin


def layer_rows(path, info, run, keep):
    def events():
        for line, row in stream(path, info):
            if row["event"] == "layer_end":
                origin = row["run_start_ns"]
                requests = [[r[k] for k in ("request_id", "step", "miss_rows")] for r in row["requests"]]
                require(all(type(n) is int and n >= 0 for r in requests for n in r), "invalid layer request")
                sample = numbers(row, "layer planning_ns onload_ns attention_ns verification_ns issued_shards "
                                 "selected_onload_bytes writeback_ns attention_index_ns "
                                 "attention_compute_submit_ns attention_wait_ns " + " ".join(counters.OBSERVE))
                sample.update(line=line, start_ns=row["start_ns"] - origin, end_ns=row["end_ns"] - origin,
                              requests=requests, transfer=numbers(row.get("transfer_deltas"), TRANSFER))
                keep(sample["onload_ns"], sample)
            yield row

    diagnose(run, events(), limit=1)


def quotas(sizes, budget):
    require(len(sizes) <= budget, "insufficient sample budget")
    allocation = {}
    for i in sorted(range(len(sizes)), key=sizes.__getitem__):
        n = min(sizes[i], budget // (len(sizes) - len(allocation)))
        allocation[i] = n
        budget -= n
    return [allocation[i] for i in range(len(sizes))]


class Sampler:
    def __init__(self, info, limit, emit):
        self.info = info
        self.limit = limit
        self.emit = emit
        self.seen = 0
        self.tail = []
        self.population = info["population"]
        self.uniform = limit if limit == self.population else limit - max(1, limit // 4)
        self.next_slot = 0
        self.axes = {}
        if info.get("kind") == "layers" and self.uniform < limit:
            self.axes = {key: [] for key in ("layer_ns", "attention_ns", "onload_ns", "writeback_ns",
                         "attention_wait_ns", "observe_cuda_attention_ns", "observe_read_queue_ns", "observe_gc_ns")}
            self.axes["layer_ns"] = self.tail

    def pick(self, score, sample):
        idx = self.seen
        self.seen += 1
        if (self.next_slot < self.uniform and
                idx == (2 * self.next_slot + 1) * self.population // (2 * self.uniform)):
            self.next_slot += 1
            how = "all" if self.limit == self.population else "systematic"
            self.emit(self.info["source"], idx + 1, how, sample)
        else:
            if self.axes:
                for name, heap in self.axes.items():
                    cost = sample["end_ns"] - sample["start_ns"] if name == "layer_ns" else sample.get(name, 0)
                    if cost or name == "layer_ns":
                        self._add(heap, (cost, -idx, sample))
            else:
                self._add(self.tail, (score, -idx, sample))

    def _add(self, heap, item):
        if len(heap) < self.limit - self.uniform:
            heapq.heappush(heap, item)
        elif heap and item > heap[0]:
            heapq.heapreplace(heap, item)

    def finish(self):
        require(self.seen == self.population, "sample population differs from declaration")
        if self.axes:
            chosen = {}
            groups = {name: sorted(heap) for name, heap in self.axes.items() if heap}
            while len(chosen) < self.limit - self.uniform:
                for name, rows in groups.items():
                    while rows and rows[-1][1] in chosen:
                        rows.pop()
                    if rows:
                        item = rows.pop()
                        chosen[item[1]] = item
                    if len(chosen) == self.limit - self.uniform:
                        break
            self.info["tail_axes"] = list(groups)
            self.tail = list(chosen.values())
        for _, neg_idx, row in sorted(self.tail, reverse=True):
            self.emit(self.info["source"], 1 - neg_idx, "tail", row)
        self.info.update(kept=self.limit, systematic=self.uniform, tail=len(self.tail))


def _read_run(base, rec):
    raw = regular(source(base, rec["replay"])).read_bytes()
    envelope = strict_json(raw)
    require(envelope.get("returncode", 0) == 0, "failed wrapper must be recorded as a coverage gap")
    return envelope.get("run", envelope), digest(raw)


def matrix_plan(path):
    from .residency_matrix import plan

    p = strict_json(regular(path).read_bytes())
    expected = plan(p["case"], p["arms"], p["workload"], p["policies"], p["pinned_copy"],
                    p["diagnostic"], p["rounds"], p.get("system_interval_ms", 0))
    require(type(p["diagnostic"]) is bool and re.fullmatch(r"[0-9a-f]{32}", p["trial_id"])
            and p == dict(expected, trial_id=p["trial_id"]), "matrix control differs from supported schema")
    return p


def build_records(plan, base, dest, budget):
    jobs = []
    ids = set()
    controls = {}
    for item in plan.get("matrices", []):
        m = item["matrix"]
        p = matrix_plan(source(base, item["path"]))
        actual = [[e["round"], e["arm"]] for e in plan["runs"] if e["matrix"] == m and e["round"] in ROUNDS]
        require(m not in controls and digest(encode(p).encode()) == item["plan_id"] and actual == p["jobs"],
                "matrix order, coverage or fingerprint changed")
        controls[m] = (p, item["plan_id"])
    with output(dest / "runs.jsonl") as out:
        for idx, entry in enumerate(plan["runs"], 1):
            arm = entry["arm"]
            require(arm in ARMS and entry["round"] in ROUNDS + ("diagnostic", "aa") and
                    type(entry["matrix"]) is int and entry["matrix"] >= 1, "unknown run alias or phase")
            record = dict(run=idx, matrix=entry["matrix"], arm=arm, round=entry["round"])
            control = controls.get(entry["matrix"]) if entry["round"] in ROUNDS else None
            if control:
                p, plan_id = control
                record.update(plan_id=plan_id, diagnostic=p["diagnostic"], tuning=p["policies"].get(arm))
            if "replay" not in entry:
                require(entry["status"] in ("MISSING", "BLOCKED", "FAILED", "SKIPPED", "PROFILE_ONLY"), "missing run status")
                if entry["status"] == "PROFILE_ONLY":
                    require(control is None and any(row["run"] == idx for row in plan.get("profiles", [])),
                            "profile-only run requires an independent local projection")
                write_line(out, dict(record, status=entry["status"]))
                continue
            run, sha = _read_run(base, entry)
            require(run.get("status") == "OK" and run.get("run_id") and run["run_id"] not in ids, "invalid or duplicate run")
            ids.add(run["run_id"])
            require(run.get("residency_arm", arm) == arm, "different residency arm")
            if control:
                name = entry["round"] + "-" + arm
                require(run["residency_arm"] == arm and run["capture_id"] == digest(encode([p, name]).encode())
                        and run["layer_trace_enabled"] is p["diagnostic"] and ("layers" in entry) is p["diagnostic"],
                        "foreign capture or missing diagnostic trace")
                require(not p.get("system_interval_ms") or "system" in entry, "missing planned system observation")
            if "residency_arm" in run:
                host = arm in ("hbm", "pinned")
                expected = ("local", "local", arm) if host else (
                    "datasystem", "required" if arm == "required" else "staged", None)
                require(run.get("device") == "cuda" and
                        (run["backend"], run["mode"], run.get("local_memory")) == expected,
                        "residency arm and reported route differ")
                if arm == "hbm":
                    require(run["data"]["miss_rows"] == run["data"]["selected_onload_bytes"] == 0,
                            "HBM history cannot include host onload")
                if arm == "pinned":
                    require(run.get("local_copy") == run["data"]["local_copy"] and
                            run["data"]["local_backing"] == "pinned", "pinned source path mismatch")
            if entry["round"] in ROUNDS:
                require(run["verify"] is (entry["round"] == "check"), "timing and check confused")
            summary = run_summary(run)
            write_line(out, dict(record, status="OK", sha256=sha, arm_attested="residency_arm" in run,
                                 layer_trace_enabled=run.get("layer_trace_enabled", False) is True, **summary))
            n = run["workload"]["requests"] * ((run["workload"]["steps"] + 63) // 64)
            jobs.append(dict(run=idx, kind="requests", population=n, score="max_gap_ms", sha256=sha))
            if "layers" in entry:
                n = sum(run["replay"]["batches_by_size"].values()) * run["workload"]["layers"]
                jobs.append(dict(run=idx, kind="layers", population=n, score="onload_ns", replay_sha256=sha))
                if "system" in entry:
                    path = regular(source(base, entry["system"]))
                    with path.open("rb") as f:
                        count = sum(1 for _ in f) - 1
                    require(1 <= count <= 4096, "invalid system sample count")
                    jobs.append(dict(run=idx, kind="profile", tool="sched", role="a-client", layers=n,
                                     population=count, score="peak_attention_ns", clock="relative_ns",
                                     lost=None, replay_sha256=sha, system=True,
                                     expected_interval_ms=p.get("system_interval_ms") if control else None))

    for profile_idx, profile in enumerate(plan.get("profiles", [])):
        require(profile["tool"] in TOOLS and profile["role"] in ROLES and profile["score"] in PROFILE_NUMBERS
                and profile["clock"] in ("monotonic_ns", "relative_ns", "aggregate", "unmatched")
                and type(profile["run"]) is int and 1 <= profile["run"] <= len(plan["runs"]),
                "invalid profiler identity or association")
        meta = {k: profile[k] for k in ("run", "tool", "role", "score", "clock", "lost", "population")}
        require(type(meta["population"]) is int and meta["population"] > 0 and
                (meta["lost"] is None or type(meta["lost"]) is int and meta["lost"] >= 0),
                "missing profile denominator or loss status")
        if "raw_sha256" in profile:
            require(DIGEST.fullmatch(profile["raw_sha256"]), "invalid source digest")
            meta["raw_sha256"] = profile["raw_sha256"]
        jobs.append(dict(meta, kind="profile", profile=profile_idx))
    require(0 < len(jobs) <= MAX_LINES, "no samples or too many sources")
    samples = sources = 0
    with ExitStack() as stack:
        index = stack.enter_context(output(dest / "sources.jsonl"))
        current = None

        def emit(src, pos, how, row):
            nonlocal current, samples
            if samples % MAX_LINES == 0:
                current = stack.enter_context(output(dest / f"samples-{1 + samples // MAX_LINES:02d}.jsonl"))
            write_line(current, dict(source=src, ordinal=pos, selection=how, **row))
            samples += 1

        limits = quotas([j["population"] for j in jobs], budget)
        for job, limit in zip(jobs, limits):
            sources += 1
            job["source"] = sources
            sampler = Sampler(job, limit, emit)
            entry = plan["runs"][job["run"] - 1]
            if job.get("system"):
                run, sha = _read_run(base, entry)
                require(sha == job["replay_sha256"], "system replay changed during review")
                system_rows(source(base, entry["system"]), job, run, sampler.pick)
            elif job["kind"] == "profile":
                profile = plan["profiles"][job.pop("profile")]
                for _, row in stream(source(base, profile["path"]), job):
                    sampler.pick(*profile_row(row, job["score"]))
            else:
                run, sha = _read_run(base, entry)
                require(sha == job.get("replay_sha256", job.get("sha256")), "run changed during review")
                if job["kind"] == "requests":
                    for score, row in request_rows(run):
                        sampler.pick(score, row)
                else:
                    layer_rows(source(base, entry["layers"]), job, run, sampler.pick)
            sampler.finish()
            write_line(index, job)
    return samples


def assemble(plan_path, dest):
    raw = regular(plan_path).read_bytes()
    plan = strict_json(raw)
    require(plan["schema"] == 1 and 0 < len(plan["runs"]) <= MAX_LINES, "invalid plan or run count")
    reviews = plan.get("reviewed", [])
    maximum = plan.get("max_files", MAX_FILES)
    require(type(maximum) is int and 4 <= maximum <= MAX_FILES, "invalid local file budget")
    require(len(reviews) <= maximum - 4, "too many reviewed files")
    revisions = plan.get("revisions", {})
    require(set(revisions) <= {"onload_tests", "datasystem", "vllm", "sglang", "plugin"} and
            all(re.fullmatch("[0-9a-f]{7,64}", ref) for ref in revisions.values()), "invalid code revision")
    base = plan_path.parent
    for i, review in enumerate(reviews, 1):
        require(review["kind"] in REVIEW, "unknown reviewed text type")
        suffix = "patch" if review["kind"] == "patch" else "md"
        path = regular(source(base, review["path"]))
        info = inventory(path)
        require(info["sha256"] == review.get("sha256"), "reviewed document changed or lacks approval digest")
        with output(dest / f"review-{i:02d}-{review['kind']}.{suffix}") as f:
            data = path.read_bytes()
            require(digest(data) == info["sha256"], "reviewed text changed during build")
            f.write(data)
    n = build_records(plan, base, dest, (maximum - len(reviews) - 3) * MAX_LINES)
    files = {p.name: inventory(p) for p in sorted(dest.iterdir())}
    manifest = dict(schema=1, policy="local-only", max_files=maximum, plan_sha256=digest(raw), revisions=revisions,
                    runs=len(plan["runs"]), samples=n, files=files)
    with output(dest / "manifest.json") as f:
        f.write((json.dumps(manifest, indent=2, sort_keys=True) + "\n").encode())
    inventory(dest / "manifest.json")
    return manifest


def directory(path):
    require(not path.is_symlink() and path.is_dir(), "expected a private local directory")
    require(path.stat().st_mode & 0o077 == 0, "review directory must be private")


def build(plan, out):
    require(not out.exists() and not out.is_symlink(), "use a new private output directory")
    with TemporaryDirectory(prefix=".field-", dir=out.parent) as temp:
        staging = Path(temp) / "review"
        staging.mkdir(mode=0o700)
        manifest = assemble(plan, staging)
        staging.rename(out)
    return manifest


def verify(out, plan=None):
    directory(out)
    paths = sorted(out.iterdir())
    require(1 < len(paths) <= MAX_FILES and all(p.lstat().st_mode & 0o077 == 0 for p in paths),
            "file count or private permissions violated")
    manifest_path = out / "manifest.json"
    inventory(manifest_path)
    manifest = strict_json(manifest_path.read_bytes())
    require(manifest.get("schema") == 1 and manifest.get("policy") == "local-only", "unknown archive policy")
    require(type(manifest.get("max_files")) is int and len(paths) <= manifest["max_files"] <= MAX_FILES,
            "declared file budget violated")
    files = manifest["files"]
    require({p.name for p in paths} == set(files) | {"manifest.json"}
            and {"runs.jsonl", "sources.jsonl"} <= set(files), "unexpected or absent artifact")
    for path in paths:
        if path != manifest_path:
            require(NAME.fullmatch(path.name) and inventory(path) == files[path.name], "file digest or size mismatch")
    require(files["runs.jsonl"]["lines"] == manifest["runs"] and
            sum(info["lines"] for k, info in files.items() if k.startswith("samples-")) == manifest["samples"],
            "manifest totals differ")
    if plan is not None:
        with TemporaryDirectory(prefix=".recheck-", dir=out.parent) as temp:
            expected = assemble(plan, Path(temp))
            require(manifest == expected, "retained evidence differs from selected inputs")
    return manifest


def make_plan(plan, matrices, max_files=None):
    if max_files is not None:
        require(4 <= max_files <= MAX_FILES, "invalid local file budget")
    runs, controls = [], []
    for i, matrix in enumerate(matrices, 1):
        root = source(plan.parent, matrix)
        require(root.is_dir(), "missing matrix directory")
        control = root / "plan.json"
        if control.exists():
            p = matrix_plan(control)
            controls.append(dict(matrix=i, path=str(control.relative_to(plan.parent)), plan_id=digest(encode(p).encode())))
            jobs = p["jobs"]
        else:
            jobs = [(phase, arm) for phase in ROUNDS[:4] for arm in ARMS]
        for phase, arm in jobs:
            stem = root / f"{phase}-{arm}"
            replay, trace = stem.with_suffix(".json"), stem.with_suffix(".jsonl")
            record = dict(matrix=i, round=phase, arm=arm)
            if replay.exists():
                record["replay"] = str(replay.relative_to(plan.parent))
                if trace.exists():
                    record["layers"] = str(trace.relative_to(plan.parent))
                    observer = stem.with_suffix(".system.jsonl")
                    if observer.exists():
                        record["system"] = str(observer.relative_to(plan.parent))
            else:
                record["status"] = "MISSING"
            runs.append(record)
    document = dict(schema=1, runs=runs, matrices=controls, profiles=[], reviewed=[], revisions={})
    if max_files is not None:
        document["max_files"] = max_files
    with output(plan) as f:
        f.write((json.dumps(document, indent=2) + "\n").encode())
    return len(runs)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("plan", "build", "verify"):
        cmd = sub.add_parser(name)
        cmd.add_argument("--plan", type=Path, required=name != "verify")
        if name == "plan":
            cmd.add_argument("--matrix", action="append", required=True)
            cmd.add_argument("--max-files", type=int)
        else:
            cmd.add_argument("--out", type=Path, required=True)
    a = parser.parse_args(argv)
    try:
        if a.command == "plan":
            print(encode(dict(status="PLAN", runs=make_plan(a.plan, a.matrix, a.max_files))))
            return 0
        manifest = build(a.plan, a.out) if a.command == "build" else verify(a.out, a.plan)
        print(encode(dict(status="LOCAL_REVIEW", mode=a.command, source_rechecked=a.command == "verify" and bool(a.plan),
                          runs=manifest["runs"], files=1 + len(manifest["files"]), samples=manifest["samples"],
                          manifest_sha256=digest((a.out / "manifest.json").read_bytes()))))
        return 0
    except (OSError, ValueError, KeyError, TypeError, OverflowError, IndexError, AttributeError, RecursionError) as exc:
        reason = str(exc) if isinstance(exc, Rejected) else type(exc).__name__
        print(encode(dict(status="REJECTED", reason=reason)), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
