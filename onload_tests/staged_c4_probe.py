"""Synthetic post-TopK staged C4 gather, with a packed SDK fixture or a DataSystem session."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import random
import struct
from time import perf_counter_ns, thread_time_ns
from uuid import uuid4

from hisparse_onload import DrainError, PageTransfer, RowLayout, Segment, open_store
from hisparse_onload.batch_groups import gather_scoped
from hisparse_onload.ops import _quarantined
from hisparse_onload.testing import Buffer, load_test_sdk
from .owner_hint_bench import _latency
from .residency_counters import STAGED_GAUGES
from .sparse_layouts import _IntervalKV
from .sparse_probe import ProbeError, Unsupported, _packed_requested, _placement, _verify_mode


_C4 = RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8)))
_PAGES, _ROWS, _HOT = 28, 108, 512
_SELECTED = _ROWS * 584
_GUARD = b"\xa5" * (9 * _C4.page_bytes)
_PATTERNS = ("fixed", "shift", "switch")


class _PackedReply(list):
    native_calls = 1

    def compact_view(self, start, count):
        return b"".join(buf.data for buf in self[start:start+count])


class _PackedKV(_IntervalKV):
    packed_intervals = False

    def supports_packed_intervals(self):
        return True

    def supports_exact_packed_intervals(self):
        return True

    def set_packed_intervals(self, enabled):
        self.packed_intervals = enabled

    def read_intervals(self, requests):
        if not self.packed_intervals:
            return super().read_intervals(requests)
        return _PackedReply(Buffer(self.objects[key][start:start+n]) for key, start, n in requests)


def _open(config, owner_id, consumer_id):
    options = {} if config is None else dict(config)
    if "packed_intervals" not in options and "HISPARSE_PACKED_INTERVALS" not in os.environ:
        options["packed_intervals"] = True
    packed = _packed_requested(options)
    if owner_id is not None or consumer_id is not None:
        if (config is None or not owner_id or not consumer_id or not owner_id.strip() or not consumer_id.strip()
                or owner_id == consumer_id or options.get("expected_owner_id") not in (None, owner_id)):
            raise ProbeError("use --config and distinct owner and consumer worker IDs together")
        options["expected_owner_id"] = owner_id
    if config is None:
        store = load_test_sdk().HiSparseStore(_PackedKV(), 4 << 20, profile=True, packed_intervals=packed)
    else:
        if options.get("backend", "datasystem") != "datasystem":
            raise ProbeError("staged C4 probe requires DataSystem")
        if owner_id is not None:
            endpoints = [(options.get(k, {}).get("host"), options.get(k, {}).get("port")) for k in ("owner", "local")]
            if not all(all(ep) for ep in endpoints) or endpoints[0] == endpoints[1]:
                raise ProbeError("placement checks require distinct owner and local endpoints")
        options.update(namespace="staged-c4-" + uuid4().hex, durable=False, profile=True,
                       rh2d_mode="staged", packed_intervals=packed)
        options.pop("candidate_journal_dir", None)
        store = open_store(options, host_only=True)
    _verify_mode(store, packed)
    if store.rh2d_mode != "staged" or store.window_bytes < _C4.page_bytes:
        raise ProbeError("expected staged mode and space for at least one C4 page")
    return store


def _trace(seed):
    rng = random.Random(seed)
    slots = iter(rng.sample(range(_HOT), _ROWS))
    # Match the aggregate row-count histogram without copying any page IDs, offsets or targets.
    counts = [1]*7 + [2]*5 + [3]*4 + [4]*4 + [5, 6, 6, 7, 7, 8, 10, 14]
    rng.shuffle(counts)
    return tuple(tuple((row, next(slots)) for row in rng.sample(range(64), n)) for n in counts)


def _plan(trace, pattern, step):
    first = _PAGES * ((step // 2) % 2) if pattern == "switch" else 0
    shift = step % 64 if pattern == "shift" else 0
    return [(first + i, [((row + shift) % 64, slot) for row, slot in pairs]) for i, pairs in enumerate(trace)]


def _expected(plan, pages):
    # Independent byte oracle. The newest slot (512), other hot rows and every page tail must survive.
    result = bytearray(_GUARD)
    for i, pairs in plan:
        for row, slot in pairs:
            block, offset = divmod(slot, 64)
            for start, width in ((0, 576), (36864, 8)):
                source = start + row * width
                dest = block * 37440 + start + offset * width
                result[dest:dest+width] = pages[i][source:source+width]
    return result


def _destination(device):
    if device == "cpu":
        return bytearray(_GUARD), None
    if device != "cuda":
        raise ProbeError("device must be cpu or cuda")
    try:
        import torch
    except ImportError as exc:
        raise Unsupported("PyTorch CUDA unavailable") from exc
    if not torch.cuda.is_available():
        raise Unsupported("CUDA unavailable")
    return torch.empty(len(_GUARD), dtype=torch.uint8, device="cuda"), torch.cuda.current_stream()


def _delta(before, after):
    return {k: after.get(k, 0) if k in STAGED_GAUGES else after.get(k, 0) - before.get(k, 0)
            for k in before.keys() | after.keys()
            if k in STAGED_GAUGES or k.startswith("read_") or k == "materialized_bytes"
            or before.get(k, 0) != after.get(k, 0)}


def probe(config=None, owner_id=None, consumer_id=None, *, pattern="fixed", device="cpu", private_scopes=False,
          warmup=4, iterations=32, seed=917):
    for name, n, lo, hi in (("warmup", warmup, 0, 100000), ("iterations", iterations, 1, 1000000),
                            ("seed", seed, 0, 2**63-1)):
        if type(n) is not int or not lo <= n <= hi:
            raise ProbeError(f"{name} must be an integer in {lo}..{hi}")
    if pattern not in _PATTERNS or type(private_scopes) is not bool:
        raise ProbeError("invalid C4 pattern or scope mode")
    dst, stream = _destination(device)
    store = _open(config, owner_id, consumer_id)
    trace = _trace(seed)
    rng = random.Random(seed)
    pages = [rng.randbytes(_C4.page_bytes) for _ in range(_PAGES * (2 if pattern == "switch" else 1))]
    identity, outputs = hashlib.sha256(), hashlib.sha256()
    for page in pages:
        identity.update(page)
    elapsed, cpu, warm = [], [], []
    with ExitStack() as stack:
        requests = []
        for _ in range(_PAGES if private_scopes else 1):
            request = store.private_request()
            stack.callback(request.close)
            requests.append(request)
        tx = PageTransfer(store if private_scopes else requests[0].store, profile=True)
        stack.callback(tx.clear_staged_cache)
        transfers = [tx.for_store(r.store) for r in requests] if private_scopes else [tx]
        refs = [requests[i % len(requests)].put(f"page-{i}", page) for i, page in enumerate(pages)]
        if len({ref.key for ref in refs}) != len(pages):
            raise ProbeError("expected distinct immutable objects")

        def replicas(initial):
            if owner_id is None:
                return None
            return sum(_placement(r.store, refs[i::len(requests)], owner_id, consumer_id, initial=initial)
                       for i, r in enumerate(requests))

        before_replicas = replicas(True)
        for step in range(-warmup, iterations):
            if step == 0:
                warm_replicas = replicas(False) if warmup else before_replicas
                baseline = tx.stats(), store.profile_snapshot()
            plan = _plan(trace, pattern, step)
            items = [(refs[i], dst, _C4, _C4, pairs) for i, pairs in plan]
            if private_scopes:
                scoped = [(transfers[i % len(transfers)], f"req-{i % len(transfers)}", item)
                          for (i, _), item in zip(plan, items, strict=True)]
            if stream is None:
                dst[:] = _GUARD
            else:
                dst.fill_(0xa5)
                stream.synchronize()
            start_cpu = thread_time_ns()
            start = perf_counter_ns()
            try:
                if private_scopes:
                    gather_scoped(scoped, stream=stream)
                else:
                    tx.gather_batch(items, stream=stream)
            except DrainError:
                _quarantined.append((stack.pop_all(), tx, dst))
                raise
            wall_ns = perf_counter_ns() - start
            cpu_ns = thread_time_ns() - start_cpu
            actual = dst if stream is None else dst.cpu().numpy().tobytes()
            if actual != _expected(plan, pages):
                raise ProbeError(f"C4 value, scale or guard mismatch at step {step}")
            if step < 0:
                warm.append(wall_ns)
                continue
            elapsed.append(wall_ns)
            cpu.append(cpu_ns)
            for i, pairs in plan:
                for row, slot in pairs:
                    identity.update(struct.pack("<BBH", i, row, slot))
            outputs.update(actual)
        transfer = _delta(baseline[0], tx.stats())
        sdk = _delta(baseline[1], store.profile_snapshot())
        after_replicas = replicas(False)
    if store.window_used:
        raise ProbeError("undrained staged read window")
    return dict(status="VERIFIED", evidence="synthetic_post_topk_gather_only", device=device,
                backend="datasystem" if config is not None else "sdk_fixture", route="staged",
                policy=tx.read_policy.mode, integrity=store.integrity_mode, packed_intervals=store.packed_intervals,
                acquire_pages=tx.acquire_pages, submit_pages=tx.submit_pages, pack_reads=tx.pack_reads,
                cache_admission_hits=int(os.getenv("HISPARSE_STAGED_CACHE_ADMISSION_HITS", "1")),
                cache_entries=tx.staged_cache.limit if tx.staged_cache is not None else None,
                pattern=pattern, seed=seed, private_scopes=private_scopes, scoped_reads=tx.scoped_reads,
                warmup=warmup, iterations=iterations, workload_sha256=identity.hexdigest(),
                output_sha256=outputs.hexdigest(), page_bytes=_C4.page_bytes, pages_per_step=_PAGES,
                selected_rows_per_step=_ROWS, selected_bytes_per_step=_SELECTED, objects=len(pages),
                guard_bytes_per_step=len(_GUARD)-_SELECTED, verified_steps=warmup + iterations,
                consumer_replicas_before=before_replicas, consumer_replicas_after_warmup=warm_replicas,
                consumer_replicas_after=after_replicas,
                window_bytes=store.window_bytes, peak_window_bytes=store.peak_window_bytes, window_used=store.window_used,
                transfer=transfer, sdk=sdk, sdk_materialized_per_selected=sdk.get("materialized_bytes", 0)
                / (iterations * _SELECTED), quantile="nearest_rank", warmup_wall_ns=_latency(warm) if warm else None,
                wall_ns=_latency(elapsed), thread_cpu_ns=_latency(cpu))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--owner-id")
    parser.add_argument("--consumer-id")
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    parser.add_argument("--pattern", choices=_PATTERNS, default="fixed")
    parser.add_argument("--private-scopes", action="store_true")
    for key, default in (("warmup", 4), ("iterations", 32), ("seed", 917)):
        parser.add_argument("--" + key, type=int, default=default)
    parser.add_argument("--output", type=Path)
    args = vars(parser.parse_args(argv))
    output, config = args.pop("output"), args.pop("config")
    if output and output.exists():
        parser.error("choose a new report path")
    try:
        report = probe(json.loads(config.read_bytes()) if config else None, **args)
        status = 0
    except Unsupported as exc:
        report, status = dict(status="BLOCKED", reason=str(exc)), 77
    except Exception as exc:
        report, status = dict(status="FAILED", reason=str(exc) if isinstance(exc, ProbeError) else type(exc).__name__), 1
    line = json.dumps(report, sort_keys=True, allow_nan=False)
    if output:
        with output.open("x", encoding="utf-8") as out:
            print(line, file=out)
    else:
        print(line)
    return status


if __name__ == "__main__":
    raise SystemExit(main())
