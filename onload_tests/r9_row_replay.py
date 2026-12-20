"""Exercise actual R9 staged RowCache on the reconstructed R4 synthetic prefill misses."""

import argparse
from collections import Counter
from hashlib import sha256, shake_128
import json
from unittest.mock import patch

import numpy as np

from hisparse_onload import PageTransfer, ReadPolicy, RowLayout
from hisparse_onload.testing import load_test_sdk
from .r9_row_history import BATCHES_PER_WAVE, BATCH_SIZE, PAGE_ROWS, ROW_BYTES, SPEC, replay
from .staged_c4_probe import _PackedKV


_LAYOUT = RowLayout.linear(PAGE_ROWS, ROW_BYTES)
_TARGET = RowLayout.linear(2 * BATCH_SIZE * SPEC.topk + 1, ROW_BYTES)
_PAGES = SPEC.context_rows // PAGE_ROWS
_PER_WAVE = _PAGES * BATCH_SIZE * SPEC.layers


def _zeros(size):
    return np.zeros(size, np.uint8)


def _open(sdk, mode, config):
    shared = dict(namespace="r4rows", integrity_mode="standard", profile=True)
    if mode == "pull":
        from . import r9_pull_loopback as loop

        def larger(cls):
            return lambda *a, **kw: cls(*a, **dict(kw, max_entries=_PER_WAVE))

        client = loop.PoolKV()
        owner = sdk.HiSparseStore(client, 4 << 20, **shared)
        reader = sdk.HiSparseStore(client, 4 << 20, **shared)
        with patch.object(loop, "OwnerReadPool", larger(loop.OwnerReadPool)), \
                patch.object(loop, "ReadPoolImports", larger(loop.ReadPoolImports)):
            link = loop.Loopback(client, owner, staging=_zeros(config["capacity_bytes"]))
        reader._hisparse_pull, reader._hisparse_pull_foreground = link.tx, True
    else:
        client, link = _PackedKV(), None
        owner = reader = sdk.HiSparseStore(client, 4 << 20, packed_intervals=True, **shared)
    with patch("hisparse_onload.row_cache.allocate_slab", _zeros):
        tx = PageTransfer(reader, profile=True, read_policy=ReadPolicy("exact"), row_cache=config)
    return client, owner, tx, link


def _issue(tx, refs, payload, batch, ordinal, digest):
    dst = bytearray([0xa5 if ordinal % 2 else 0x5a]) * _TARGET.page_bytes
    expected = dst.copy()
    requests, slot = [], 1
    for key, rows in batch.items():
        pairs = []
        for row in rows:
            pairs.append((row, slot))
            start = row * ROW_BYTES
            expected[slot * ROW_BYTES:(slot+1) * ROW_BYTES] = payload[key][start:start+ROW_BYTES]
            slot += 2
        requests.append((refs[key], dst, _LAYOUT, _TARGET, pairs))
    tx.gather_batch(iter(requests))
    if dst != expected:
        raise AssertionError(f"wrong KV row or guard at layer batch {ordinal}")
    digest.update(dst)


def run(trace, *, mode="packed", kib=256, threshold=1, protected=75):
    if mode not in ("packed", "pull"):
        raise ValueError("unknown row replay mode")
    sdk = load_test_sdk()
    config = dict(capacity_bytes=kib * 1024, slot_bytes=ROW_BYTES, admission_hits=threshold,
                  protected_percent=protected)
    digest, total = sha256(), Counter()
    peak = 0
    for start in range(0, len(trace.batches), BATCHES_PER_WAVE):
        client, owner, tx, link = _open(sdk, mode, config)
        first = start // BATCHES_PER_WAVE * BATCH_SIZE
        payload = {(r, layer, p): shake_128(f"{r}/{layer}/{p}".encode()).digest(_LAYOUT.page_bytes)
                   for r in range(first, first+BATCH_SIZE) for layer in range(SPEC.layers) for p in range(_PAGES)}
        refs = {k: owner.put("r%d-l%d-p%d" % k, raw) for k, raw in payload.items()}
        release = tx.retain_read_cache(refs.values())
        baseline = owner.profile_snapshot()
        controls = link.counters.copy() if link else {}
        for i, batch in enumerate(trace.batches[start:start + BATCHES_PER_WAVE], start):
            _issue(tx, refs, payload, batch, i, digest)
        data = tx.stats()
        if link:
            if owner.profile_snapshot() != baseline or any(link.counters[k] != controls[k]
                                                          for k in ("prepare", "imports", "retire")):
                raise AssertionError("unexpected steady READ control traffic")
            if data.get("pull_staged_wrs", 0) != data.get("pull_staged_completions", 0):
                raise AssertionError("unmatched completion")
            cold = data.get("pull_staged_bytes", 0)
        else:
            after = owner.profile_snapshot()
            cold = after.get("materialized_bytes", 0) - baseline.get("materialized_bytes", 0)
            if cold != data.get("row_sdk_copy_bytes", 0):
                raise AssertionError("packed materialization mismatch")
        if (cold + data["row_unique_hit_bytes"] != data["row_unique_bytes"]
                or data["row_resident_slot_bytes"] + data["row_scratch_slots"] * ROW_BYTES > kib * 1024
                or data["row_unique"] != data["row_requests"]):
            raise AssertionError("payload or capacity accounting mismatch")
        peak = max(peak, data["row_resident_slot_bytes"])
        total.update({k: data.get(k, 0) for k in ("row_batches", "row_requests", "row_hits", "row_full_hit_batches",
                                                  "row_partial_batches", "row_evictions", "row_fill_bytes",
                                                  "row_sdk_copy_bytes", "row_distant", "row_transient",
                                                  "pull_staged_wrs", "pull_staged_posts")})
        total["cold_bytes"] += cold
        release()
        drained = tx.stats()
        if any(drained[k] for k in ("row_resident", "row_resident_pages", "row_history_entries", "row_inflight")):
            raise AssertionError("uncleared admission")
        tx.close_reads()
        owner.purge_offline([ref.op_id for ref in refs.values()])
        if client.objects or owner.window_used or tx.store.window_used:
            raise AssertionError("unreclaimed objects or SDK window")
    if total["row_requests"] != trace.summary()["prefill_rows"] or total["row_batches"] != len(trace.batches):
        raise AssertionError("incomplete trace")
    return dict(route=mode, capacity_kib=kib, admission_hits=threshold, protected_percent=protected,
                resident_bytes_at_wave_end_max=peak, scratch_slots=data["row_scratch_slots"],
                output_sha256=digest.hexdigest(), guards_verified=True, released=True,
                physical_transport_verified=False, **total)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", nargs="+", choices=("packed", "pull"), default=["packed"])
    parser.add_argument("--kib", type=int, nargs="+", choices=(64, 256), default=[256])
    parser.add_argument("--threshold", type=int, nargs="+", choices=(1, 2), default=[1])
    parser.add_argument("--protected", type=int, nargs="+", choices=(0, 75), default=[75])
    args = parser.parse_args()
    trace = replay()
    outputs = set()
    for mode in args.mode:
        for kib in args.kib:
            for threshold in args.threshold:
                for protected in args.protected:
                    result = run(trace, mode=mode, kib=kib, threshold=threshold, protected=protected)
                    outputs.add(result["output_sha256"])
                    if len(outputs) != 1:
                        raise AssertionError("cache policy changed the output")
                    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
