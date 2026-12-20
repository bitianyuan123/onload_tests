"""Controlled locality counterexamples. CPU DMA and CUDA stand-ins, deterministic fill barriers."""

from hashlib import sha256
import json
from unittest.mock import patch

import numpy as np

from hisparse_onload import PageTransfer, ReadPolicy
from hisparse_onload.host_cache import HostPageCache
from .r9_pull_loopback import _C4, direct_mock, setup


def run(pattern, mode, steps=128):
    if pattern not in ("sticky", "rotate") or mode not in ("direct", "pages", "rows"):
        raise ValueError("unknown scenario")
    channel, tx, refs = setup("required", objects=8)
    capacity = 81920
    options = dict(rate_bytes_per_sec=1 << 30, burst_bytes=capacity, max_pending_bytes=capacity)
    if mode == "pages":
        cache = HostPageCache(capacity, pin_memory=False, register_with=tx.store, max_pending=8,
                              background_read=options)
        tx = PageTransfer(tx.store, profile=True, host_cache=cache, group_lookahead=False,
                          read_policy=ReadPolicy("exact"), allow_required_hits=True)
    elif mode == "rows":
        with patch("hisparse_onload.row_cache.allocate_slab", side_effect=lambda n: np.empty(n, np.uint8)):
            tx = PageTransfer(tx.store, profile=True, read_policy=ReadPolicy("exact"),
                              row_cache=dict(capacity_bytes=capacity, slot_bytes=584, background_read=options))
    release = tx.retain_read_cache(refs)
    before = channel.counters.copy()
    digest = sha256()
    dst = bytearray(_C4.page_bytes)
    total = 0
    with direct_mock():
        for step in range(steps):
            dst[:] = bytes([0xa5 if step % 2 else 0x5a])*len(dst)
            expected = dst.copy()
            items = []
            for i, ref in enumerate(refs):
                rows = [(i+step) % 64] if pattern == "rotate" else [i]
                if pattern == "sticky" and step % 4 != 3:
                    rows.append(8 + (i + step) % 56)
                pairs = [(r, 3*i + j) for j, r in enumerate(rows)]
                items.append((ref, dst, _C4, _C4, pairs))
                for row, dest in pairs:
                    total += 584
                    for seg in _C4.segments:
                        a, b = seg.offset + row*seg.stride, seg.offset + dest*seg.stride
                        expected[b:b+seg.length] = channel.kv.objects[ref.key][a:a+seg.length].tobytes()
            tx.gather_batch(items)
            if mode != "direct":
                (tx.row_cache or tx.host_cache).wait_prefetch()
            if dst != expected:
                raise AssertionError("C4 value/scale or guard corruption")
            digest.update(dst)
    stats = tx.stats()
    fg = stats.get("pull_gpu_bytes", 0)
    bg = stats.get("pull_fill_bytes", 0)
    if (fg + stats.get("read_host_cache_selected_bytes", 0) != total
            or any(channel.counters[k] != before[k] for k in ("prepare", "retire", "imports"))):
        raise AssertionError("unexpected cold data or control calls")
    release()
    tx.close_reads()
    channel.store.purge_offline([ref.op_id for ref in refs])
    if channel.kv.objects or channel.store.window_used or tx.store.window_used:
        raise AssertionError("leaked object or read window")
    return dict(pattern=pattern, mode=mode, steps=steps, requests=total//584, hits=(total-fg)//584,
                capacity=capacity if mode != "direct" else 0, gpu_read_bytes=fg, fill_read_bytes=bg,
                combined_bytes=fg+bg, output_sha256=digest.hexdigest(), released=True,
                wait_after_each_batch=True, physical_transport_verified=False)


if __name__ == "__main__":
    for name in ("sticky", "rotate"):
        rows = [run(name, path) for path in ("direct", "pages", "rows")]
        if len({r["output_sha256"] for r in rows}) != 1:
            raise AssertionError("unequal outputs")
        for item in rows:
            print(json.dumps(item, sort_keys=True))
