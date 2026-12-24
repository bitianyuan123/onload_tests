"""Check logical and packed coordinates against actual page tables and CPU copies."""

import csv
import hashlib
import os
import sys
from collections import defaultdict
from pathlib import Path
from unittest.mock import patch

from hisparse_onload import PageTransfer

from capture_cpu import MockEndpoint, driver, load, run


def observe(sdk, framework, mode):
    is_vllm = framework == "vllm"
    adapter = driver.Vllm if is_vllm else driver.Sglang
    gather = adapter.gather
    submit = MockEndpoint.native_read_intervals
    copy = PageTransfer._copy_leases
    per_key = defaultdict(list)
    positions = {}
    records = []
    steps = iter(enumerate(driver.trace(8, True), 1))
    width = driver.WIDTH

    def intervals(client, mode, intervals, *, trusted):
        for key, start, size in intervals:
            per_key[key].append((start, size))
        return submit(client, mode, intervals, trusted=trusted)

    def inspect(transfer, leases, items, *args):
        for lease, item in zip(leases, items, strict=True):
            ref, _, layout, _, pairs = item
            actual = tuple(getattr(lease, "ranges", ((0, ref.size),)))
            assert actual == tuple(per_key[ref.key])
            for row, dest in pairs:
                start = row * width
                offset = (
                    layout.mapping.offset(start, width)
                    if hasattr(layout, "mapping")
                    else start
                )
                lo, size = next(
                    (x, n) for x, n in actual if x <= start and start + width <= x + n
                )
                assert dest not in positions
                positions[dest] = (
                    ref,
                    row,
                    lo,
                    size,
                    offset,
                    bytes(lease.view[offset : offset + width]),
                )
        return copy(transfer, leases, items, *args)

    def trace_batch(instance, plan):
        step, selection = next(steps)
        positions.clear()
        per_key.clear()
        gather(instance, plan)
        target = instance.target if is_vllm else instance.source.kv_layers[0]
        target = target.view(-1, width)
        expected = {
            slot + r * driver.HOT_STRIDE
            for r in range(2)
            for _, slot in selection.misses
        }
        assert positions.keys() == expected
        for request in range(2):
            for rank, (p, slot) in enumerate(
                zip(selection.selected, selection.slots, strict=True)
            ):
                d = request * driver.HOT_STRIDE + slot
                raw = target[d].numpy().tobytes()
                row = {
                    "step": step,
                    "request": request,
                    "rank": rank,
                    "p": p,
                    "d": d,
                    "state": "miss" if d in expected else "hit",
                    "block": None,
                    "page_row": None,
                    "range_start": None,
                    "range_size": None,
                    "compact": None,
                    "sha256": hashlib.sha256(raw).hexdigest(),
                }
                if d in expected:
                    ref, i, start, n, offset, src = positions[d]
                    if is_vllm:
                        block, index = divmod(
                            driver.source_base(request) + p, driver.ROWS
                        )
                        page = instance.source.pages[block]
                        assert page.valid & (1 << index)
                        bound = page.ref
                    else:
                        block, index = divmod(p, driver.ROWS)
                        bound = instance.requests[request].pages[0, block][1]
                    assert ref == bound and i == index and raw == src
                    row.update(
                        block=block,
                        page_row=index,
                        range_start=start,
                        range_size=n,
                        compact=offset,
                    )
                if step <= 2 and p in (427, 430, 438, 439, 390):
                    records.append(row)

    with (
        patch.object(MockEndpoint, "native_read_intervals", intervals),
        patch.object(PageTransfer, "_copy_leases", inspect),
        patch.object(adapter, "gather", trace_batch),
    ):
        run(sdk, framework, mode, 0)
    assert {r["step"] for r in records} == {1, 2}
    return records


if __name__ == "__main__":
    if any(k.startswith("HISPARSE_") and v for k, v in os.environ.items()):
        raise SystemExit("Run without HISPARSE_* overrides")
    sdk = load(
        "native_sdk",
        Path(os.environ["HS_NATIVE_SDK"]) / "python/yr/datasystem/hisparse.py",
    )
    writer = None
    with patch.dict(
        os.environ, HISPARSE_SCOPED_READS="1", HISPARSE_READ_POLICY="exact"
    ):
        for framework in ("vllm", "sglang"):
            rows = observe(sdk, framework, "worker")
            assert observe(sdk, framework, "client") == rows
            if writer is None:
                writer = csv.DictWriter(
                    sys.stdout, ["framework", *rows[0]], lineterminator="\n"
                )
                writer.writeheader()
            writer.writerows(dict(framework=framework, **r) for r in rows)
