"""Replay one vLLM page source on CPU. Two recorded top-k frames alternate for 128 steps.

The Lab driver prepares misses and checks all selected bytes on every step. No
scheduler, prefix admission, attention, GPU, Worker RPC or physical URMA runs.
Calls and bytes below belong to the Python SDK's simulated KVClient boundary.
Each row counts one request. calls, keys and fresh include old pages read for
writes. gather_* excludes those pages. miss_p selects the appended row on a
write step and the first missing row otherwise. All addresses are byte offsets.
"""

import argparse
import csv
import os
import sys
from collections import Counter, defaultdict
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from hisparse_onload import PageTransfer

from capture_cpu import MockEndpoint, driver, load

STEPS = 128
WIDTH, ROWS = driver.WIDTH, driver.ROWS
PAGE_BYTES = WIDTH * ROWS


def replay(sdk, mode):
    trace = list(driver.trace(STEPS, True))
    counts, observed, seen = Counter(), [], set()
    spans = defaultdict(list)
    rows = []
    result = {}

    def manifests(keys):
        counts["manifest_keys"] += sum(".manifest." in k for k in keys)

    class Endpoint(MockEndpoint):
        def native_read_intervals(self, mode, intervals, *, trusted):
            keys = {key for key, _, _ in intervals}
            counts.update(calls=1, keys=len(keys), fresh=len(keys - seen))
            seen.update(keys)
            size = sum(n for _, _, n in intervals)
            observed.append(size)
            for key, start, n in intervals:
                assert 0 <= start < start + n <= PAGE_BYTES
                spans[key].append((start, n))
            return super().native_read_intervals(mode, intervals, trusted=trusted)

        def get(self, keys):
            manifests(keys)
            return super().get(keys)

        def query_object_sizes(self, keys):
            manifests(keys)
            return super().query_object_sizes(keys)

        def exist(self, keys):
            manifests(keys)
            return super().exist(keys)

        def set_immutable(self, key, value, **kwargs):
            counts["sets"] += 1
            if ".data3." in key:
                counts["written"] += len(value)
            return super().set_immutable(key, value, **kwargs)

        def get_read_only_buffers(self, keys):
            counts["verify"] += sum(len(self.objects[k]) for k in keys)
            return super().get_read_only_buffers(keys)

    a, b = Endpoint(), Endpoint()
    a.objects = b.objects
    store = sdk.HiSparseStore(
        a,
        8 << 20,
        owner_client=b,
        profile=True,
        integrity_mode="standard",
        native_read_mode=mode,
        native_read_trusted=mode == "client",
    )
    mirror, gather = driver.Vllm.mirror, driver.Vllm.gather
    copy = PageTransfer._copy_leases
    copied = {}

    def start_history(instance, tensors, start):
        mirror(instance, tensors, start)
        if not start:
            assert len(instance.source.pages) == driver.HISTORY // ROWS
            assert counts["manifest_keys"] == 0 and not observed
            counts.clear()

    def inspect(transfer, leases, items, *args):
        for lease, (ref, _, src, _, pairs) in zip(leases, items, strict=True):
            actual = tuple(lease.ranges)
            assert actual == tuple(spans[ref.key])
            for i, dest in pairs:
                offset = i * WIDTH
                packed = (
                    src.mapping.offset(offset, WIDTH)
                    if hasattr(src, "mapping")
                    else offset
                )
                lo, size = next(
                    (lo, n)
                    for lo, n in actual
                    if lo <= offset and offset + WIDTH <= lo + n
                )
                assert dest not in copied
                copied[dest] = (
                    ref,
                    i,
                    lo,
                    size,
                    packed,
                    bytes(lease.view[packed : packed + WIDTH]),
                )
        return copy(transfer, leases, items, *args)

    def collect(instance, pairs):
        number = len(rows) + 1
        step = trace[number - 1]
        append = int(step.append is not None)
        base_calls, base_bytes = len(observed), sum(observed)
        assert base_bytes == PAGE_BYTES * int(append and number > 4)
        assert counts["written"] == counts["verify"] == append * PAGE_BYTES
        assert counts["sets"] == append * 3
        assert counts["manifest_keys"] == 0
        spans.clear()
        gather(instance, pairs)
        assert counts["manifest_keys"] == 0
        assert counts["calls"] == len(observed) == base_calls + 1
        assert sum(observed) - base_bytes == len(step.misses) * WIDTH
        assert len(step.selected) == len(set(step.selected)) == driver.HOT
        assert set(copied) == {d for _, d in step.misses}
        assert len(copied) == len(step.misses)
        for p, d in step.misses:
            block, i = divmod(driver.source_base(0) + p, ROWS)
            page = instance.source.pages[block]
            assert page.valid & (1 << i)
            assert copied[d][:2] == (page.ref, i)
        hit_p, hit_d = next(
            (
                (p, d)
                for p, d in zip(step.selected, step.slots, strict=True)
                if d not in copied
            ),
            (None, None),
        )
        p, d = step.misses[-1 if append else 0]
        block, i = divmod(driver.source_base(0) + p, ROWS)
        ref, _, lo, n, packed, data = copied[d]
        assert data == instance.target.view(-1, WIDTH)[d].numpy().tobytes()
        assert data == b.objects[ref.key][i * WIDTH : (i + 1) * WIDTH]
        if append:
            assert p == step.append == driver.HISTORY + number // 4 - 1
            assert instance.source.pages[block].valid == (1 << (i + 1)) - 1
        rows.append(
            {
                "step": number,
                "frame": 1 + (number - 1) % 2,
                "request": 0,
                "selected": len(step.selected),
                "hits": len(step.selected) - len(copied),
                "misses": len(copied),
                "hit_p": hit_p,
                "hit_d": hit_d,
                "miss_p": p,
                "logical_page": p // ROWS,
                "block": block,
                "page_row": i,
                "page_offset": i * WIDTH,
                "range_start": lo,
                "range_size": n,
                "compact": packed,
                "d": d,
                "dst_offset": d * WIDTH,
                "calls": counts["calls"],
                "sizes": "+".join(map(str, observed)),
                "keys": counts["keys"],
                "fresh": counts["fresh"],
                "gather_ranges": sum(map(len, spans.values())),
                "gather_bytes": sum(observed) - base_bytes,
                "base_calls": base_calls,
                "base_bytes": base_bytes,
                "append_p": step.append,
                "written_bytes": counts["written"],
                "sets": counts["sets"],
                "verify_bytes": counts["verify"],
                "manifest_keys": counts["manifest_keys"],
            }
        )
        counts.clear()
        observed.clear()
        spans.clear()
        copied.clear()

    params = SimpleNamespace(
        framework="vllm",
        device="cpu",
        mode=mode,
        steps=STEPS,
        warmup=2,
        requests=1,
        seed=4090,
        check="strict",
        writeback="append",
    )
    with (
        patch.object(driver, "store_for", return_value=store),
        patch.object(driver.Vllm, "mirror", start_history),
        patch.object(driver.Vllm, "gather", collect),
        patch.object(PageTransfer, "_copy_leases", inspect),
        patch.object(store, "resolve", wraps=store.resolve) as resolve,
        patch.object(
            store, "resolve_snapshot", wraps=store.resolve_snapshot
        ) as snapshot,
    ):
        driver.run(params, result)
    resolve.assert_not_called()
    snapshot.assert_not_called()
    active, unused = (a, b) if mode == "worker" else (b, a)
    assert active.stats[mode] == sum(r["calls"] for r in rows)
    assert active.stats["closed"] == 1 and not unused.stats
    assert not store.window_used and not b.objects and not observed
    assert len(rows) == STEPS
    assert (rows[0]["miss_p"], rows[0]["block"], rows[0]["page_row"]) == (427, 7, 43)
    assert (rows[-1]["miss_p"], rows[-1]["block"], rows[-1]["page_row"]) == (
        4127,
        65,
        31,
    )
    assert [r["fresh"] for r in rows] == [30] + [
        int(i % 4 == 0) for i in range(2, STEPS + 1)
    ]
    for row, sample in zip(rows, result["samples"], strict=True):
        assert row["misses"] == sample["misses"]
        assert row["gather_bytes"] == sample["selected_bytes"]
        assert row["written_bytes"] == PAGE_BYTES * sample["append_rows"]
        row["sha256"] = sample["sha256"]
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("b089", "mainline"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    if not __debug__ or any(
        k.startswith("HISPARSE_") and v for k, v in os.environ.items()
    ):
        raise SystemExit("Use normal Python without -O or HISPARSE_* overrides")
    if args.b089.resolve() == args.mainline.resolve():
        raise SystemExit("Supply two independent SDK checkouts")
    output = []
    golden = None
    with patch.dict(
        os.environ,
        HISPARSE_SCOPED_READS="1",
        HISPARSE_READ_POLICY="exact",
        HISPARSE_PRIVATE_TAIL_BYTES="0",
    ):
        for label, root in vars(args).items():
            sdk = load("native_sdk_" + label, root / "python/yr/datasystem/hisparse.py")
            for mode in ("worker", "client"):
                records = replay(sdk, mode)
                if golden is None:
                    golden = records
                assert records == golden, (label, mode)
                output.extend(dict(sdk=label, mode=mode, **r) for r in records)
    writer = csv.DictWriter(sys.stdout, list(output[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(output)


if __name__ == "__main__":
    main()
