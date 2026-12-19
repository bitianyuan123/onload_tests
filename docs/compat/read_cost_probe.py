"""CPU-only audit of the existing staged reader. Run with the R9 tree on PYTHONPATH."""
import argparse
import csv
import importlib.util
import random
import sys

from hisparse_onload import PageTransfer, ReadPolicy, RowLayout
from hisparse_onload import page_store
from onload_tests.sparse_layouts import _IntervalKV, _example


class Intervals(_IntervalKV):
    def __init__(self, packed):
        super().__init__()
        self.packed_intervals = packed
        self.parts = []

    def read_intervals(self, requests):
        self.parts.extend((start, length) for _, start, length in requests)
        result = super().read_intervals(requests)
        if self.packed_intervals:
            result.native_calls = 1
            result.compact_view = lambda i, n: b"".join(buf.data for buf in result[i:i + n])
        return result


def layout(name):
    if name.startswith("c4-") or name == "linear":
        return _example(name)
    rows = {"cluster": [8, 9, 10, 11], "scatter": [0, 16, 32, 48],
            "stride": range(0, 32, 2), "dense": range(48)}[name]
    src = RowLayout.linear(64, 576)
    return src, src, [[(row, slot) for slot, row in enumerate(rows)]]


def measure(name, mode, packed, chunk, bps, marginal, max_ranges=8, integrity=None):
    src, dst, groups = layout(name)
    client = Intervals(packed)
    store = page_store.HiSparseStore(
        client, 1 << 20, profile=True, sparse_chunk_bytes=chunk, sparse_index_max_bps=bps, live_manifest_bytes=0,
        **(dict(integrity_mode=integrity, integrity_sample_bps=10000) if integrity else {})
    )
    policy = ReadPolicy(mode, max_ranges=max_ranges, sge_cost_bytes=marginal, range_cost_bytes=marginal)
    transfer = PageTransfer(store, read_policy=policy, profile=True)
    pages = [random.Random(86243 + i).randbytes(src.page_bytes) for i in range(len(groups))]
    refs = store.put_batch([(f"p{i}", data) for i, data in enumerate(pages)])
    output = bytearray([255]) * dst.page_bytes
    expected = output.copy()
    useful = 0
    for data, pairs in zip(pages, groups, strict=True):
        for row, slot in pairs:
            for a, b in zip(src.segments, dst.segments, strict=True):
                start, pos = a.offset + a.stride * row, b.offset + b.stride * slot
                expected[pos:pos + b.length] = data[start:start + a.length]
                useful += a.length
    transfer.gather_batch([(r, output, src, dst, pairs) for r, pairs in zip(refs, groups, strict=True)])
    stats = store.profile_snapshot()
    if expected != output or store.window_used or useful != transfer.stats()["read_selected_bytes"]:
        raise RuntimeError("row mapping, accounting or lease mismatch")
    raw = sum(len(ref.chunk_digests) for ref in refs)
    encoded = stats.get("write_chunk_base64_bytes", 0)
    if encoded != sum(4 * ((len(r.chunk_digests) + 2) // 3) for r in refs):
        raise RuntimeError("index size mismatch")
    if bps and encoded * 10000 > bps * sum(r.size for r in refs):
        raise RuntimeError("index exceeds budget")
    total = stats["materialized_bytes"]
    if total != (sum(n for _, n in client.parts) if client.parts else sum(r.size for r in refs)):
        raise RuntimeError("unexpected materialization")
    result = dict(case=name, policy=mode, packed=int(packed), requested_chunk=chunk, budget_bps=bps,
                marginal_bytes=marginal, pages=len(refs), page_bytes=src.page_bytes,
                actual_chunk=refs[0].chunk_bytes, index_bytes=raw, base64_bytes=encoded,
                record_bytes=stats["write_record_bytes"], useful=useful, materialized=total,
                amplification=round(total / useful, 5), intervals=len(client.parts),
                simulated_calls=stats["read_native_calls"], sdk_copy=stats.get("sparse_copy_bytes", 0),
                max_ranges=max_ranges)
    if integrity:
        result.update(integrity=integrity, verified=stats.get("read_verified_bytes", 0),
                      exact=stats.get("read_exact_bytes", 0), confirmed=stats.get("write_confirm_bytes", 0))
        if result["verified"] + result["exact"] != total:
            raise RuntimeError("unaccounted bytes")
        if mode == "exact" and integrity == "standard" and total != useful:
            raise RuntimeError("unexpected read amplification")
    return result


def rows_r9():
    for name in ("cluster", "scatter", "stride", "dense", "c4-run", "c4-strided", "linear"):
        for packed in (False, True):
            for integrity, mode, chunk in (("strict", "page", 0), ("strict", "auto", 576),
                                           ("strict", "exact", 576), ("standard", "page", 0),
                                           ("standard", "auto", 0), ("standard", "exact", 0),
                                           ("sample", "exact", 0)):
                yield measure(name, mode, packed, chunk, 0, 0, integrity=integrity)


def rows():
    for name in ("cluster", "scatter", "stride", "dense", "c4-run", "c4-strided", "linear"):
        for packed in (False, True):
            yield measure(name, "page", packed, 0, 0, 0)
            for chunk, bps in ((576, 0), (1152, 0), (2304, 0), (576, 200), (576, 100), (576, 1)):
                yield measure(name, "auto", packed, chunk, bps, 0)
            yield measure(name, "auto", packed, 576, 0, 1024)
            yield measure(name, "sparse", packed, 576, 0, 0)
            if name in ("stride", "c4-strided"):
                for cap in (16, 32):
                    yield measure(name, "auto", packed, 576, 0, 0, cap)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sdk-file", help="Path to a trusted DataSystem hisparse.py for isolated CPU replay")
    parser.add_argument("--r9", action="store_true", help="Compare independent integrity and range policies")
    args = parser.parse_args()
    if args.sdk_file:
        spec = importlib.util.spec_from_file_location("audit_sdk", args.sdk_file)
        page_store = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = page_store
        spec.loader.exec_module(page_store)
    results = list(rows_r9() if args.r9 else rows())
    writer = csv.DictWriter(sys.stdout, fieldnames=results[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(results)
