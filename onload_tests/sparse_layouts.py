"""CPU byte accounting for the 37,440 B C4 and 4 x 73,728 B linear examples."""

import argparse
from collections import Counter
import json
import random

from hisparse_onload import PageTransfer, ReadPolicy, RowLayout, Segment
from hisparse_onload.testing import Buffer, NativeKVFixture, load_test_sdk


class _Buffers(list):
    pass


class _IntervalKV(NativeKVFixture):
    def supports_read_intervals(self):
        return True

    def read_intervals(self, requests):
        response = _Buffers(Buffer(self.objects[key][start:start+n]) for key, start, n in requests)
        response.native_calls = max(Counter(key for key, _, _ in requests).values())
        return response


def _example(name):
    if name == "linear":
        layout = RowLayout.linear(64, 1152)
        return layout, layout, [[(2, 2*i), (59, 2*i+1)] for i in range(4)]
    src = RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8)))
    dst = RowLayout(64, 64 * 584, (Segment(0, 584, 576), Segment(576, 584, 8)))
    rows = range(16) if name == "c4-run" else range(0, 64, 4)
    return src, dst, [[(i, slot) for slot, i in enumerate(rows)]]


def measure(name, mode, *, chunk=576, bps=0, cost=0, fixed=0, max_ranges=8):
    src, dst, groups = _example(name)
    policy = ReadPolicy(mode, range_cost_bytes=cost, fixed_cost_bytes=fixed, max_ranges=max_ranges)
    kv = _IntervalKV()
    store = load_test_sdk().HiSparseStore(kv, 1 << 20, profile=True, sparse_chunk_bytes=chunk,
                                          sparse_index_max_bps=bps)
    tx = PageTransfer(store, read_policy=policy, profile=True)
    pages = [random.Random(i + 86243).randbytes(src.page_bytes) for i in range(len(groups))]
    refs = store.put_batch([(f"p{i}", page) for i, page in enumerate(pages)])
    output = bytearray([255]) * dst.page_bytes
    expected = output.copy()
    for page, pairs in zip(pages, groups):
        for row, slot in pairs:
            for a, b in zip(src.segments, dst.segments):
                start, pos = a.offset + a.stride * row, b.offset + b.stride * slot
                expected[pos:pos+b.length] = page[start:start+a.length]
    tx.gather_batch([(ref, output, src, dst, pairs) for ref, pairs in zip(refs, groups)])
    if output != expected or store.window_used:
        raise RuntimeError("layout mismatch or outstanding lease")
    sdk, counts = store.profile_snapshot(), tx.stats()
    materialized, selected = sdk["materialized_bytes"], counts["read_selected_bytes"]
    return dict(case=name, policy=mode, objects=len(refs), object_bytes=src.page_bytes,
                actual_chunk=refs[0].chunk_bytes, table_base64_bytes=sdk["write_chunk_base64_bytes"],
                record_bytes=sdk["write_record_bytes"], selected_bytes=selected, materialized_bytes=materialized,
                read_amplification=materialized / selected, modeled_native_calls=sdk["read_native_calls"],
                verified_intervals=counts.get("read_sparse_ranges", 0), pack_bytes=counts.get("read_sparse_pack_bytes", 0))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option, default in (("chunk", 576), ("bps", 0), ("cost", 0), ("fixed", 0), ("max-ranges", 8)):
        parser.add_argument("--" + option, type=int, default=default)
    args = vars(parser.parse_args())
    for name in ("c4-run", "c4-strided", "linear"):
        for mode in ("page", "sparse", "auto"):
            row = measure(name, mode, **args)
            print(json.dumps(row, allow_nan=False))


if __name__ == "__main__":
    main()
