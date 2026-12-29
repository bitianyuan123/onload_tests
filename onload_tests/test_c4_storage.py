import os
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload import C4Storage, PageTransfer, RowLayout, Segment, ops
from hisparse_onload.testing import load_test_sdk
from hisparse_onload.write_pipeline import WritePipeline
from onload_tests.test_native_reads import Client

DEVICE = RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8)))


class C4StorageTests(TestCase):
    def test_identity_and_boundaries(self):
        native = C4Storage.create(DEVICE, "native")
        packed = C4Storage.create(DEVICE, "interleaved")
        self.assertNotEqual(native.identity, packed.identity)
        self.assertEqual(native.storage, DEVICE)
        self.assertEqual(packed.storage.page_bytes, 37376)
        identities = {native.identity, packed.identity}
        for stride in (640, 1024):
            fmt = C4Storage.create(DEVICE, f"stride{stride}")
            self.assertEqual(fmt.storage.page_bytes, 64 * stride)
            self.assertEqual(fmt.storage.end(63,fmt.storage.segments[1]), 63 * stride + 584)
            identities.add(fmt.identity)
        self.assertEqual(len(identities), 4)
        for layout, mode in ((RowLayout.linear(64, 584), "interleaved"), (DEVICE, "auto")):
            with self.assertRaises(ValueError):
                C4Storage.create(layout, mode)

    @patch.dict(os.environ, HISPARSE_READ_POLICY="exact", HISPARSE_DS_MAP_BYTES="0",
                HISPARSE_SCOPED_READS="1", HISPARSE_ACQUIRE_PAGES="8")
    def test_extent_and_private_tail(self):
        for mode in ("worker", "client"):
            for fmt in ("native", "interleaved", "stride640", "stride1024"):
                with self.subTest(mode=mode, layout=fmt):
                    self.roundtrip(mode, C4Storage.create(DEVICE, fmt).storage)

    def roundtrip(self, mode, storage):
        sdk = load_test_sdk()
        kv = Client()
        store = sdk.HiSparseStore(kv, 8 * DEVICE.page_bytes, integrity_mode="standard",
                                  extent_pages=2, native_read_mode=mode, native_read_trusted=True)
        scope = store.private_request()
        self.addCleanup(scope.close)
        tx = PageTransfer(scope.store)
        data = bytearray((i * 73 + i // 101) % 256 for i in range(2 * DEVICE.page_bytes))
        groups = [[(b * 64 + i, i) for i in range(64)] for b in (1, 0)]
        refs = tx.write_extent("history", data, DEVICE, storage, groups, storage.page_bytes)
        out = bytearray([193] * DEVICE.page_bytes)
        expected = bytearray(out)
        items = []
        for page, row, target in ((0, 63, 1), (1, 2, 62), (0, 11, 7)):
            items.append((refs[page], out, storage, DEVICE, [(row, target)]))
            ops.gather_rows(data, expected, DEVICE, DEVICE, [(groups[page][row][0], target)]).wait()
        tx.gather_batch(items)
        self.assertEqual(out, expected)
        self.assertEqual(len(kv.calls), 1)
        reads = kv.calls[0][1]
        self.assertEqual(sum(n for _, _, n in reads), 3 * 584)
        self.assertEqual(len(reads), 6 if storage == DEVICE else 3)
        pipeline = WritePipeline(0)
        self.addCleanup(pipeline.close)
        base = None
        for row in (0, 1):
            base = pipeline.write_layers(tx, f"tail-{row}", [("kv", data, base)], DEVICE,
                                         [(row, row)], storage.page_bytes, storage_layout=storage)["kv"]
        tx.gather(base, out, storage, DEVICE, [(0, 4), (1, 5)])
        ops.gather_rows(data, expected, DEVICE, DEVICE, [(0, 4), (1, 5)]).wait()
        self.assertEqual(out, expected)
        self.assertEqual(store.window_used, 0)
