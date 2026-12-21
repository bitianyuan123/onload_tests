import os
import numpy as np
from concurrent.futures import ThreadPoolExecutor
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload import DrainError, PageTransfer, RowLayout
from hisparse_onload.private_tail import PrivateTail
from hisparse_onload.testing import NativeKVFixture, load_test_sdk


class PrivateTailTests(TestCase):
    layout = RowLayout.linear(4, 2)

    def start(self, capacity=8, durable=False):
        self.client = NativeKVFixture()
        self.store = load_test_sdk().HiSparseStore(self.client, 32, durable=durable, profile=True)
        self.owner = self.store.private_request()
        self.addCleanup(self.owner.close)
        with patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES=str(capacity)):
            self.tx = PageTransfer(self.owner.store, profile=True)

    def write(self, slot, value, previous=None, *, valid=None, exclusive=True, executor=None):
        return self.tx.write(str(slot) + value, value.encode(), self.layout, self.layout,
                             [(0, slot)], 8, base_ref=previous, tail_valid=valid, tail_exclusive=exclusive,
                             executor=executor)

    def test_only_new_rows_until_seal(self):
        self.start()
        tail = None
        with ThreadPoolExecutor(2) as pool:
            for i in range(3):
                tail = self.write(i, str(i) * 2, tail, valid=(2 << i) - 1, executor=pool).result()
                self.assertIsInstance(tail, PrivateTail)
                self.assertFalse(self.client.objects)
                self.assertEqual(self.tx.tail_pool.used, 8)
                dst = bytearray(2)
                tail.gather_batch([(tail, dst, self.layout, self.layout, [(i, 0)])])
                self.assertEqual(dst, (str(i) * 2).encode())
                with self.assertRaises(ValueError):
                    tail.gather_batch([(tail, dst, self.layout, self.layout, [(i + 1, 0)])])
        ref = self.write(3, "33", tail)
        del tail
        self.assertEqual(self.tx.tail_pool.used, 0)
        with self.owner.store.acquire_read(ref) as read:
            self.assertEqual(bytes(read.view), b"00112233")
        counters = self.tx.stats()
        self.assertEqual((counters["write_selected_bytes"], counters["write_tail_pages"],
                          counters["write_tail_flush_bytes"], counters["write_base_read_bytes"]), (8, 3, 8, 0))
        self.assertEqual(counters["read_tail_selected_bytes"], 6)
        self.assertEqual(self.store.profile_snapshot()["commits"], 1)

    def test_shared_base_forks_and_overwrite_does_not_mutate_it(self):
        self.start(24)
        base = self.write(0, "AA", valid=1)
        other = self.write(1, "BB", base, valid=3, exclusive=False)
        third = self.write(0, "CC", base, valid=1)
        self.assertEqual((base.data[:4], other.data[:4], third.data[:4]), (b"AA\0\0", b"AABB", b"CC\0\0"))
        self.assertEqual(self.tx.stats()["write_tail_fork_bytes"], 16)
        with self.assertRaises(ValueError):
            self.write(2, "XX", base, valid=7)
        with self.assertRaises(ValueError):
            self.write(2, "XX", valid=7)
        self.assertEqual(self.tx.tail_pool.peak, 24)

    def test_budget_fallback_and_import(self):
        self.start()
        base = self.write(0, "AA", valid=1)
        fork = self.write(1, "BB", base, valid=3, exclusive=False)
        self.assertNotIsInstance(fork, PrivateTail)
        self.assertEqual(self.tx.stats()["write_tail_budget_bypasses"], 1)
        del base
        tail = self.write(2, "CC", fork, valid=7)
        self.assertEqual(tail.data[:6], b"AABBCC")
        self.assertEqual(self.tx.stats()["write_base_read_bytes"], 8)
        self.assertFalse(self.store.window_used)

    def test_closed_or_foreign_scope_never_substitutes_a_tail(self):
        self.start()
        base = self.write(0, "AA", valid=1)
        other = self.store.private_request()
        self.addCleanup(other.close)
        wrong = self.tx.for_store(other.store)
        with self.assertRaisesRegex(ValueError, "owner"):
            wrong.write("wrong", b"cc", self.layout, self.layout, [(0, 1)], 8, tail_valid=3, base_ref=base)
        with self.assertRaisesRegex(ValueError, "scope"):
            self.tx.write("bad", b"ee", self.layout, self.layout, [(0, 1)], 8, base_ref=base, base_store=self.store)
        self.owner.close()
        with self.assertRaisesRegex(ValueError, "closed"):
            base.gather_batch([(base, bytearray(2), self.layout, self.layout, [(0, 0)])])

    def test_numpy_slot_in_128_row_page(self):
        self.start(256)
        layout = RowLayout.linear(128, 2)
        for row in (63, 64, 127):
            tail = self.tx.write(str(row), b"hi", layout, layout, np.array([[0, row]]), 256, tail_valid=1 << row)
            result = bytearray(2)
            tail.gather_batch([(tail, result, layout, layout, np.array([[row, 0]]))])
            self.assertEqual(result, b"hi")
            del tail

    def test_durable_policy_keeps_remote_receipts(self):
        self.start(durable=True)
        ref = self.write(0, "BB", valid=1)
        self.assertNotIsInstance(ref, PrivateTail)
        self.assertTrue(self.client.objects)
        self.assertEqual(self.tx.tail_pool.used, 0)

    def test_seal_failure_preserves_previous_mask(self):
        self.start()
        base = self.write(0, "AB", valid=1)
        with patch.object(self.owner.store, "commit", side_effect=OSError("fail")), self.assertRaises(OSError):
            self.tx.write("close", b"123456", self.layout, self.layout,
                          [(0, 1), (1, 2), (2, 3)], 8, base_ref=base)
        self.assertEqual(base.data, b"AB" + bytes(6))
        self.assertFalse(self.store.window_used)

    def test_dma_error_quarantines_tail_storage(self):
        self.start()
        held = []
        with patch("hisparse_onload.private_tail._quarantined", held), patch(
            "hisparse_onload.private_tail.write_blocks", side_effect=DrainError("dma")
        ), self.assertRaises(DrainError):
            self.write(0, "XX", valid=1)
        self.assertEqual(len(held), 1)
        self.assertEqual(self.tx.tail_pool.used, 8)
