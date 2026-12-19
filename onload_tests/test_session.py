from dataclasses import replace
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload import MissingRows, PageTransfer, admit_layers, admit_prefix, negotiate
from hisparse_onload.testing import fixture_store
from .test_portable import split_kv


class SessionTest(TestCase):
    def setUp(self):
        self.store = fixture_store(512)
        self.tx = PageTransfer(self.store)
        self.schema = split_kv()
        for i in (0, 2):
            data = {role: bytes(range(i + start, i + start + 32)) for role, start in (("K", 0), ("V", 64))}
            refs = {role: self.store.put(f"{role}{i}", payload) for role, payload in data.items()}
            self.store.publish_manifest(self.schema.page_key(str(i)), refs, op_id=f"pub{i}", required_roles=set(data))

    def admit(self):
        return admit_prefix(self.tx, self.schema, self.schema, ["0", "1", "2"], device="cpu")

    def test_one_snapshot_intersects_required_layers_and_stops_at_first_hole(self):
        second = replace(self.schema, layer=12)
        for i in ("0", "3"):
            refs = {role: self.store.put(f"{role}other{i}", bytes([12])*32) for role in ("K", "V")}
            self.store.publish_manifest(second.page_key(i), refs, op_id=f"other{i}", required_roles=set(refs))
        layers = [(self.schema, self.schema), (second, second)]
        with patch.object(self.store, "resolve_snapshot", wraps=self.store.resolve_snapshot) as resolve:
            with admit_layers(self.tx, layers, ["0", "2", "0"], device="cpu") as held:
                self.assertEqual({i: len(p) for i, p in held.items()}, {7: 1, 12: 1})
                dst = bytearray(32)
                for layer, byte in ((7, 0), (12, 12)):
                    held[layer].gather([MissingRows(0, "K", [(0, 0)])], {"K": dst})
                    self.assertEqual(dst[0], byte)
                self.assertEqual(resolve.call_count, 1)
            self.assertFalse(any(self.store._reader.refcounts.values()))
            with self.assertRaises(RuntimeError):
                held[7].gather([], {})
        with self.assertRaises(ValueError), admit_layers(self.tx, layers*2, ["0"], device="cpu"):
            self.fail()
        with self.assertRaises(ValueError), admit_layers(self.tx, [layers[0], (second, self.schema)], ["0"], device="cpu"):
            self.fail()
        self.assertFalse(any(self.store._reader.refcounts.values()))

    def test_resolve_once_stop_at_gap_skip_hits_and_close(self):
        with patch.object(self.store, "resolve_snapshot", wraps=self.store.resolve_snapshot) as query:
            with self.admit() as prefix:
                self.assertEqual(len(prefix), 1)
                self.assertEqual(prefix.capabilities.intervals, "page")
                with patch.object(self.tx, "gather_batch", wraps=self.tx.gather_batch) as batch:
                    prefix.gather([], {})
                    dst = bytearray([255]) * 32
                    for row in (3, 0):
                        prefix.gather([MissingRows(0, "K", [(row, 1)])], {"K": dst})
                        self.assertEqual(dst[8:16], bytes(range(8 * row, 8 * row + 8)))
                    self.assertEqual(batch.call_count, 2)
                    self.assertEqual(dst[:8] + dst[16:], bytes([255]) * 24)
                with self.assertRaises(ValueError):
                    prefix.reference(2, "K")
            query.assert_called_once()
            with self.assertRaises(RuntimeError):
                prefix.gather([], {})
        self.assertEqual(self.store.window_used, 0)

    def test_cross_role_alias_rejected_before_write(self):
        dst = bytearray(48)
        with self.admit() as prefix:
            with self.assertRaisesRegex(ValueError, "overlapping"):
                prefix.gather([MissingRows(0, "K", [(0, 1)]), MissingRows(0, "V", [(2, 0)])],
                              {"K": dst, "V": memoryview(dst)[8:]})
            self.assertEqual(dst, bytes(48))

    def test_transfer_failure_blocks_reuse(self):
        with self.admit() as prefix, patch.object(self.tx, "gather_batch", side_effect=BufferError):
            with self.assertRaises(BufferError):
                prefix.gather([MissingRows(0, "K", [(0, 1)])], {"K": bytearray(32)})
            with self.assertRaises(RuntimeError):
                prefix.gather([], {})

    def test_capabilities_cannot_upgrade_a_volatile_staged_store(self):
        for option in ("require_packed", "require_direct", "require_durable"):
            with self.assertRaises(NotImplementedError):
                negotiate(self.tx, "cuda", **{option: True})
        self.assertEqual(negotiate(self.tx, "npu").route, "staged")
        with self.assertRaises(NotImplementedError):
            with admit_prefix(self.tx, self.schema, self.schema, [], device="npu"):
                self.fail("mapped staging must go through the NPU adapter")

    def test_grouped_pages_warm_range_metadata_once_and_release(self):
        warm = lambda refs: len(refs)
        with patch.object(self.store, "prepare_read_ranges", side_effect=warm, create=True) as prepare:
            with admit_prefix(self.tx, self.schema, self.schema, ["0", "2", "0"], device="cpu",
                              warm_ranges=True) as prefix:
                self.assertEqual(prefix.prepared_keys, 4)
                self.assertEqual(len(prefix), 3)
                self.assertEqual(prepare.call_count, 1)
                self.assertEqual(prefix.reference(0, "V"), prefix.reference(2, "V"))
                self.assertEqual(sum(self.store._reader.refcounts.values()), 4)
        self.assertFalse(any(self.store._reader.refcounts.values()))
        with patch.object(self.store, "prepare_read_ranges", return_value=8, create=True):
            with self.assertRaisesRegex(RuntimeError, "prepared range"):
                with admit_prefix(self.tx, self.schema, self.schema, ["0"], device="cpu", warm_ranges=True):
                    self.fail()
        self.assertFalse(any(self.store._reader.refcounts.values()))

    def test_small_plans_reject_bad_indices_and_keep_order(self):
        dst = bytearray(32)
        with self.admit() as prefix:
            for pairs in ([(-1, 0)], [(4, 0)], [(0, 0), (1, 0)], [(0, -1)]):
                with self.assertRaises(ValueError):
                    prefix.gather([MissingRows(0, "K", pairs)], {"K": dst})
            self.assertEqual(dst, bytearray(32))
            prefix.gather([MissingRows(0, "K", [(1, 2), (0, 0), (1, 2)])], {"K": dst})
            self.assertEqual(dst[16:24], bytes(range(8, 16)))
            self.assertEqual(dst[:8], bytes(range(8)))
