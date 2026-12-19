from unittest import TestCase
from unittest.mock import patch

from hisparse_onload import MissingRows, PageTransfer, admit_prefix, negotiate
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
