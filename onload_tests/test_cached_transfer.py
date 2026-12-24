import threading
import unittest
from unittest.mock import Mock, patch

from hisparse_onload import PageTransfer, RowLayout
from hisparse_onload.batch_groups import gather_scoped
from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.ops import DrainError, _quarantined
from hisparse_onload.testing import NativeKVFixture, load_test_sdk


class CachedTransferTests(unittest.TestCase):
    def setUp(self):
        self.client = NativeKVFixture()
        self.store = load_test_sdk().HiSparseStore(self.client, 128, profile=True)
        self.cache = HostPageCache(16, pin_memory=False)
        self.addCleanup(self.cache.close)
        self.transfer = PageTransfer(self.store, host_cache=self.cache, admission_hits=1, profile=True)
        self.ref = self.store.put("a", b"abcd")
        self.layout = RowLayout.linear(4, 1)

    def item(self, ref, dst, src=0, target=0):
        return ref, dst, self.layout, self.layout, [(src, target)]

    def test_staged_batch_coalesces_cold_and_hits_immutable_versions(self):
        other = self.store.put("b", b"EFGH")
        dst = bytearray(b"....")
        items = [self.item(self.ref, dst, 1, 0), self.item(other, dst, 3, 1)]
        with patch.object(self.client, "get_read_only_buffers", wraps=self.client.get_read_only_buffers) as read:
            self.transfer.gather_batch(items)
            self.assertEqual(read.call_count, 1)
            self.transfer.gather_batch(reversed(items))
            self.assertEqual(read.call_count, 1)
        self.assertEqual(dst, b"bH..")
        self.assertEqual(self.transfer.stats()["host_cache_hit_selected_bytes"], 2)
        self.assertEqual(self.transfer.stats()["host_cache_miss_selected_bytes"], 2)
        self.assertEqual(self.store.window_used, 0)

    @unittest.skipUnless(hasattr(load_test_sdk(), "PageSlice"), "requires the extent SDK")
    def test_cached_extent_isolation_and_retirement(self):
        for fmt in ("compact", "hsp3"):
            store = load_test_sdk().HiSparseStore(
                self.client, 128, extent_pages=2, request_index_format=fmt)
            req = store.private_request()
            private = self.transfer.for_store(req.store)
            left, right = req.put_extent("batch", [b"abcd", b"WXYZ"])
            dst = bytearray(4)
            for ref in (left, right):
                private.gather(*self.item(ref, dst))
            with patch.object(self.client, "get_read_only_buffers", side_effect=AssertionError("cache miss")):
                for ref, expected in ((right, b"W"), (left, b"a")):
                    private.gather(*self.item(ref, dst))
                    self.assertEqual(dst[:1], expected)
                req.discard(left)
                with self.assertRaises(ValueError):
                    private.gather(*self.item(left, dst))
                private.gather(*self.item(right, dst))
                self.assertEqual(dst[:1], b"W")
            private.discard_host_cache()
            req.close()
            self.assertFalse(self.cache.stats()["active_leases"])

    def test_staged_admission_runs_after_h2d_submission_and_always_drains(self):
        trace = []
        ticket = Mock()
        ticket.wait.side_effect = lambda: trace.append("drained")

        def submit(*args, **kwargs):
            trace.append("submitted")
            return ticket

        def fail(*args):
            trace.append("admission")
            raise ValueError("cache copy failed")

        with (patch("hisparse_onload.bridge.gather_rows", side_effect=submit),
              patch.object(self.cache, "admit", side_effect=fail),
              self.assertRaisesRegex(ValueError, "cache copy")):
            self.transfer.gather(*self.item(self.ref, bytearray(4)))
        self.assertEqual(trace, ["submitted", "admission", "drained"])
        self.assertEqual(self.store.window_used, 0)

    def test_private_scope_cannot_hit_after_discard_or_closure(self):
        req = self.store.private_request()
        private = self.transfer.for_store(req.store)
        ref = req.put("v", b"1234")
        dst = bytearray(4)
        private.gather(*self.item(ref, dst))
        private.gather(*self.item(ref, dst))
        self.assertEqual(private.stats()["host_cache_hit_pages"], 1)
        with self.assertRaises(ValueError):
            self.transfer.gather(*self.item(ref, dst))
        req.discard(ref)
        with self.assertRaises(KeyError):
            private.gather(*self.item(ref, dst))
        private.discard_host_cache()
        req.close()
        with self.assertRaises(ValueError):
            private.gather(*self.item(ref, dst))
        self.assertEqual(self.cache.stats()["active_leases"], 0)

    def test_tail_replacements_leave_history_hot_and_wrong_scope_hints_unsubmitted(self):
        req = self.store.private_request()
        transfer = self.transfer.for_store(req.store)
        dst = bytearray(4)
        history = req.put("history", b"abcd")
        tail = req.put("tail-0", b"0000")
        transfer.gather(*self.item(history, dst))
        with self.assertRaises(ValueError):
            self.transfer.prefetch([history])
        self.assertEqual(self.cache.stats().get("prefetch_submitted", 0), 0)
        for step in range(1, 4):
            transfer.gather(*self.item(tail, dst))
            successor = req.put(f"tail-{step}", bytes([step]) * 4)
            req.discard(tail)
            with self.assertRaises(KeyError):
                transfer.gather(*self.item(tail, dst))
            hits = transfer.stats().get("host_cache_hit_pages", 0)
            transfer.gather(*self.item(history, dst))
            self.assertEqual(transfer.stats()["host_cache_hit_pages"], hits + 1)
            self.assertEqual(dst[:1], b"a")
            tail = successor
        transfer.discard_host_cache()
        req.close()

    def test_required_cold_stays_direct_hits_are_explicit(self):
        self.store.rh2d_mode = "required"
        with self.assertRaisesRegex(ValueError, "allow_required_hits"):
            PageTransfer(self.store, host_cache=self.cache)
        transfer = PageTransfer(self.store, host_cache=self.cache, allow_required_hits=True, admission_hits=2, profile=True)
        dst = bytearray(4)
        with patch.object(transfer, "_gather_rh2d") as direct:
            transfer.gather(*self.item(self.ref, dst))
            transfer.gather(*self.item(self.ref, dst))
            self.cache.wait_prefetch()
            transfer.gather(*self.item(self.ref, dst))
            direct.assert_called()
            self.assertEqual(direct.call_count, 2)
        self.assertEqual(dst[0:1], b"a")
        self.assertEqual(transfer.stats()["read_host_cache_pages"], 1)
        self.assertEqual(transfer.stats().get("read_rh2d_fallback_pages", 0), 0)

    def test_required_group_promotes_early_but_cold_demand_still_uses_provider(self):
        cold = self.store.put("cold", b"1234")
        self.cache.admit(self.store, self.ref, b"abcd")
        self.store.rh2d_mode = "required"
        for lookahead in (False, True):
            transfer = PageTransfer(self.store, host_cache=self.cache, allow_required_hits=True,
                                    group_lookahead=lookahead, admission_hits=1)
            dst, events = bytearray(4), []
            def promote(refs):
                self.assertEqual(list(refs), [cold])
                events.append("promote")
                return 1
            def direct(*args):
                events.append("direct")
                dst[1] = ord("2")
            with patch.object(transfer, "prefetch", side_effect=promote), patch.object(transfer, "_gather_rh2d", side_effect=direct):
                transfer.gather_batch([self.item(self.ref, dst), self.item(cold, dst, 1, 1)])
            self.assertEqual(events, ["promote", "direct"] if lookahead else ["direct", "promote"])
            self.assertEqual(dst[:2], b"a2")

    def test_known_next_group_can_fill_while_current_group_consumes(self):
        a, b = self.store.private_request(), self.store.private_request()
        ta, tb = self.transfer.for_store(a.store), self.transfer.for_store(b.store)
        ra, rb = a.put("v", b"abcd"), b.put("v", b"wxyz")
        dst = bytearray(4)
        ta.gather(*self.item(ra, dst))
        writing, consuming = threading.Event(), threading.Event()
        original_load, original_copy = b.store.acquire_read, ta._copy_cached

        def load(ref):
            writing.set()
            self.assertTrue(consuming.wait(2))
            return original_load(ref)

        def consume(*args, **kwargs):
            self.assertTrue(writing.wait(2))
            consuming.set()
            return original_copy(*args, **kwargs)

        with (patch.object(b.store, "acquire_read", side_effect=load),
              patch.object(ta, "_copy_cached", side_effect=consume)):
            gather_scoped([(ta, "r", self.item(ra, dst, 3, 0)), (tb, "r", self.item(rb, dst, 2, 0))])
        self.assertEqual(dst[0:1], b"y")
        self.assertEqual(ta.stats()["known_group_submitted"], 1)
        ta.discard_host_cache()
        tb.discard_host_cache()
        a.close()
        b.close()

    def test_known_group_hint_sees_only_next_group_and_can_be_disabled(self):
        for enabled in (False, True):
            events = []
            class Group:
                group_lookahead = enabled

                def __init__(self, name):
                    self.name = name

                def prefetch_next_group(self, ref):
                    events.append(("hint", ref))

                def gather_batch(self, entries, **kwargs):
                    list(entries)
                    events.append(("copy", self.name))

            gather_scoped([(Group(name), "r", (name,)) for name in ("a", "b", "c")])
            expected = ([("hint", "b"), ("copy", "a"), ("hint", "c"), ("copy", "b"), ("copy", "c")]
                        if enabled else [("copy", name) for name in ("a", "b", "c")])
            self.assertEqual(events, expected)

    def test_unknown_copy_completion_pins_both_local_slot_and_scope(self):
        req = self.store.private_request()
        transfer = self.transfer.for_store(req.store)
        ref = req.put("v", b"ABCD")
        dst = bytearray(4)
        transfer.gather(*self.item(ref, dst))
        with patch("hisparse_onload.bridge.gather_rows", side_effect=DrainError("device still reading")):
            with self.assertRaises(DrainError):
                transfer.gather(*self.item(ref, dst))
        self.assertEqual(self.cache.stats()["active_leases"], 1)
        with self.assertRaises(BufferError):
            req.close()
        loan = _quarantined.pop()
        loan.release()
        transfer.discard_host_cache()
        req.close()
