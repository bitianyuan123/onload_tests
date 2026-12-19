"""Check real vLLM tier callbacks and the unmodified secondary factory, without a GPU."""

from threading import Event, Lock
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from onload_tests.test_framework_pages import native_store

try:
    import numpy as np
    from vllm.v1.kv_offload.base import LookupResult, ReqContext, make_offload_key
    from vllm.v1.kv_offload.tiering.base import ParentContext
    from vllm.v1.kv_offload.tiering.factory import SecondaryTierFactory
    from vllm.v1.kv_offload.tiering.manager import TieringTransferJob
except ImportError as exc:
    MISSING = str(exc)
else:
    MISSING = None


@unittest.skipIf(MISSING is not None, f"vLLM tiering dependencies required ({MISSING})")
class VllmTierTest(unittest.TestCase):
    def setUp(self):
        context = native_store()
        config, self.kv = context.__enter__()
        self.addCleanup(context.__exit__, None, None, None)
        self.buffer = np.arange(64, dtype=np.uint8).reshape(8, 8)
        self.config = dict(type="HiSparseTier", module_path="hisparse_onload.framework_vllm",
                           compatibility_id="test-model", store=config, max_inflight=1)
        self.tier = self.create(self.buffer)
        self.addCleanup(self.tier.shutdown)
        self.keys = [make_offload_key(b"same", i) for i in range(3)]
        self.req = ReqContext("request")

    def create(self, buffer):
        parent = ParentContext(lock=Lock(), kv_view=memoryview(buffer))
        return SecondaryTierFactory.create_secondary_tier(self.config, parent, SimpleNamespace())

    def transfer(self, store, slots, job=1):
        keys = self.keys[:len(slots)]
        ids = np.asarray(slots)
        if store:
            self.tier.submit_store(TieringTransferJob(job, self.req, keys, False, chunk_ids=ids))
        else:
            self.tier.submit_load(TieringTransferJob(job, self.req, keys, True, alloc_fn=lambda *_: (keys, ids)))

    def finish(self):
        self.tier.drain_jobs()
        result, = self.tier.get_finished_jobs()
        self.assertFalse(self.tier.has_pending_work())
        self.assertEqual(self.tier.get_finished_jobs(), [])
        return result

    def lookup(self, index):
        deadline = time.monotonic() + 5
        while True:
            status = self.tier.lookup(self.keys[index], self.req)
            if status != LookupResult.RETRY:
                return status
            if time.monotonic() >= deadline:
                self.fail("async lookup did not converge")
            self.tier.on_schedule_end(None)
            time.sleep(.002)

    def test_group_isolation_partial_load_and_request_cleanup(self):
        self.assertEqual(self.lookup(0), LookupResult.MISS)
        self.transfer(True, [1, 3])
        self.assertTrue(self.finish().success)
        self.assertEqual(self.tier.lookup(self.keys[0], self.req), LookupResult.HIT)
        self.tier.on_request_finished(self.req)
        self.req = ReqContext("other")
        self.assertEqual(self.tier.lookup(self.keys[0], self.req), LookupResult.RETRY)
        self.assertEqual(self.lookup(0), LookupResult.HIT)
        self.assertEqual(self.lookup(1), LookupResult.HIT)
        self.assertEqual(self.lookup(2), LookupResult.MISS)
        expected = self.buffer[[1, 3]].copy()
        self.buffer.fill(255)
        self.transfer(False, [6, 4, 2])
        result = self.finish()
        self.assertFalse(result.success)
        self.assertEqual(result.successful_keys, self.keys[:2])
        self.assertEqual(result.transfer_bytes, 16)
        np.testing.assert_array_equal(self.buffer[[6, 4]], expected)
        self.assertTrue((self.buffer[[0, 1, 2, 3, 5, 7]] == 255).all())
        self.assertEqual(self.tier.pages.store.window_used, 0)

    def test_invalid_slots_and_materialize_failure(self):
        self.transfer(True, [1, 3])
        self.assertTrue(self.finish().success)
        self.buffer.fill(255)
        for slots in ([-1], [8], [1, 1], [1.5]):
            self.transfer(False, slots)
            self.assertFalse(self.finish().success)
            self.assertTrue((self.buffer == 255).all())
        self.tier.submit_load(TieringTransferJob(3, self.req, self.keys, True, alloc_fn=lambda *_: None))
        self.assertTrue(self.finish().success)
        with self.assertRaises(ValueError):
            self.create(self.buffer[:, ::2])

    def test_async_bound_and_deferred_release(self):
        started, allow = Event(), Event()
        original = self.tier.pages.write

        def block(*args):
            started.set()
            if not allow.wait(timeout=5):
                raise TimeoutError
            return original(*args)

        with patch.object(self.tier.pages, "write", block):
            try:
                self.transfer(True, [0])
                self.assertTrue(started.wait(timeout=3))
                self.assertEqual(self.tier.get_finished_jobs(), [])
                self.transfer(True, [1], job=2)
                rejected, = self.tier.get_finished_jobs()
                self.assertEqual(rejected.job_id, 2)
                self.assertFalse(rejected.success)
            finally:
                allow.set()
            self.assertTrue(self.finish().success)

    def test_digest_error_marks_miss(self):
        self.transfer(True, [1])
        self.assertTrue(self.finish().success)
        self.assertEqual(self.lookup(0), LookupResult.HIT)
        pages = self.tier.pages
        ref, = pages.resolve([pages.address(self.keys[0])])
        self.kv.objects[ref.key] = b"X" * 8
        self.buffer.fill(255)
        self.transfer(False, [3])
        self.assertFalse(self.finish().success)
        self.assertEqual(self.lookup(0), LookupResult.MISS)
        self.assertTrue((self.buffer == 255).all())
        self.assertEqual(pages.store.window_used, 0)
