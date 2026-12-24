import os
from threading import Event, get_ident
import unittest
from unittest.mock import Mock, patch

from hisparse_onload import Completion, DrainError, PageTransfer, RowLayout, ops
from hisparse_onload.testing import fixture_store
from hisparse_onload.write_pipeline import WritePipeline


class WritePipelineTests(unittest.TestCase):
    def setUp(self):
        self.store = fixture_store(32)
        self.transfer = PageTransfer(self.store, profile=True)
        self.layout = RowLayout.linear(2, 2)

    def perform(self, depth=2, layers=(("a", b"AB", None), ("b", b"CD", None))):
        pipeline = WritePipeline(depth)
        self.addCleanup(pipeline.close)
        return pipeline.write_layers(self.transfer, "op", layers, self.layout, [(0, 0)], 4)

    def test_readonly_base_for_first_local_append(self):
        owner = self.store.private_request()
        ref = owner.put("inherited", b"ABxx")
        pipeline = WritePipeline(0)
        self.addCleanup(pipeline.close)
        rows = (("a", b"CD", ref), ("b", b"EF", None))
        results = pipeline.write_layers(self.transfer, "step", rows, self.layout, [(0, 1)], 4,
                                        base_store=owner.store)
        with self.store.acquire_read(results["a"]) as full:
            self.assertEqual(bytes(full.view), b"ABCD")
        with owner.store.acquire_read(ref) as old:
            self.assertEqual(bytes(old.view), b"ABxx")
        owner.close()

    def test_caller_submits_both_dmas_and_commit_waits_for_finalize(self):
        caller = get_ident()
        second = Event()
        commit = self.store.commit
        finished = []

        def submit(src, dst, *args, **kw):
            self.assertEqual(get_ident(), caller)

            def drain():
                self.assertNotEqual(get_ident(), caller)
                if src == b"AB" and not second.wait(3):
                    raise TimeoutError("second layer did not commit")
                dst[:2] = src

            ticket = Completion(event=Mock(), finalize=drain, path="fake")
            ticket.copied_bytes = 2
            return ticket

        def publish(write):
            self.assertEqual(bytes(write.view[:2]), b"AB" if write.op_id == "opa" else b"CD")
            ref = commit(write)
            finished.append(write.op_id)
            if write.op_id == "opb":
                second.set()
            return ref

        with patch("hisparse_onload.bridge.write_blocks", side_effect=submit), \
                patch.object(self.store, "commit", side_effect=publish):
            refs = self.perform()
        self.assertEqual(finished, ["opb", "opa"])
        self.assertEqual(list(refs), ["a", "b"])
        self.assertEqual(self.store.window_used, 0)
        stats = self.transfer.stats()
        self.assertEqual(stats["write_pipeline_peak"], 2)
        self.assertEqual(stats["write_pipeline_pages"], 2)
        self.assertGreater(stats["write_pipeline_wait_ns"], 0)

    def test_pipeline_depth_and_window_budget(self):
        for depth, window, expected in [(0, 32, 0), (1, 32, 1), (2, 4, 0), (4, 8, 0), (4, 16, 2), (4, 32, 4)]:
            with self.subTest(depth=depth, window=window):
                self.store = fixture_store(window)
                self.transfer = PageTransfer(self.store, profile=True)
                self.perform(depth, [(str(i), b"AB", None) for i in range(6)])
                stats = self.transfer.stats()
                self.assertEqual(stats.get("write_pipeline_peak", 0), expected)
                self.assertEqual(stats["write_pages"], 6)
                self.assertEqual(self.store.window_used, 0)
                self.assertLessEqual(self.store.peak_window_bytes, max(4, window // 2))
                if depth and not expected:
                    self.assertEqual(stats["write_pipeline_bypass_pages"], 6)
        with patch.dict(os.environ, HISPARSE_WRITE_PIPELINE="3"), self.assertRaises(ValueError):
            WritePipeline()

    def test_cuda_stream_submission_and_coalesced_copy_on_write(self):
        import torch

        if not torch.cuda.is_available():
            self.skipTest("CUDA async D2H")
        pipeline = WritePipeline(2)
        self.addCleanup(pipeline.close)
        base = self.store.put("previous", b"abcd")
        stream = torch.cuda.Stream()
        with torch.cuda.stream(stream):
            a = torch.arange(4, device="cuda", dtype=torch.uint8)
            b = a + 10
            refs = pipeline.write_layers(self.transfer, "page", [("a", a, base), ("b", b, base)],
                                         self.layout, [(1, 0)], 4)
            a.zero_()
            b.zero_()
        for key, expected in [("a", b"\x02\x03cd"), ("b", b"\x0c\x0dcd")]:
            with self.store.acquire_read(refs[key]) as read:
                self.assertEqual(bytes(read.view), expected)
        self.assertEqual(self.store.window_used, 0)

    def test_pinned_pressure_retries_only_precommit_work_after_drain(self):
        second = Event()
        commit = self.store.commit
        attempts = []

        def submit(src, *args, **kwargs):
            attempts.append(src)
            if len(attempts) == 2:
                second.set()
                raise BufferError("synthetic pinned quota")
            return ops.write_blocks(src, *args, **kwargs)

        def publish(write):
            if not second.wait(3):
                raise TimeoutError("missing concurrent allocation")
            return commit(write)

        with patch("hisparse_onload.bridge.write_blocks", side_effect=submit), \
                patch.object(self.store, "commit", side_effect=publish) as commits:
            self.perform()
        self.assertEqual(attempts, [b"AB", b"CD", b"CD"])
        self.assertEqual(commits.call_count, 2)
        self.assertEqual(self.store.window_used, 0)
        self.assertEqual(self.transfer.stats()["write_pipeline_bypass_pages"], 1)

    def test_uncertain_commit_reuses_matching_receipt_and_preserves_base(self):
        base = self.store.put("base", b"1234")
        commit = self.store._commit_bytes

        def lost(op, data):
            commit(op, data)
            raise TimeoutError("ack lost")

        with patch.object(self.store, "_commit_bytes", side_effect=lost):
            refs = self.perform(layers=(("a", b"AB", base), ("b", b"CD", base)))
        for ref, expected in ((base, b"1234"), (refs["a"], b"AB34"), (refs["b"], b"CD34")):
            with self.store.acquire_read(ref) as read:
                self.assertEqual(bytes(read.view), expected)
        self.assertEqual(self.store.window_used, 0)

    def test_bad_commit_drains_other_submitted_layer_once(self):
        commit = self.store.commit

        def fail(write):
            if write.op_id == "opa":
                raise OSError("RPC failed")
            return commit(write)

        with patch.object(self.store, "commit", side_effect=fail), self.assertRaisesRegex(OSError, "RPC failed"):
            self.perform()
        self.assertEqual(self.store.window_used, 0)
        self.assertIsNone(self.store.query_commit("opa"))
        self.assertIsNotNone(self.store.query_commit("opb"))

    def test_unsafe_dma_wins_over_concurrent_foreground_error(self):
        first = Mock()
        first.wait.side_effect = DrainError("DMA incomplete")
        unsafe = []
        with patch("hisparse_onload.bridge.write_blocks", side_effect=[first, ValueError("bad shape")]), \
                patch("hisparse_onload.bridge._quarantined", unsafe), self.assertRaisesRegex(DrainError, "DMA"):
            self.perform()
        self.assertEqual(len(unsafe), 1)
        self.assertEqual(self.store.window_used, 4)
        self.assertIsNone(self.store.query_commit("opa"))
        self.store.abort(unsafe[0])

    def test_unconfirmed_executor_ownership_quarantines_window(self):
        executor = Mock()
        executor.submit.side_effect = RuntimeError("no thread")
        unsafe = []
        with patch("hisparse_onload.bridge._quarantined", unsafe), self.assertRaisesRegex(DrainError, "ownership"):
            self.transfer.write("w", b"AB", self.layout, self.layout, [(0, 0)], 4, executor=executor)
        self.assertEqual(self.store.window_used, 4)
        lease, completion = unsafe[0]
        completion.wait()
        self.store.abort(lease)


if __name__ == "__main__":
    unittest.main()
