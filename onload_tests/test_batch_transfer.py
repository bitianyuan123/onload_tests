import os
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from hisparse_onload import PageTransfer, RowLayout
from hisparse_onload import bridge
from hisparse_onload.ops import DrainError, _quarantined
from hisparse_onload.testing import NativeKVFixture, load_test_sdk
from onload_tests.two_host import benchmark


class BatchTest(unittest.TestCase):
    def setUp(self):
        self.sdk = load_test_sdk()
        self.client = NativeKVFixture()
        self.store = self.sdk.HiSparseStore(self.client, 128, profile=True)
        self.transfer = PageTransfer(self.store, profile=True)
        self.refs = [self.store.put(str(i), bytes([i]) * 4) for i in range(3)]
        self.layout = RowLayout.linear(4, 1)
        self.dst = bytearray([255] * 5)
        self.items = [(ref, self.dst, self.layout, self.layout, [(3, i + 1)])
                      for i, ref in enumerate(self.refs)]

    def test_disabled_and_older_sdk_preserve_scalar_path(self):
        old = SimpleNamespace(acquire_read=self.store.acquire_read)
        for base, gate in ((old, "1"), (self.store, "0")):
            with self.subTest(gate=gate), patch.dict(os.environ, HISPARSE_BATCH_ACQUIRE=gate):
                with patch.object(self.client, "get_read_only_buffers",
                                  wraps=self.client.get_read_only_buffers) as read:
                    PageTransfer(base).gather_batch(iter(self.items))
                    self.assertEqual(read.call_count, 3)
                    self.assertEqual(self.dst, bytes([255, 0, 1, 2, 255]))
        self.assertEqual(self.store.window_used, 0)

    def test_chunk_budget_counts_distinct_refs_once(self):
        refs = [self.refs[i] for i in (0, 0, 1, 2)]
        chunks = PageTransfer._window_chunks([(ref,) for ref in refs], 16)
        self.assertEqual([[item[0] for item in chunk] for chunk in chunks], [refs[:3], refs[3:]])

    def test_batch_preserves_order_and_profile(self):
        with patch.object(self.client, "get_read_only_buffers", wraps=self.client.get_read_only_buffers) as read:
            self.transfer.gather_batch(self.items)
            read.assert_called_once_with([ref.key for ref in self.refs])
        self.assertEqual(self.dst, bytes([255, 0, 1, 2, 255]))
        self.assertEqual(self.store.window_used, 0)
        stats = self.transfer.stats()
        self.assertEqual((stats["read_host_pages"], stats["read_selected_bytes"]), (3, 3))
        self.assertGreaterEqual(stats["read_ns"], stats["acquire_ns"])

    def test_only_failed_window_reservation_can_retry(self):
        with (patch.object(self.store, "acquire_reads", side_effect=self.sdk.ReadWindowFull()),
              patch.object(self.client, "get_read_only_buffers", wraps=self.client.get_read_only_buffers) as read):
            self.transfer.gather_batch(self.items)
            self.assertEqual(read.call_count, 3)
        with (patch.object(self.store, "acquire_reads", side_effect=BufferError("transport error")),
              patch.object(self.store, "acquire_read") as scalar,
              self.assertRaisesRegex(BufferError, "transport error")):
            self.transfer.gather_batch(self.items)
        scalar.assert_not_called()

    def test_window_contention_splits_without_replaying_completed_half(self):
        fourth = self.store.put("fourth", bytes([3]) * 4)
        items = [*self.items, (fourth, self.dst, self.layout, self.layout, [(3, 4)])]
        refs = [item[0] for item in items]
        pressure = self.store.begin_write("unrelated", self.store.window_bytes - 8)
        self.addCleanup(self.store.abort, pressure)

        acquire = self.store.acquire_reads
        for block_second_half in (False, True):
            with self.subTest(block_second_half=block_second_half):
                self.dst[:] = bytes([255]) * len(self.dst)
                held = []
                def read(part):
                    if block_second_half and part == refs[2:]:
                        held.append(self.store.begin_write("remaining", 8))
                    return acquire(part)

                try:
                    with (patch.object(self.store, "acquire_reads", side_effect=read) as batches,
                          patch.object(self.client, "get_read_only_buffers",
                                       wraps=self.client.get_read_only_buffers) as native):
                        if block_second_half:
                            with self.assertRaises(self.sdk.ReadWindowFull):
                                self.transfer.gather_batch(items)
                        else:
                            self.transfer.gather_batch(items)
                    self.assertEqual([call.args[0] for call in batches.call_args_list],
                                     [refs, refs[:2], refs[2:]])
                    expected = [refs[:2]] if block_second_half else [refs[:2], refs[2:]]
                    self.assertEqual([call.args[0] for call in native.call_args_list],
                                     [[ref.key for ref in group] for group in expected])
                    self.assertEqual(self.dst, bytes([255, 0, 1, 255, 255] if block_second_half
                                                     else [255, 0, 1, 2, 3]))
                finally:
                    for lease in held:
                        self.store.abort(lease)
                self.assertEqual(self.store.window_used, self.store.window_bytes - 8)
        self.assertEqual(self.transfer.stats()["read_window_splits"], 3)

    def test_copy_failure_releases_unused_leases_without_replay(self):
        submit = bridge.gather_rows
        for error in (BufferError("pinned quota"), DrainError("device lost")):
            def copy(src, *args, **kwargs):
                if src[0] == 1:
                    raise error
                return submit(src, *args, **kwargs)
            with (self.subTest(error=error), patch.object(bridge, "gather_rows", side_effect=copy) as copied,
                  self.assertRaises(type(error))):
                self.transfer.gather_batch(self.items)
            self.assertEqual(copied.call_count, 2)
            self.assertEqual(self.dst, bytes([255, 0, 255, 255, 255]))
            if isinstance(error, DrainError):
                self.assertEqual(self.store.window_used, 4)
                # The injected mock submitted no device work.
                _quarantined.pop().release()
            self.assertEqual(self.store.window_used, 0)

    def test_benchmark_counts_only_measured_native_calls(self):
        args = SimpleNamespace(rows=4, width=1, pages=4, pages_per_step=2, device="cpu",
                               source="pool", iterations=2, topk=4, concurrency=1, warmup=1,
                               owner_id=None, consumer_id=None, traffic_counter=None,
                               pattern="first-read", bench_workload="attention")
        for gate, plan, label, calls in (("0", "step", "scalar", 8),
                                        ("1", "plane", "plane", 4),
                                        ("1", "step", "step", 2)):
            with (self.subTest(label=label),
                  patch.dict(os.environ, HISPARSE_BATCH_ACQUIRE=gate, HISPARSE_BATCH_PLAN=plan)):
                result = benchmark(self.store, args, "batch-" + label)
                stats = result["sdk_profile_measured"]
                self.assertEqual(result["batch_plan"], label)
                self.assertEqual(stats["read_native_calls"], calls)
                self.assertEqual(stats["read_native_keys"], 8)
                self.assertEqual(stats["materialized_bytes"], 128)
                self.assertEqual(result["requested_row_bytes"], 64)
                self.assertGreater(result["measured_wall_ns"], result["verification_ns"])
                self.assertAlmostEqual(
                    result["wall_useful_MiB_per_s"] * result["measured_wall_ns"] * 2**20 / 1e9, 64
                )
                self.assertEqual(self.store.window_used, 0)

    def test_device_modes_never_enter_staged_batch(self):
        for mode in ("required", "auto"):
            self.store.rh2d_mode = mode
            transfer = PageTransfer(self.store)
            with (self.subTest(mode=mode), patch.object(self.store, "acquire_reads") as staged,
                  patch.object(transfer, "gather") as gather):
                transfer.gather_batch(self.items, stream="stream", request_id="rq")
                self.assertEqual([call.args for call in gather.call_args_list], self.items)
                self.assertTrue(all(call.kwargs == dict(stream="stream", request_id="rq")
                                    for call in gather.call_args_list))
                staged.assert_not_called()
