import ctypes
import os
import unittest
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
from mmap import PAGESIZE, mmap
from types import SimpleNamespace
from time import perf_counter_ns
from unittest.mock import Mock, patch

import numpy as np

from hisparse_onload import PageTransfer, RowLayout, ops, row_batch
from hisparse_onload import mapped_read
from hisparse_onload.resident import ResidentSource


class ReadDiagnostics(unittest.TestCase):
    def make(self, active=True, *, timeline=False):
        flag = "HISPARSE_READ_TIMELINE" if timeline else "HISPARSE_READ_PROFILE"
        with patch.dict(os.environ, {flag: "1"}, clear=True):
            return PageTransfer(SimpleNamespace(window_bytes=1 << 20), profile=active)

    def count(self, tx, name, n=1):
        fields = tx.stats()
        prefix = "read_stage_" + name
        self.assertEqual(fields[prefix + "_calls"], n)
        self.assertGreaterEqual(fields[prefix + "_wall_ns"], 0)
        self.assertGreaterEqual(fields[prefix + "_cpu_ns"], 0)

    def test_opt_in_and_cross_scope_clock(self):
        with patch.dict(os.environ, clear=True):
            self.assertIsNone(PageTransfer(SimpleNamespace(), profile=True).read_stages)
        self.assertIsNone(self.make(False).read_stages)
        tx = self.make()
        other = tx.for_store(SimpleNamespace())
        with patch("hisparse_onload.read_stages.perf_counter_ns", side_effect=[1, 1101]), \
             patch("hisparse_onload.read_stages.thread_time_ns", side_effect=[50, 150]):
            self.assertEqual(other.read_stages.call("future", int, 7), 7)
        self.assertEqual(tx.stats()["read_stage_future_wall_ns"], 1100)
        self.assertEqual(tx.stats()["read_stage_future_cpu_ns"], 100)
        self.assertIs(other.read_stages, tx.read_stages)

    def test_timeline_bounded_snapshot(self):
        self.assertIsNone(self.make().read_stages.windows())
        stages = self.make(timeline=True).read_stages
        with patch.object(stages, "_LIMIT", 2):
            pipeline = stages.pipeline()
            window = stages.window(pipeline, 256, 1)
            stages.window(pipeline, 512, 2)
            self.assertIsNone(stages.window(pipeline, 1024, 3))
            result = stages.windows()
            self.assertEqual((result["clock"], result["seen"], result["dropped"], result["limit"]),
                             ("perf_counter_ns", 3, 1, 2))
            self.assertEqual(result["records"][0], dict(pipeline=1, window=1, rows=256, issue_start_ns=1))
            window["issue_end_ns"] = 9
            self.assertNotIn("issue_end_ns", result["records"][0])

    def test_issue_wait_release_order_and_failure(self):
        for asynchronous, fail in ((True, False), (False, False), (False, True)):
            with self.subTest(asynchronous=asynchronous, fail=fail), ExitStack() as stack:
                tx = self.make(timeline=True)
                tx.index_chunk, tx.index_stages, tx.index_min_windows = 256, 2, 2
                tx.indexed_pairs = tx.native_index = True
                tx.index_workers = 2 if asynchronous else 0
                if asynchronous:
                    tx.index_readers = stack.enter_context(ThreadPoolExecutor(2))
                tx.store.drain_indexed_rows = Mock()
                order = []

                def read(_, slots, *args):
                    i = int(slots[0, 0])
                    return SimpleNamespace(view=bytes(len(slots)), indexed_count=len(slots), indexed_pages=1,
                                           copied=len(slots), spans=np.zeros((len(slots), 3), np.int64),
                                           release=lambda: order.append(("lease", i)))

                def gather(view, target, src, dst, rows, **kwargs):
                    i = int(rows[0, 0])

                    def wait():
                        order.append(("event", i))
                        if fail and i == 0:
                            raise TimeoutError()

                    return ops.Completion(SimpleNamespace(synchronize=wait),
                                          release=lambda: order.append(("descriptor", i)))

                layout = RowLayout.linear(64, 1)
                rows = np.repeat(np.arange(512, dtype=np.int32)[:, None], 2, axis=1)
                stack.enter_context(patch.object(row_batch, "_indexed", read))
                stack.enter_context(patch.object(ops, "gather_rows", gather))
                held = stack.enter_context(patch.object(ops, "_quarantined", []))
                with self.assertRaises(ops.DrainError) if fail else nullcontext():
                    self.assertTrue(row_batch.gather(tx, rows, [(bytearray(512), layout)], None, None, layout, [{}]))
                self.count(tx, "slot_check")
                self.count(tx, "window_close", 2)
                self.count(tx, "ticket", 2)
                self.count(tx, "ticket_event", 2)
                self.count(tx, "reap")
                self.count(tx, "lease", 1 if fail else 2)
                if asynchronous:
                    for key in ("reader", "future", "issue"):
                        self.count(tx, key, 2)
                else:
                    self.count(tx, "sync_read", 2)
                    self.assertNotIn("read_stage_future_calls", tx.stats())
                trace = tx.read_stages.windows()
                self.assertEqual(len(trace["records"]), 2 if asynchronous else 0)
                for w in trace["records"]:
                    self.assertFalse(w["native"])
                    self.assertLessEqual(w["reader_start_ns"], w["reader_end_ns"])
                    self.assertLessEqual(w["reader_end_ns"], w["result_end_ns"])
                self.assertEqual(order[-3:], [("event", 256), ("descriptor", 256), ("lease", 256)])
                self.assertEqual(order[:-3], [("event", 0)] if fail else
                                 [("event", 0), ("descriptor", 0), ("lease", 0)])
                self.assertEqual(bool(held), fail)
                tx.store.drain_indexed_rows.assert_called_once()

    def test_defer_uses_existing_windows_and_never_releases_before_event(self):
        for policy, count, first in ((0, 4, 1), (1, 4, 4), (1, 10, 1), (2, 10, 2)):
            with self.subTest(policy=policy, count=count):
                tx = self.make(timeline=True)
                tx.indexed_pairs = tx.native_index = True
                tx.index_workers = tx.index_stages = 4
                tx.index_defer_last = policy
                tx.index_chunk, tx.index_readers, tx.index_min_windows = 256, object(), 2
                tx.store.async_indexed_rows = True
                issued, launched, finished, released, at_wait = [], [], [], [], []

                def native(slots, *args):
                    n = int(slots[0, 0]) // 256
                    issued.append(n)
                    self.assertLessEqual(len(issued) - len(released), 4)

                    def release():
                        self.assertIn(n, finished)
                        released.append(n)

                    result = Future()
                    result.close = lambda: self.fail("closing a consumed ticket")
                    result.set_result(SimpleNamespace(view=bytes(len(slots)), indexed_count=len(slots),
                        indexed_pages=1, copied=len(slots), spans=np.zeros((len(slots), 3), np.int64),
                        release=release, async_times_ns=(perf_counter_ns(), perf_counter_ns()), async_cpu_ns=7))
                    return result

                def gather(view, target, src, dst, rows, **kwargs):
                    n = int(rows[0, 0]) // 256
                    launched.append(n)

                    def synchronize():
                        at_wait.append(len(launched))
                        finished.append(n)

                    return ops.Completion(SimpleNamespace(synchronize=synchronize))

                tx.store.submit_indexed_rows = native
                layout = RowLayout.linear(64, 1)
                rows = np.repeat(np.arange(256 * count, dtype=np.int32)[:, None], 2, axis=1)
                with patch.object(ops, "gather_rows", gather):
                    self.assertTrue(row_batch.gather(tx, rows, [(bytearray(len(rows)), layout)], None, None, layout, [{}]))
                self.assertEqual(at_wait[0], first)
                self.assertEqual(released, list(range(count)))
                trace = tx.read_stages.windows()
                self.assertEqual(trace["seen"], count)
                self.assertEqual(trace["dropped"], 0)
                for w in trace["records"]:
                    values = [w[k + "_" + side + "_ns"]
                              for k in ("issue", "result", "submit", "close", "event", "lease")
                              for side in ("start", "end") if not (k == "close" and side == "end")]
                    values.append(w["close_end_ns"])
                    self.assertEqual(values, sorted(values))
                    self.assertTrue(w["native"])
                    self.assertEqual((w["reader_cpu_ns"], w["events"]), (7, 1))
                    self.assertLessEqual(w["reader_end_ns"], w["result_end_ns"])
                self.assertEqual(tx.stats()["read_row_prefetch_lone_close"] > 0, first == 1)
                self.assertEqual(tx.stats()["read_row_prefetch_defer_last"] > 0, policy > 0)
                self.assertEqual(tx.stats()["read_row_prefetch_defer_ready"] > 0, policy == 2)

    def test_mapping_is_released_after_device_event(self):
        tx = self.make()
        fake_cuda = SimpleNamespace(device=lambda _: nullcontext(), is_current_stream_capturing=lambda: False)
        torch = SimpleNamespace(Tensor=type("Tensor", (), {}), cuda=fake_cuda)
        data = mmap(-1, PAGESIZE)
        self.addCleanup(data.close)
        base = ctypes.addressof(ctypes.c_char.from_buffer(data))
        view = memoryview(data)[:8].toreadonly()
        self.addCleanup(view.release)
        lease = SimpleNamespace(view=view, shm_region=lambda: (base, PAGESIZE, 0, data))
        lib = Mock()

        def register(address, size, flag, ptr):
            ctypes.cast(ptr, ctypes.POINTER(ctypes.c_void_p))[0] = base
            return 0

        lib.hisparse_map_host.side_effect = register
        lib.hisparse_unmap_host.return_value = 0
        cache = mapped_read.ReadMappings(PAGESIZE, "gpu", lib, ops._PinnedBudget(PAGESIZE))
        tx.ds_map_bytes = PAGESIZE
        tx.store.read_mapping_cache = lambda _: cache
        dst = type("Target", (), {"device": "gpu", "__len__": lambda _: 8})()
        layout = RowLayout.linear(2, 4)
        stream = SimpleNamespace(device="gpu")
        item = (None, dst, layout, layout, [(1, 0)])
        original = ops._bytes
        event = SimpleNamespace(synchronize=lambda: self.assertEqual(cache.regions[base].users, 1))
        with patch.dict("sys.modules", torch=torch), patch.object(ops, "_native", return_value=lib), \
             patch.object(ops, "_bytes", side_effect=lambda obj, write: dst if obj is dst else original(obj, write)), \
             patch.object(mapped_read, "_submit", return_value=ops.Completion(event)):
            with ExitStack() as done:
                mapped_read.gather_registered(tx, [lease], [item], stream, pending=done)
                self.assertEqual(cache.regions[base].users, 1)
                self.assertNotIn("read_stage_ticket_event_calls", tx.stats())
            self.assertEqual(cache.regions[base].users, 0)
            cache.close()
        for name in ("map_prepare", "map_spans", "map_region", "map_submit", "ticket", "ticket_event", "map_unhold"):
            self.count(tx, name)

    def test_local_ticket_deferred_and_threaded_accounting(self):
        tx = self.make()
        layer = SimpleNamespace(public=tx, page_rows=64, row_bytes=656, num_pages=2, guard=nullcontext())
        source = ResidentSource(layer)
        source._pending.append(ops.Completion(Mock()))
        source.drain_resident()
        self.count(tx, "local_ticket")
        self.count(tx, "local_ticket_event")
        with ThreadPoolExecutor(2) as executor:
            list(executor.map(lambda i: tx.read_stages.call("reader", int, i), range(100)))
        self.count(tx, "reader", 100)
