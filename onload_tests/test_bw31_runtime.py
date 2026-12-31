"""Registered window reuse, with the real native descriptor builder and mock device aliases."""

import ctypes as ct
from importlib.util import module_from_spec, spec_from_file_location
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hisparse_onload import PageTransfer, RowLayout, cpu_plan, ops, tail_batch
from hisparse_onload.private_tail import TailPool
from hisparse_onload.mapped_read import _Declined, _DirectPlan

ROOT = Path(__file__).resolve().parents[1]
SPEC = spec_from_file_location("bw31_runtime", ROOT / "docs/compat/pd-snapshot/bw31_runtime.py")
runtime = module_from_spec(SPEC)
SPEC.loader.exec_module(runtime)


class TestRegisteredRun(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        library = cpu_plan.library()
        if not hasattr(library, "hisparse_direct_window"):
            if not shutil.which("c++"):
                raise unittest.SkipTest("need a C++ compiler or HISPARSE_OPS_LIBRARY")
            tmp = tempfile.TemporaryDirectory()
            cls.addClassCleanup(tmp.cleanup)
            lib = Path(tmp.name) / "spans.so"
            subprocess.run(["c++", "-O2", "-std=c++17", "-fPIC", "-shared",
                            ROOT / "hisparse_onload/native/spans.cpp", "-o", lib], check=True)
            library = cpu_plan._configure(ct.CDLL(str(lib)))
        mock = patch.object(cpu_plan, "library", return_value=library)
        mock.start()
        cls.addClassCleanup(mock.stop)

    def window(self, enabled=True, **kwargs):
        case = runtime.Window(enabled, **kwargs)
        self.addCleanup(case.close)
        return case

    def test_cold_hot_rolling_windows(self):
        for fragmented in (False, True):
            with self.subTest(fragmented=fragmented):
                case = self.window(fragmented=fragmented)
                for i in (0, 1, 0, 1, 0):
                    case.replay(i, check=True)
                self.assertEqual(case.counts["read_ds_map_run_batches"], 3)
                self.assertEqual(case.counts["read_ds_map_run_fragmented_batches"], 3 if fragmented else 0)
                self.assertEqual(case.counts["read_ds_map_run_misses"], 2)
                self.assertEqual(case.pool.used, 2 * case.pitch)
                self.assertTrue(all(not entry.users for entry in case.pool.regions.values()))

    def test_two_consumers_and_eviction(self):
        case = self.window(slots=1)
        case.replay(0)
        with case.plan(0) as first:
            self.assertIsInstance(first, _DirectPlan)
            with case.plan(0):
                self.assertTrue(all(entry.users == 2 for entry in case.pool.regions.values()))
                self.assertFalse(case.pool._evict(case.counts))
                with self.assertRaises(BufferError):
                    case.pool._remove(case.base)
            self.assertTrue(all(entry.users == 1 for entry in case.pool.regions.values()))
            self.assertFalse(case.pool._evict(case.counts))
        self.assertTrue(case.pool._evict(case.counts))
        self.assertEqual(len(case.pool._runs), 0)
        case.replay(0, check=True)
        self.assertEqual(case.counts["read_ds_map_run_misses"], 2)

    def test_changed_alias_after_eviction(self):
        case = self.window(slots=1)
        case.replay(0)
        case.pool._remove(case.base + case.stride)
        case.fragmented = True
        case.replay(0)
        with case.plan(0) as plan:
            self.assertNotIsInstance(plan, _DirectPlan)
            sources = plan.runs[:, 0]
            self.assertFalse(((sources >= case.base + case.stride) & (sources < case.base + 2 * case.stride)).any())
        self.assertEqual(case.counts["read_ds_map_run_fragmented_batches"], 1)

    def test_validation_is_repeated(self):
        for fragmented in (False, True):
            for column in (0, 1):
                case = self.window(fragmented=fragmented)
                case.replay(0)
                case.spans[0, column] = case.spans[1, column] if column else case.payload
                with self.assertRaises((ValueError, _Declined)):
                    case.replay(0)
                self.assertTrue(all(not entry.users for entry in case.pool.regions.values()))

    def test_offset_changes_within_same_blocks(self):
        case = self.window(offset=32)
        case.replay(0)
        case.leases[0].view.release()
        case.offset = 64
        case.leases[0] = case._lease(case.offset)
        case.replay(0, check=True)
        self.assertEqual(case.counts["read_ds_map_run_batches"], 1)

    def test_opt_out_and_single_block(self):
        for case in (self.window(False), self.window(stride=8 << 20, slots=1)):
            for _ in range(2):
                case.replay(0, check=True)
            self.assertEqual(case.counts["read_ds_map_run_batches"], 0)
        with patch.dict(os.environ, HISPARSE_DS_MAP_RUNS="1"), patch.object(cpu_plan, "library", return_value=None):
            self.assertIsNone(self.window().pool._runs)

    def test_quarantine_retains_all_users(self):
        case = self.window(slots=1)
        case.replay(0)
        with patch.object(ops, "_quarantined", []) as quarantine:
            with self.assertRaises(ops.DrainError), case.plan(0):
                raise ops.DrainError("unknown device completion")
            self.assertTrue(case.pool.faulted)
            self.assertTrue(quarantine)
            self.assertTrue(all(entry.users == 1 for entry in case.pool.regions.values()))
            with self.assertRaises(ops.DrainError):
                case.replay(0)
            with self.assertRaises(ops.DrainError):
                case.pool.close()
        # The mock device is now stopped and cannot have outstanding copies.
        for entry in case.pool.regions.values():
            entry.users = 0


class TestTailClock(unittest.TestCase):
    def transfer(self, *, enabled=True, profile=True):
        store = SimpleNamespace(durable=False, window_bytes=1 << 20, check_local_access=lambda: None)
        with patch.dict(os.environ, HISPARSE_WRITE_PROFILE=str(int(enabled)), clear=True):
            tx = PageTransfer(store, profile=profile)
            tx.tail_pool = TailPool(4096)
            return tx

    def append(self, tx, sync, retire):
        def submit(source, out, *args, **kwargs):
            def done():
                sync()
                out[:] = source
            return ops.Completion(SimpleNamespace(synchronize=done), release=retire)

        with patch.object(tail_batch, "write_blocks", submit):
            updates = [(None, tx, 0, 0, i) for i in range(2)]
            return tail_batch.write_tail_batch(tx, b"abcdefgh", RowLayout.linear(2, 4),
                                              RowLayout.linear(64, 4), updates, boundaries=True)

    def test_submit_event_and_visibility(self):
        tx = self.transfer()
        self.assertIsNone(tx.read_stages)
        self.assertIsNone(self.transfer(enabled=False).write_stages)
        self.assertIsNone(self.transfer(profile=False).write_stages)
        self.assertIs(tx.for_store(tx.store).write_stages, tx.write_stages)
        log = []
        refs = self.append(tx, lambda: log.append("event"), lambda: log.append("retire"))
        self.assertEqual(log, ["event", "retire"])
        self.assertEqual([bytes(x.data[:4]) for x in refs], [b"abcd", b"efgh"])
        counters = tx.stats()
        for k in ("plan", "submit", "wait", "wait_event", "scatter"):
            prefix = "write_stage_tail_" + k
            self.assertEqual(counters[prefix + "_calls"], 1)
            for unit in ("_wall_ns", "_cpu_ns"):
                self.assertGreaterEqual(counters[prefix + unit], 0)
        self.assertGreaterEqual(counters["write_stage_tail_wait_wall_ns"],
                                counters["write_stage_tail_wait_event_wall_ns"])

    def test_device_failure_is_quarantined(self):
        tx = self.transfer()

        def fail():
            raise RuntimeError("event failed")

        with patch.object(ops, "_quarantined", []), patch.object(tail_batch, "_quarantined", []) as held:
            with self.assertRaises(ops.DrainError):
                self.append(tx, fail, lambda: self.fail("unconfirmed copy retired"))
            self.assertTrue(held)
            self.assertNotIn("write_tail_batches", tx.stats())
            self.assertEqual(tx.stats()["write_stage_tail_wait_event_calls"], 1)


if __name__ == "__main__":
    unittest.main()
