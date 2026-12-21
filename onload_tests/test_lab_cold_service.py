"""Packed CUDA mailbox ABI, CPU lease handoff and real READ posting against mock URMA."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
from pathlib import Path
import shutil
import tempfile
from threading import get_ident
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from uuid import uuid4

import numpy as np
import torch

from hisparse_onload import PageTransfer, lab_ranges, ops
from hisparse_onload.lab_cold_service import ColdService
from hisparse_onload.lab_gpu_hits import GpuHits
from hisparse_onload.lab_local import HostConsumer, LocalSession
from hisparse_onload.lab_ranges import C4, DirectGather
from hisparse_onload.testing import load_test_sdk
from . import test_lab_pool as pool
from .test_lab_direct import connected, setup_mock

_EXT = getattr(lab_ranges, "_extension", None)
_REFILL = hasattr(ops._native(), "hisparse_lab_refill") and hasattr(_EXT, "worker_plan")
_PITCH = C4.page_bytes


def _tickets(rows):
    return np.array([[(s << 16) | d, k] for s, d, k in rows], dtype=np.int32)


@unittest.skipUnless(hasattr(_EXT, "miss_plan"), "rebuild HISPARSE_WITH_LAB_PLAN")
class PackedTicketTest(unittest.TestCase):
    def test_equivalent_to_physical_slot_plan(self):
        rng = np.random.default_rng(411)
        for n in (1, 2, 63, 64, 65, 227, 512):
            for capacity in (64, 256, 4032):
                src = rng.choice(4096, n, replace=False).tolist()
                dst = rng.choice(512, n, replace=False).tolist()
                slots = [-1] * max(0, n-capacity) + rng.choice(capacity, min(n, capacity), replace=False).tolist()
                tickets = _tickets(zip(src, dst, slots))
                expected = _EXT.worker_plan([(s+64, d+64) for s, d in zip(src, dst)], 9*_PITCH, 0, 0, 0)
                self.assertEqual(_EXT.miss_plan(tickets, capacity), expected)

    def test_invalid_shape_source_target_admission(self):
        good = _tickets([(0, 0, 0), (4095, 511, 63)])
        for bad in (good[:0], good[::-1], good[:, :1], good.ravel(), good.view(np.float32),
                    good.astype(np.int64), np.zeros((513, 2), dtype=np.int32)):
            with self.assertRaises((ValueError, BufferError)):
                _EXT.miss_plan(bad, 64)
        for ticket in ((0, 1, 1), (1, 0, 1), (4096, 1, 1), (1, 512, 1), (1, 1, 0),
                       (1, 1, -2), (1, 1, -1), (1, 1, 64)):
            with self.subTest(ticket=ticket), self.assertRaises(ValueError):
                _EXT.miss_plan(_tickets([(0, 0, 0), ticket]), 64)
        for capacity in (0, 65, 4096):
            with self.assertRaises(ValueError):
                _EXT.miss_plan(good, capacity)


@unittest.skipUnless(_REFILL, "build native C4 planner and host refill")
class ColdServiceTest(unittest.TestCase):
    def setUp(self):
        self.ns = "lab-" + uuid4().hex
        with patch.object(pool, "SIZES", (64*_PITCH,)):
            self.kv = pool.MappedKV()
        self.kv.slots = iter((0, i*_PITCH) for i in range(64))
        self.addCleanup(self.kv.close)
        self.store = self.make_store()
        self.tx = PageTransfer(self.store, profile=True)
        self.owner = self.store.private_request()
        self.addCleanup(self.owner.close)
        self.pages = {}
        self.data = np.random.default_rng(412).integers(0, 256, (64, _PITCH), dtype=np.uint8)
        for i, data in enumerate(self.data, 1):
            ref = self.owner.put(str(i), data.tobytes())
            self.pages[i] = SimpleNamespace(ref=ref, valid=(1 << 64)-1, users=1, owner=self.owner,
                                            transfer=self.tx.for_store(self.owner.store))
        self.scatter = np.zeros((1024, 3), np.uint32)
        self.rows = [(4095, 0, 0), (0, 511, 63), (63, 17, 3), (64, 65, 4)]
        self.tickets = _tickets(self.rows)

    def make_store(self):
        return load_test_sdk().HiSparseStore(self.kv, _PITCH*64, namespace=self.ns,
                                              integrity_mode="standard", packed_intervals=False, profile=True)

    @contextmanager
    def service(self, session=None):
        session = session or LocalSession(self.store, torch.device("cpu"))
        direct = DirectGather(self.store, session, HostConsumer(), "exact")
        try:
            direct.prepare(self.pages.values())
            work = SimpleNamespace(hot=torch.empty(9*_PITCH, dtype=torch.uint8))
            gpu = GpuHits(direct, SimpleNamespace(pages=self.pages), work, None, _PITCH)
            yield ColdService(direct, gpu)
        finally:
            direct.close()
        self.assertEqual(self.store.window_used, 0)

    def exercise(self, service):
        session = service.session
        before = session.stats()
        with ThreadPoolExecutor(1) as executor:
            def run(fn, *args):
                return executor.submit(fn, *args).result(timeout=5)

            self.assertRaises(RuntimeError, session.close)
            run(service.start_issuer)
            try:
                self.assertRaises(RuntimeError, service.cancel)
                self.assertRaises(RuntimeError, service.start_issuer)
                self.assertRaises(RuntimeError, service.read, self.tickets, self.scatter)
                self.assertRaises(RuntimeError, session.retire, self.pages[1].ref)
                result = run(service.read, self.tickets, self.scatter)
                self.assertEqual(result["gpu_refill_rows"], 4)
                self.assertEqual(session.stats()["direct_bytes"], 4*584)
                self.assertEqual(session.stats().get("direct_control_calls"), before.get("direct_control_calls"))
                self.assertEqual(self.tx.stats()["read_direct_pages"], 3)
                self.assertRaises(RuntimeError, service.drain)
                self.assertRaises(RuntimeError, run, service.stop_issuer)
                self.assertRaises(RuntimeError, run, service.read, self.tickets, self.scatter)
                pos = 0
                for src, dst, size in self.scatter[:8].tolist():
                    self.assertEqual(src, pos)
                    pos += size
                    service.gpu.work.hot[dst:dst+size] = session.slab[src:src+size]
                self.assertEqual(pos, 4*584)
                for src, dst, slot in self.rows:
                    for plane, width in ((0, 576), (36864, 8)):
                        start = plane + src%64*width
                        expected = self.data[src//64, start:start+width]
                        for buf, row in ((service.gpu.work.hot, dst), (service.gpu.cache, slot)):
                            out = row//64*_PITCH + plane + row%64*width
                            np.testing.assert_equal(buf[out:out+width].numpy(), expected)
                run(service.drain)
                service.miss_plan = None
                run(service.read, self.tickets, self.scatter)
                self.assertEqual(session.stats()["direct_transfers"], 2)
                self.assertEqual(self.tx.stats()["read_submits"], 2)
            finally:
                run(service.drain)
                run(service.stop_issuer)
        self.assertEqual(session.thread, get_ident())
        self.assertFalse(session.active)

    def test_local_lease_release_and_scatter(self):
        with self.service() as service:
            self.exercise(service)

    def test_cancel_before_start(self):
        with self.service() as service:
            service.cancel()
            self.assertEqual(service.session.thread, get_ident())
            self.assertRaises(RuntimeError, service.start_issuer)

    def test_stale_guard_fails_before_transfer(self):
        with self.service() as service:
            service.start_issuer()
            self.pages[1].users = 0
            self.assertRaises(ValueError, service.read, self.tickets, self.scatter)
            self.assertNotIn("direct_transfers", service.session.stats())
            service.stop_issuer()

    def test_no_publication_or_reuse_after_refill_failure(self):
        with self.service() as service:
            service.start_issuer()
            with patch.object(service.gpu, "refill", return_value=-1):
                self.assertRaises(ValueError, service.read, self.tickets, self.scatter)
            self.assertFalse(service.session.active)
            self.assertFalse(self.scatter.any())
            self.assertRaises(RuntimeError, service.read, self.tickets, self.scatter)
            service.stop_issuer()

    @unittest.skipUnless(os.getenv("HISPARSE_UMDK_INCLUDE_DIR") and shutil.which("openssl"), "UMDK + openssl")
    def test_remote_issuer_and_reclaim(self):
        with tempfile.TemporaryDirectory() as root:
            cfg = setup_mock(Path(root), os.environ["HISPARSE_UMDK_INCLUDE_DIR"])
            cfg.update(max_pages=64)
            remote = self.make_store()
            with patch.object(load_test_sdk().ReadLease, "shm_region",
                              lambda lease: self.kv.shm_region(lease.view), create=True):
                for mode in (dict(source="arena"), dict(source="pool", pool_bytes=4 << 20, pool_isolated=True)):
                    with self.subTest(source=mode["source"]):
                        self.tx = PageTransfer(self.store, profile=True)
                        for page in self.pages.values():
                            page.transfer = self.tx.for_store(self.owner.store)
                        with connected(dict(cfg, **mode), self.ns, lambda _: remote, "read") as session:
                            session.slab = torch.frombuffer(session.slab, dtype=torch.uint8)
                            with self.service(session) as service:
                                self.exercise(service)
                            stats = session.stats()
                            self.assertEqual(stats["direct_write_requests"], 0)
                            if mode["source"] == "pool":
                                self.assertEqual(stats["direct_source_copy_bytes"], 0)
                        self.assertEqual(remote.window_used, 0)
