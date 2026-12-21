"""Exercise the same C ABI called by the native issuer, including segmented imports."""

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

import numpy as np
import torch

from hisparse_onload import ops
from hisparse_onload.lab_gpu_hits import GpuHits
from hisparse_onload.lab_issuer_io import IssuerIO
from hisparse_onload.lab_local import HostConsumer, LocalSession
from hisparse_onload.lab_ranges import DirectGather, C4
from hisparse_onload.testing import load_test_sdk
from . import test_lab_cold_service as fixture
from .test_lab_direct import connected, setup_mock


def _ranges(pairs):
    result = []
    for page, row in pairs:
        for start, n in ((row*576, 576), (36864+row*8, 8)):
            offset = sum(s[-1] for s in result)
            result.append((page, start, offset, n))
    return np.asarray(result, dtype=np.uint32)


@unittest.skipUnless(hasattr(ops._native(), "hisparse_lab_io_create"), "requires native issuer I/O")
class NativeIOTest(unittest.TestCase):
    def setUp(self):
        self.seed = fixture.ColdServiceTest()
        self.addCleanup(self.seed.doCleanups)
        self.seed.setUp()

    @contextmanager
    def session(self, remote=None):
        f = self.seed
        session = remote or LocalSession(f.store, torch.device("cpu"))
        direct = DirectGather(f.store, session, HostConsumer(), "exact")
        try:
            if session.config.get("pool_split_bindings"):
                direct.prepare([f.pages[1]])
            direct.prepare(f.pages.values())
            gpu = GpuHits(direct, SimpleNamespace(pages=f.pages),
                          SimpleNamespace(hot=torch.empty(9*C4.page_bytes, dtype=torch.uint8)), None, C4.page_bytes)
            io = IssuerIO(direct, gpu)
            try:
                yield io
            finally:
                io.close()
        finally:
            direct.close()
        self.assertFalse(session.active)
        self.assertEqual(session.thread, get_ident())
        self.assertEqual(f.store.window_used, 0)

    def exercise(self, io):
        session = io.session
        before = session.stats()
        self.assertRaises(RuntimeError, session.close)
        self.assertRaises(RuntimeError, session.retire, self.seed.pages[1].ref)
        with ThreadPoolExecutor(1) as executor, patch.object(session, "transfer", side_effect=AssertionError):
            for pairs in [[(1, 48), (63, 63), (0, 0), (1, 63)], [(0, 2)]]:
                ranges = _ranges(pairs)
                size = len(pairs)*584
                expected = np.concatenate([self.seed.data[p, off:off+n] for p, off, _, n in ranges.tolist()])
                session.slab.fill_(77)
                rc = executor.submit(io.lib.hisparse_lab_io_read, io.ptr, ranges.ctypes.data,
                                     len(ranges), size).result(timeout=5)
                self.assertEqual(rc, 0)
                stats = io.observe()
                self.assertEqual(stats["metadata_hits"], len({p for p, _ in pairs}))
                self.assertEqual(stats["bytes"], size)
                self.assertRaises(RuntimeError, io.observe)
                np.testing.assert_equal(session.slab[:size].numpy(), expected)
                self.assertTrue((session.slab[size:] == 77).all())
        after = session.stats()
        self.assertEqual(after["direct_issuer_batches"], 2)
        self.assertEqual(after["direct_bytes"], 5*584)
        self.assertEqual(after.get("direct_control_calls"), before.get("direct_control_calls"))
        if io.local:
            self.assertEqual(after["direct_local_copy_bytes"], after["direct_bytes"])
        else:
            self.assertEqual(after["direct_wr_count"], after["direct_cqe_count"])
            self.assertGreater(after["direct_wr_count"], 0)

    def test_local_session(self):
        with self.session() as io:
            self.exercise(io)

    def test_invalid_ranges_poison_before_any_copy(self):
        with self.session() as io:
            source = _ranges([(0, 0)])
            source[1, 0] = 64
            io.session.slab.zero_()
            rc = io.lib.hisparse_lab_io_read(io.ptr, source.ctypes.data, 2, 584)
            self.assertLess(rc, 0)
            source[1, 0] = 1
            self.assertEqual(io.lib.hisparse_lab_io_read(io.ptr, source.ctypes.data, 2, 584), rc)
            self.assertRaises(OSError, io.observe)
            self.assertFalse(io.session.slab.any())

    def test_lost_completion_holds_slab(self):
        with self.session() as io:
            with patch.object(ops, "_quarantined", []) as held, patch.object(io, "_snapshot", return_value=1):
                self.assertRaises(ops.DrainError, io.close)
                self.assertEqual(held, [io])
                self.assertIn(0, io.session.active)
                self.assertIsNone(io.session.thread)
                self.assertRaises(RuntimeError, io.session.close)

    @unittest.skipUnless(os.getenv("HISPARSE_UMDK_INCLUDE_DIR") and shutil.which("openssl"), "UMDK + openssl")
    def test_remote_and_split_source(self):
        f = self.seed
        with tempfile.TemporaryDirectory() as root:
            cfg = setup_mock(Path(root), os.environ["HISPARSE_UMDK_INCLUDE_DIR"])
            cfg.update(max_pages=64)
            remote = f.make_store()
            with patch.object(load_test_sdk().ReadLease, "shm_region",
                              lambda lease: f.kv.shm_region(lease.view), create=True):
                for mode in (dict(source="arena"), dict(source="pool", pool_bytes=4 << 20, pool_isolated=True),
                             dict(source="pool", pool_bytes=4 << 20, pool_isolated=True,
                                  pool_chunk_bytes=65536, pool_split_bindings=True)):
                    with self.subTest(mode=mode):
                        with connected(dict(cfg, **mode), f.ns, lambda _: remote, "read") as session:
                            session.slab = torch.frombuffer(session.slab, dtype=torch.uint8)
                            with self.session(session) as io:
                                self.exercise(io)
                            stats = session.stats()
                            if mode.get("pool_split_bindings"):
                                self.assertEqual(stats["direct_pool_split_transfers"], 1)
                                self.assertEqual(stats["direct_pool_native_plans"], 1)
                                self.assertGreater(stats["direct_pool_split_ranges"], 0)
                            self.assertEqual(stats["direct_source_copy_bytes"],
                                             0 if mode["source"] == "pool" else 64*C4.page_bytes)
                        self.assertEqual(remote.window_used, 0)
