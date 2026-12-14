import ctypes as C
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import torch

from hisparse_onload.host_cache_transport import pinned_bytes
from hisparse_onload.multirail import MultiRailProvider, RailLimits
from hisparse_onload.ops import DrainError, _quarantined
from hisparse_onload.registered_transport import RegisteredRailTransport
from hisparse_onload.testing import fixture_store
from hisparse_onload.urma_host_cache import (
    CONTEXT, LANE, SOURCE_SLICE, HostWriteQueues, NativeHostCacheExporter, NativeHostSlotRegistrar, coherent_host_visibility,
)
from hisparse_onload.urma_owner import _Binding, load_write_library, open_registered_pool_endpoint

ROOT = Path(__file__).resolve().parents[1]


def capsule(ptr, name):
    new = C.pythonapi.PyCapsule_New
    new.argtypes, new.restype = [C.c_void_p, C.c_char_p, C.c_void_p], C.py_object
    return new(ptr, name, None)


class TestHostSlotTransport(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        include = os.environ.get("HISPARSE_URMA_INCLUDE_DIR")
        if not include:
            include = next((str(p) for p in (ROOT / "umdk/src/urma/lib/urma/core/include", Path("/usr/include/ub/umdk/urma"))
                            if (p / "urma_api.h").is_file()), None)
        cc = shutil.which(os.environ.get("CC", "cc"))
        if not include or not cc:
            raise unittest.SkipTest("B089 headers and a C compiler required for native host-slot fixture")
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        native = ROOT / "hisparse_onload/native"
        library = Path(temp.name) / "test_host_cache.so"
        subprocess.run([cc, "-std=gnu11", "-Werror", "-Wall", "-Wextra", "-fPIC", "-shared",
                        "-DHISPARSE_URMA_OWNER_FIXTURE", "-I", include, "-I", str(native),
                        str(native / "urma_writes.c"), str(native / "urma_host_cache.c"),
                        str(ROOT / "onload_tests/test_urma_writes.c"), str(ROOT / "onload_tests/urma_host_cache_fixture.c"),
                        "-o", str(library)], check=True)
        cls.lib = load_write_library(library)
        cls.lib.fixture_host_context.argtypes = [C.c_int]
        cls.lib.fixture_host_context.restype = C.c_void_p
        cls.lib.test_queue_new.argtypes = [C.c_uint32, C.c_void_p, C.c_void_p, C.c_uint32]
        cls.lib.test_queue_new.restype = C.POINTER(_Binding)
        cls.lib.test_queue_free.argtypes = [C.POINTER(_Binding)]

    def setUp(self):
        self.lib.test_reset()
        self.lib.fixture_fail_register(0)
        self.store = fixture_store(128)
        self.ref = self.store.put("v1", bytes(range(32)))
        page = os.sysconf("SC_PAGE_SIZE")
        backing = torch.full((page * 2,), 0xee, dtype=torch.uint8)
        self.slab = backing.narrow(0, (-backing.data_ptr()) % page, page)
        self.rails = ("first", "second")
        self.contexts = {r: capsule(self.lib.fixture_host_context(i), CONTEXT) for i, r in enumerate(self.rails)}
        self.borrowed = None
        self.receipts = []

        def resolve(key):
            if key != self.ref.key:
                raise PermissionError("page outside source session")
            return self.store, self.ref

        def claim(descriptor, *, rails):
            self.receipts.append(descriptor)
            return self.exporter.claim_host_slot(descriptor, rails=rails)

        def queues(view, *, rails):
            import numpy as np
            # The fixture's source capsule starts one byte into its mocked MR.
            start = np.frombuffer(view, dtype=np.uint8).ctypes.data
            registered = start - 1 if self.borrowed == "exact" else start
            q = [self.lib.test_queue_new(i + 1, registered, self.slab.data_ptr(), view.nbytes + 2)
                 for i in range(len(rails))]
            slices = {r: capsule(x.contents.source, SOURCE_SLICE) for r, x in zip(rails, q)} if self.borrowed else None
            def release():
                for queue in q:
                    self.lib.test_queue_free(queue)
            return HostWriteQueues({r: capsule(x.contents.lane, LANE) for r, x in zip(rails, q)},
                                   lambda **kw: None, lambda **kw: None, release, slices)

        self.exporter = NativeHostCacheExporter(None, contexts=self.contexts,
                                                write_library=self.lib, sync_for_cpu=coherent_host_visibility(self.lib))
        registrar = NativeHostSlotRegistrar(None, claim_host_slot=claim, acquire_queues=queues, write_library=self.lib)
        endpoint = open_registered_pool_endpoint(dict.fromkeys(self.rails, RailLimits(32, 4, 2, True)),
                                                resolve_object=resolve, register_slices=registrar, write_library=self.lib)
        self.provider = MultiRailProvider(RegisteredRailTransport(endpoint, self.exporter), self.rails,
                                          stripe_threshold_bytes=8, max_wr_bytes=16, max_src_sge=2, queue_depth=2,
                                          profile=True)

    def register_mock_cpu(self):
        # Only CUDA pinning is substituted. The native A register/B import/WRITE/barrier/revoke path still executes.
        with (patch("hisparse_onload.host_cache_transport.pinned_bytes", side_effect=lambda b: b.numel()),
              patch("hisparse_onload.urma_host_cache.pinned_bytes", side_effect=lambda b: b.numel())):
            return self.provider.register_host_cache(self.slab)

    def test_native_two_rail_recycled_slots_and_sentinels(self):
        with self.assertRaisesRegex(ValueError, "CUDA-pinned"):
            pinned_bytes(self.slab)
        handle = self.register_mock_cpu()
        self.assertEqual(self.lib.fixture_active_segments(), 2)
        for offset in (3, 47, 3):
            with self.subTest(offset=offset):
                n = handle.fill(self.ref.key, 32, self.ref.digest, offset)
                self.assertEqual(n, 32)
                self.assertEqual(self.slab[offset:offset + 32].tolist(), list(range(32)))
                self.assertEqual(self.lib.fixture_active_segments(), 2)
        self.assertEqual(self.slab[[0, 2, 35, 46, 79, 95]].tolist(), [0xee] * 6)
        self.assertEqual(len(set(self.receipts)), 3)
        with self.assertRaises(PermissionError):
            self.exporter.claim_host_slot(self.receipts[0], rails=self.rails)
        for offset in (-1, self.slab.numel() - 31):
            with self.assertRaises(ValueError):
                handle.fill(self.ref.key, 32, self.ref.digest, offset)
        with self.assertRaises(PermissionError):
            handle.fill("other", 32, self.ref.digest, 16)
        self.assertEqual(self.provider.stats(), dict.fromkeys(self.rails, {}))
        self.assertEqual(sum(v["completed_bytes"] for v in handle.stats()["rail_profile"].values()), 96)
        self.assertEqual(handle.stats()["confirmed_bytes"], 96)
        self.assertEqual(self.store.window_used, 0)
        handle.close()
        handle.close()
        self.assertEqual(self.lib.fixture_active_segments(), 0)
        self.assertEqual(handle.stats()["unregisters"], 1)
        with self.assertRaises(ValueError):
            handle.fill(self.ref.key, 32, self.ref.digest, 16)

    def test_registered_owner_extent_must_match_exact_verified_data(self):
        handle = self.register_mock_cpu()
        self.borrowed = "exact"
        self.lib.fixture_fail_register(1)  # Existing source MR is borrowed, no new pin may be attempted.
        handle.fill(self.ref.key, 32, self.ref.digest, 11)
        self.assertEqual(self.slab[11:43].tolist(), list(range(32)))
        self.borrowed = "wrong-offset"
        with self.assertRaisesRegex(PermissionError, "bind"):
            handle.fill(self.ref.key, 32, self.ref.digest, 129)
        self.assertEqual(self.slab[129:161].tolist(), [0xee] * 32)
        self.assertEqual(handle.stats()["confirmed_fills"], 1)
        self.assertEqual(self.store.window_used, 0)
        handle.close()
        self.assertEqual(self.lib.fixture_active_segments(), 0)

    def test_connections_on_same_context_reuse_one_local_registration(self):
        self.exporter._contexts[self.rails[1]] = self.contexts[self.rails[0]]
        handle = self.register_mock_cpu()
        self.assertEqual((handle.stats()["registered_rails"], handle.stats()["registered_segments"]), (2, 1))
        self.assertEqual(self.lib.fixture_active_segments(), 1)
        handle.close()

    def test_unaligned_external_subviews_are_not_registered(self):
        self.slab = self.slab[1:]
        with self.assertRaisesRegex(ValueError, "page-aligned"):
            self.register_mock_cpu()
        self.assertEqual(self.lib.fixture_active_segments(), 0)

    def test_partial_registration_rolls_back(self):
        self.lib.fixture_fail_register(2)
        with self.assertRaises(OSError):
            self.register_mock_cpu()
        self.assertEqual(self.lib.fixture_active_segments(), 0)

    def test_active_overlap_and_disjoint_fill(self):
        handle = self.register_mock_cpu()
        original = self.exporter._sync
        def sync(slab, offset, size, *, timeout_s):
            self.exporter._sync = original
            with self.assertRaises(BufferError):
                handle.fill(self.ref.key, 32, self.ref.digest, offset + 1)
            with self.assertRaises(BufferError):
                handle.close()
            handle.fill(self.ref.key, 32, self.ref.digest, 64)
            original(slab, offset, size, timeout_s=timeout_s)
        self.exporter._sync = sync
        handle.fill(self.ref.key, 32, self.ref.digest, 0)
        handle.close()

    def test_unconfirmed_visibility_never_reuses_or_unregisters_slab(self):
        handle = self.register_mock_cpu()
        seen = len(_quarantined)
        try:
            with patch.object(self.exporter, "_sync", side_effect=TimeoutError()):
                with self.assertRaises(DrainError):
                    handle.fill(self.ref.key, 32, self.ref.digest, 4)
            self.assertTrue(handle.stats()["quarantined"])
            self.assertEqual(handle.stats()["confirmed_bytes"], 0)
            with self.assertRaises(DrainError):
                handle.fill(self.ref.key, 32, self.ref.digest, 4)
            with self.assertRaises(DrainError):
                handle.close()
        finally:
            # The fixture made its writes synchronously. Only it can certify teardown after the injected lost ACK.
            cache, _, lease = _quarantined[-1]
            lease._done.drained = True
            lease._group._owner_drained = True
            lease.release()
            cache._active.clear()
            cache._uncertain = False
            cache.close()
            del _quarantined[seen:]
