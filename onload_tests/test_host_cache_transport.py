import ctypes as C
from concurrent.futures import ThreadPoolExecutor
import errno
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
from threading import Event
from time import monotonic
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import torch

from hisparse_onload.host_cache_transport import pinned_bytes
from hisparse_onload.multirail import MultiRailProvider, RailLimits
from hisparse_onload.ops import DrainError, _quarantined
from hisparse_onload.owner_fill import OwnerFillService
from hisparse_onload.registered_transport import RegisteredRailTransport
from hisparse_onload.testing import fixture_store
from hisparse_onload.urma_host_cache import (
    CONTEXT, GRANT, LANE, SOURCE_SLICE, HostWriteQueues, NativeHostCacheExporter, NativeHostSlotRegistrar,
    _Segment, coherent_host_visibility,
)
from hisparse_onload.urma_owner import (
    _Binding, _CQE, _Range, OwnerQueueStats, OwnerWriteGroup, load_write_library, open_registered_pool_endpoint,
)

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
        self.shared_queues = None
        self.receipts = []

        def resolve(key):
            if key != self.ref.key:
                raise PermissionError("page outside source session")
            return self.store, self.ref

        def claim(descriptor, *, rails):
            self.receipts.append(descriptor)
            offset, size, wire = self.exporter.claim_host_slot(descriptor, rails=rails)
            reply = json.dumps([offset, size, {r: value.hex() for r, value in wire.items()}])
            offset, size, encoded = json.loads(reply)
            return offset, size, {r: bytes.fromhex(value) for r, value in encoded.items()}

        def queues(view, *, rails):
            import numpy as np
            # The fixture's source capsule starts one byte into its mocked MR.
            start = np.frombuffer(view, dtype=np.uint8).ctypes.data
            registered = start - 1 if self.borrowed == "exact" else start
            q = self.shared_queues
            if not q:
                q = [self.lib.test_queue_new(i + 1, registered, self.slab.data_ptr(), view.nbytes + 2)
                     for i in range(len(rails))]
                if self.shared_queues is not None:
                    self.shared_queues = q
                    for queue in q:
                        self.addCleanup(self.lib.test_queue_free, queue)
            slices = {r: capsule(x.contents.source, SOURCE_SLICE) for r, x in zip(rails, q)} if self.borrowed else None
            def release():
                if self.shared_queues is None:
                    for queue in q:
                        self.lib.test_queue_free(queue)
            return HostWriteQueues({r: capsule(x.contents.lane, LANE) for r, x in zip(rails, q)},
                                   lambda **kw: None, lambda **kw: None, release, slices)

        self.exporter = NativeHostCacheExporter(None, contexts=self.contexts,
                                                write_library=self.lib, sync_for_cpu=coherent_host_visibility(self.lib))
        registrar = NativeHostSlotRegistrar(None, claim_host_slot=claim, acquire_queues=queues, write_library=self.lib)
        self.registrar = registrar
        self.resolve = resolve
        endpoint = open_registered_pool_endpoint(dict.fromkeys(self.rails, RailLimits(32, 4, 2, True)),
                                                resolve_object=resolve, register_slices=registrar, write_library=self.lib)
        self.provider = MultiRailProvider(RegisteredRailTransport(endpoint, self.exporter), self.rails,
                                          stripe_threshold_bytes=8, max_wr_bytes=16, max_src_sge=2, queue_depth=2,
                                          profile=True)

    def test_kernel_gpu_slot_import_gather_and_revoke(self):
        lib = self.lib
        bind = lib.hso_urma_bind_gpu_slot
        ptr, u64 = C.c_void_p, C.c_uint64
        bind.argtypes = [ptr, u64, u64, ptr, C.POINTER(_Segment), u64, u64, C.POINTER(ptr)]
        data = (C.c_uint8 * 10)(*range(10))
        queue = lib.test_queue_new(1, data, self.slab.data_ptr(), len(data))
        self.addCleanup(lib.test_queue_free, queue)
        lane, borrowed = queue.contents.lane, queue.contents.source
        view = C.addressof(data) + 1
        wire = _Segment(uasid=7, token_id=43, va=self.slab.data_ptr(), length=len(self.slab), attr=0x9c0)
        handle = ptr()
        for source in (borrowed, None):
            with self.subTest(borrowed=source is not None):
                self.slab.fill_(0xee)
                self.assertEqual(bind(lane, view, 8, source, wire, 13, 3, C.byref(handle)), 0)
                try:
                    self.assertEqual(lib.fixture_active_segments(), 1 if source else 2)
                    binding = C.cast(handle, C.POINTER(_Binding)).contents
                    ranges = (_Range * 2)((0, 1), (6, 2))
                    status = C.c_int()
                    post = lib.hso_urma_post_write
                    args = (lane, binding.source, binding.destination)
                    self.assertNotEqual(post(*args, 1, ranges, 2, 40, C.byref(status)), 0)
                    self.assertEqual(post(*args, 0, ranges, 2, 41, C.byref(status)), 0)
                    event = _CQE()
                    self.assertEqual(lib.hso_urma_poll(lane, C.byref(event), 1), 1)
                    self.assertEqual((event.wr_id, event.nbytes, event.status), (41, 3, 0))
                    self.assertEqual(self.slab[12:17].tolist(), [0xee, 1, 7, 8, 0xee])
                finally:
                    self.assertEqual(lib.hso_urma_release_host_slot(handle), 0)
                self.assertEqual(lib.fixture_active_segments(), 0)
        self.assertEqual(lib.hso_urma_bind_host_slot(lane, view, 8, borrowed, wire, 13, C.byref(handle)), -errno.EACCES)
        self.assertFalse(handle)
        for field, val, err in (("token", 7, errno.EACCES), ("attr", 0x9c1, errno.EACCES),
                                ("attr", 0x9e0, errno.EACCES), ("uasid", 4, errno.EXDEV),
                                ("length", 15, errno.ERANGE)):
            with self.subTest(field=field, value=val):
                bad = _Segment.from_buffer_copy(wire)
                setattr(bad, field, val)
                self.assertEqual(bind(lane, view, 8, borrowed, bad, 13, 3, C.byref(handle)), -err)
                self.assertFalse(handle)
        lib.fixture_corrupt_import(1)
        self.addCleanup(lib.fixture_corrupt_import, 0)
        self.assertEqual(bind(lane, view, 8, None, wire, 13, 3, C.byref(handle)), -errno.EPROTO)
        self.assertEqual(lib.hso_urma_release_host_slot(handle), 0)
        self.assertEqual(lib.fixture_active_segments(), 0)

    def register_mock_cpu(self):
        # Only CUDA pinning is substituted. The native A register/B import/WRITE/barrier/revoke path still executes.
        with (patch("hisparse_onload.host_cache_transport.pinned_bytes", side_effect=lambda b: b.numel()),
              patch("hisparse_onload.urma_host_cache.pinned_bytes", side_effect=lambda b: b.numel())):
            return self.provider.register_host_cache(self.slab)

    def use_owner_fill(self, *, posted_length_on_zero=False, fault=None, threshold=8, max_wr_bytes=16):
        endpoint = self.provider.transport._owner
        self.service = OwnerFillService(endpoint, self.rails, max_wr_bytes=max_wr_bytes, queue_depth=2,
                                        timeout_s=3, posted_length_on_zero=posted_length_on_zero)
        self.calls = []

        def rpc(request):
            received = json.loads(json.dumps(request))
            self.calls.append(received)
            response = self.service.fill_host_slot(received)
            if fault == "lost":
                raise TimeoutError("lost owner reply")
            if fault == "nonce":
                response["call"] = "different request"
            return json.loads(json.dumps(response))

        proxy = SimpleNamespace(limits=endpoint.limits, fill_host_slot=rpc)
        self.provider = MultiRailProvider(RegisteredRailTransport(proxy, self.exporter), self.rails,
                                          stripe_threshold_bytes=threshold, max_wr_bytes=max_wr_bytes, max_src_sge=1,
                                          queue_depth=2, profile=True, owner_fill=True)

    def test_owner_fill_groups_two_queues_without_extra_forward_calls(self):
        stats = OwnerQueueStats()
        self.provider.transport._owner = open_registered_pool_endpoint(
            dict.fromkeys(self.rails, RailLimits(32, 4, 2, True)), resolve_object=self.resolve,
            register_slices=self.registrar, write_library=self.lib, post_chain=2, spin_polls=2, stats=stats)
        self.use_owner_fill(max_wr_bytes=8, posted_length_on_zero=True)
        self.lib.test_zero_completion(1)
        self.lib.test_skip_polls(2)
        handle = self.register_mock_cpu()
        self.assertEqual(handle.fill(self.ref.key, 32, self.ref.digest, 11), 32)
        self.assertEqual(self.slab[10:44].tolist(), [0xee, *range(32), 0xee])
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(handle.stats()["owner_zero_length_cqes"], 4)
        self.assertEqual(stats.snapshot(), dict(
            groups=1, post_calls=2, chain_calls=2, posted_wrs=4, posted_sges=4, poll_calls=4,
            empty_polls=2, completion_batches=1, completion_events=4, activity_waits=0))
        handle.close()
        self.assertEqual(self.lib.fixture_active_segments(), 0)

    def test_owner_single_forward_and_reverse_calls_two_rail_receipt(self):
        self.use_owner_fill()
        handle = self.register_mock_cpu()
        self.assertEqual(handle.fill(self.ref.key, 32, self.ref.digest, 11), 32)
        self.assertEqual(self.slab[10:44].tolist(), [0xee, *range(32), 0xee])
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.calls[0]["rails"], list(self.rails))
        self.assertEqual(self.receipts, [self.calls[0]["grant"]])
        with self.assertRaises(PermissionError):
            self.exporter.claim_host_slot(self.receipts[0], rails=self.rails)
        stats = handle.stats()
        self.assertEqual((stats["owner_fill_calls"], stats["owner_zero_length_cqes"]), (1, 0))
        self.assertGreater(stats["owner_fill_rpc_ns"], 0)
        for counts in stats["rail_profile"].values():
            self.assertEqual((counts["posted_bytes"], counts["completed_bytes"]), (16, 16))
            self.assertEqual((counts["posted_wrs"], counts["completed_wrs"]), (1, 1))
        self.assertEqual(self.store.window_used, 0)
        handle.close()
        self.assertEqual(self.lib.fixture_active_segments(), 0)

    def test_owner_zero_completion_is_explicit_and_accounts_actual_posts(self):
        self.use_owner_fill(posted_length_on_zero=True, threshold=64)
        self.lib.test_zero_completion(1)
        handle = self.register_mock_cpu()
        for i in range(2):
            offset = i * 64 + 1
            self.assertEqual(handle.fill(self.ref.key, 32, self.ref.digest, offset), 32)
            self.assertEqual(self.slab[offset:offset + 32].tolist(), list(range(32)))
        self.assertEqual([call["rails"] for call in self.calls], [["first"], ["second"]])
        stats = handle.stats()
        self.assertEqual(stats["owner_zero_length_cqes"], 4)
        self.assertEqual(stats["confirmed_bytes"], 64)
        self.assertEqual([r["completed_bytes"] for r in stats["rail_profile"].values()], [32, 32])
        handle.close()
        self.assertEqual(self.lib.fixture_active_segments(), 0)

    def test_owner_refuses_unadvertised_endpoint_before_registration(self):
        self.provider = MultiRailProvider(self.provider.transport, self.rails, stripe_threshold_bytes=8,
                                          max_wr_bytes=16, max_src_sge=1, queue_depth=2, owner_fill=True)
        with self.assertRaisesRegex(NotImplementedError, "fill_host_slot"):
            self.register_mock_cpu()
        self.assertEqual(self.lib.fixture_active_segments(), 0)
        self.assertFalse(self.receipts)

    def test_owner_rejects_invalid_call_or_budget_before_reading_source(self):
        self.use_owner_fill()
        request = dict(version=1, call="a" * 32, key=self.ref.key, size=32, digest=self.ref.digest,
                       grant=[GRANT, "c" * 48], rails=list(self.rails), max_wr_bytes=16, queue_depth=2)
        missing = request.copy()
        del missing["call"]
        invalid = [missing, dict(request, call="g" * 32), dict(request, call="a" * 31),
                   dict(request, version=True), dict(request, max_wr_bytes=16.0), dict(request, queue_depth=2.0),
                   dict(request, key=""), dict(request, digest=None), dict(request, grant=None),
                   dict(request, rails=["first", "first"]), dict(request, rails=["ungranted"])]
        with patch.object(self.service._owner, "acquire_verified_source", side_effect=AssertionError("source acquired")):
            for bad in invalid:
                with self.subTest(bad), self.assertRaises(ValueError):
                    self.service.fill_host_slot(bad)
        self.assertFalse(self.receipts)
        self.assertEqual(self.store.window_used, 0)

    def assert_owner_quarantined(self, *, expected_claims=1):
        seen = len(_quarantined)
        handle = self.register_mock_cpu()
        try:
            with self.assertRaises(DrainError):
                handle.fill(self.ref.key, 32, self.ref.digest, 11)
            self.assertTrue(handle.stats()["quarantined"])
            self.assertEqual(handle.stats()["confirmed_bytes"], 0)
            self.assertEqual(self.store.window_used, 0)
            with self.assertRaises(DrainError):
                handle.fill(self.ref.key, 32, self.ref.digest, 80)
            with self.assertRaises(DrainError):
                handle.close()
            self.assertEqual(len(self.calls), 1)
            self.assertEqual(len(self.receipts), expected_claims)
            self.assertEqual(self.lib.fixture_active_segments(), 2)
        finally:
            # Only the synchronous fake hardware can prove drain after injecting a lost receipt.
            for grant in list(self.exporter._grants.values()):
                grant.release()
            handle._active.clear()
            handle._uncertain = False
            handle.close()
            del _quarantined[seen:]
        self.assertEqual(self.lib.fixture_active_segments(), 0)

    def test_owner_rejects_zero_completion_without_explicit_quirk(self):
        self.use_owner_fill()
        self.lib.test_zero_completion(1)
        self.assert_owner_quarantined()

    def test_owner_rejects_unsuccessful_zero_completion_even_with_quirk(self):
        self.use_owner_fill(posted_length_on_zero=True)
        self.lib.test_zero_completion(-1)
        self.assert_owner_quarantined()

    def test_owner_wrong_call_id_quarantines_slot(self):
        self.use_owner_fill(fault="nonce")
        self.assert_owner_quarantined()

    def test_owner_lost_receipt_quarantines_slot(self):
        self.use_owner_fill(fault="lost")
        self.assert_owner_quarantined()

    def test_owner_expired_after_bind_does_not_post_to_idle_rail(self):
        self.use_owner_fill()
        with patch("hisparse_onload.owner_fill.monotonic", side_effect=[100.0, 104.0]):
            self.assert_owner_quarantined()
        self.assertEqual(self.slab[11:43].tolist(), [0xee] * 32)

    def test_owner_late_successful_fence_is_not_a_receipt(self):
        self.use_owner_fill()
        now = monotonic()
        with patch("hisparse_onload.owner_fill.monotonic", side_effect=[now, now, now + 4]):
            self.assert_owner_quarantined()
        self.assertEqual(self.slab[11:43].tolist(), list(range(32)))

    def test_consumer_late_successful_visibility_does_not_publish_slot(self):
        self.use_owner_fill()
        sync = self.exporter._sync

        def delayed_sync(*args, **kwargs):
            sync(*args, **kwargs)
            clock.return_value += int(self.provider.timeout * 1e9) + 1

        with (patch("hisparse_onload.owner_fill.perf_counter_ns", return_value=0) as clock,
              patch.object(self.exporter, "_sync", side_effect=delayed_sync) as fence):
            self.assert_owner_quarantined()
            fence.assert_called_once()
        self.assertEqual(self.slab[11:43].tolist(), list(range(32)))

    def test_failed_owner_rejects_before_source_acquisition_or_claim(self):
        self.use_owner_fill()
        self.service._leave(self.rails, True)
        with patch.object(self.service._owner, "acquire_verified_source") as acquire:
            self.assert_owner_quarantined(expected_claims=0)
            acquire.assert_not_called()
        self.assertEqual(self.slab[11:43].tolist(), [0xee] * 32)

    def test_owner_failed_while_binding_releases_unposted_group_only(self):
        self.use_owner_fill()
        enter = self.service._enter

        def fail_other_group(rails, deadline):
            self.service._busy.update(rails)
            self.service._leave(rails, True)
            enter(rails, deadline)

        with patch.object(self.service, "_enter", side_effect=fail_other_group):
            self.assert_owner_quarantined()
        self.assertEqual(self.slab[11:43].tolist(), [0xee] * 32)
        self.assertEqual(self.service._busy, set(self.rails))
        self.assertTrue(self.service._failed)

    def test_owner_shares_queues_only_after_first_group_drains(self):
        self.use_owner_fill()
        self.shared_queues = []
        handle = self.register_mock_cpu()
        poll = OwnerWriteGroup.wait_completions
        enter = self.service._enter
        polling, competing, release = Event(), Event(), Event()

        def delayed_poll(group, *, timeout_s):
            if not polling.is_set():
                polling.set()
                self.assertTrue(release.wait(2))
            return poll(group, timeout_s=timeout_s)

        def observe_contention(rails, deadline):
            if polling.is_set():
                competing.set()
            return enter(rails, deadline)

        with (patch.object(OwnerWriteGroup, "wait_completions", delayed_poll),
              patch.object(self.service, "_enter", side_effect=observe_contention),
              ThreadPoolExecutor(2) as pool):
            try:
                first = pool.submit(handle.fill, self.ref.key, 32, self.ref.digest, 3)
                self.assertTrue(polling.wait(2))
                second = pool.submit(handle.fill, self.ref.key, 32, self.ref.digest, 91)
                self.assertTrue(competing.wait(2))
                self.assertEqual(self.slab[91:123].tolist(), [0xee] * 32)
            finally:
                release.set()
            self.assertEqual((first.result(timeout=3), second.result(timeout=3)), (32, 32))
        self.assertEqual(self.slab[3:35].tolist(), list(range(32)))
        self.assertEqual(self.slab[91:123].tolist(), list(range(32)))
        self.assertEqual(len(self.shared_queues), 2)
        self.assertEqual(self.store.window_used, 0)
        handle.close()
        self.assertEqual(self.lib.fixture_active_segments(), 0)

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
