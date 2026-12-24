"""Exercise WRITE, remote visibility and READ against the URMA C submission fixture."""

import ctypes as C
from dataclasses import replace
from functools import partial
from hashlib import sha256
import json
from mmap import mmap, PAGESIZE
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
from types import SimpleNamespace
from unittest import TestCase, SkipTest
from unittest.mock import Mock, patch

from hisparse_onload.append_control import AppendOwner, AppendProvider
from hisparse_onload.append_urma import (
    AppendWindow, AppendTicket, AppendReadView, bind_append_window, open_append_session,
)
from hisparse_onload.multirail import PostRejected
from hisparse_onload.ops import DrainError
from hisparse_onload.page_store import PrivateAppendArena
from hisparse_onload.pull_native import GpuReadGrant, NativePullBinder
from hisparse_onload.urma_host_cache import (
    CONTEXT, LANE, SOURCE_SLICE, HostWriteQueues, _binding_capsule,
)
from hisparse_onload.urma_owner import OwnerRegistration, _Binding, load_write_library
from hisparse_onload.urma_pull import open_read_session
from hisparse_onload.urma_read_segments import NativeReadPoolImporter


def _capsule(pointer, kind):
    new = C.pythonapi.PyCapsule_New
    new.argtypes, new.restype = [C.c_void_p, C.c_char_p, C.c_void_p], C.py_object
    return new(pointer, kind, None)


def _live(generation):
    return generation == 23


class AppendQueueTests(TestCase):
    @classmethod
    def setUpClass(cls):
        include = os.getenv("HISPARSE_URMA_INCLUDE_DIR")
        if not include or not shutil.which("cc"):
            raise SkipTest("URMA headers and a C compiler required")
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        tests = Path(__file__).resolve().parent
        native = tests.parent / "hisparse_onload/native"
        output = Path(directory.name) / "test_append.so"
        subprocess.run(["cc", "-std=gnu11", "-Wall", "-Wextra", "-Werror", "-fPIC", "-shared",
                        "-DHISPARSE_URMA_OWNER_FIXTURE", "-I", include, "-I", str(native),
                        str(native / "urma_writes.c"), str(native / "urma_host_cache.c"),
                        str(tests / "test_urma_writes.c"), str(tests / "urma_host_cache_fixture.c"),
                        "-o", str(output)], check=True)
        lib = cls.lib = load_write_library(output)
        for factory in (lib.test_queue_new, lib.test_read_queue_new):
            factory.argtypes = [C.c_uint32, C.c_void_p, C.c_void_p, C.c_uint32]
            factory.restype = C.POINTER(_Binding)
        lib.test_queue_free.argtypes = [C.POINTER(_Binding)]
        lib.test_reset.restype = lib.test_queue_free.restype = None
        lib.fixture_host_context.argtypes = [C.c_int]
        lib.fixture_host_context.restype = C.c_void_p

    def setUp(self):
        self.lib.test_reset()
        self.lib.fixture_fail_register(0)
        self.lib.fixture_corrupt_import(0)
        self.assertEqual(self.lib.fixture_active_segments(), 0)
        self.slab = mmap(-1, PAGESIZE)
        self.slab[:] = b'\xdd' * PAGESIZE
        self.ring = (C.c_ubyte * 66)(*range(66))
        self.local = (C.c_ubyte * 66)(*([255] * 66))
        self.source = memoryview(self.ring).cast('B')[1:-1]
        self.contexts, self.lanes, self.read_lanes = {}, {}, {}
        self.sources, self.destinations, self.bindings = {}, {}, {}
        for i, name in enumerate(("b", "a")):
            write = self.lib.test_queue_new(i + 1, self.ring, self.local, len(self.ring))
            read = self.lib.test_read_queue_new(i + 10, self.ring, self.local, len(self.ring))
            self.addCleanup(self.lib.test_queue_free, write)
            self.addCleanup(self.lib.test_queue_free, read)
            self.contexts[name] = _capsule(self.lib.fixture_host_context(i), CONTEXT)
            self.lanes[name] = _capsule(write.contents.lane, LANE)
            self.read_lanes[name] = _capsule(read.contents.lane, LANE)
            self.sources[name] = _capsule(write.contents.source, SOURCE_SLICE)
            self.destinations[name] = _capsule(read.contents.destination, SOURCE_SLICE)
            self.bindings[name] = _binding_capsule(write)
        self.release = Mock(return_value=None)
        self.fence = Mock(return_value=None)
        self.wakeup = Mock()
        self.queues = HostWriteQueues(self.lanes, self.wakeup, self.fence, self.release)
        self.opts = dict(write_library=self.lib, generation=23, is_live=_live, max_wr_bytes=8, queue_depth=3,
                         max_src_sge=4, post_chain=3, cq_batch=2, spin_polls=1, stripe_threshold_bytes=32)

    def tearDown(self):
        self.assertEqual(self.lib.fixture_active_segments(), 0)

    def window(self, n=123):
        return AppendWindow(memoryview(self.slab), contexts=self.contexts, write_library=self.lib,
                            generation=23, logical_bytes=n)

    def writer(self, ticket, **overrides):
        return bind_append_window(ticket, self.source, queues=self.queues, **dict(self.opts, **overrides))

    def raw_writer(self, source=None, **overrides):
        reg = OwnerRegistration(self.bindings, 64, self.wakeup, self.fence, self.release)
        return open_append_session(reg, self.source if source is None else source, **dict(self.opts, **overrides))

    def test_128_writes_then_incremental_readback(self):
        b = self.window(128 * 8)
        self.assertEqual(b.registered_bytes, PAGESIZE * 4)
        ticket = AppendTicket.from_dict(json.loads(json.dumps(b.ticket.to_dict())))
        self.assertNotIn("descriptor", repr(ticket))
        self.assertEqual(ticket, b.ticket)
        self.assertEqual(self.lib.fixture_active_segments(), 4)
        writer = self.writer(ticket)
        importer = NativeReadPoolImporter(self.lib, lanes=self.read_lanes)
        view = AppendReadView(ticket, importer, generation=23)
        self.assertEqual(view.source_bytes, (1024,))
        reg = importer.bind(view, destinations=self.destinations, destination_bytes=64, wait_activity=self.wakeup,
                            confirm_drained=Mock(return_value=None), release=Mock(return_value=None))
        reader = open_read_session(reg, rails=ticket.rails, source_bytes=view.source_bytes,
                                   read_library=self.lib, generation=23, is_live=_live,
                                   wait_reusable=lambda **_: None, max_wr_bytes=16, queue_depth=2)
        with self.assertRaises(BufferError):
            view.close()
        expected = bytearray()
        for step in range(128):
            start = step * 8
            self.ring[1] = step
            expected.extend(self.source[61:64])
            expected.extend(self.source[0:5])
            result = writer.write([(61, start, 3), (0, start + 3, 5)], generation=23)
            self.assertEqual((result.nbytes, result.wrs, result.sges, result.posts, result.completions),
                             (8, 1, 2, 1, 1))
            self.assertEqual(writer.written_bytes, start + 8)
            self.assertEqual(self.lib.fixture_active_segments(), 10)
            reader.read([(0, start, 0, 8)], generation=23)
            self.assertEqual(bytes(self.local[1:9]), expected[-8:])
        reader.read([(0, 9, 4, 15), (0, 999, 37, 13)], generation=23)
        self.assertEqual(bytes(self.local[5:20]), expected[9:24])
        self.assertEqual(bytes(self.local[38:51]), expected[999:1012])
        b.acquire_visible(0, writer.written_bytes)
        with self.assertRaises(ValueError):
            b.acquire_visible(1023, 2)
        self.assertEqual(self.slab[:1024], expected)
        self.assertEqual(self.slab[1024:], b'\xdd' * (PAGESIZE - 1024))
        self.assertEqual(writer.stats()["by_rail"], dict(a=512, b=512))
        self.assertEqual(writer.stats()["posted_sges"], 256)
        self.assertEqual(self.fence.call_count, 128)
        with self.assertRaises(ValueError):
            writer.write([(0, 1024, 1)], generation=23)
        with self.assertRaises(ValueError):
            reader.read([(0, 1024, 0, 1)], generation=23)
        reader.close()
        view.close()
        with self.assertRaises(PermissionError):
            view.pin()
        writer.close()
        writer.close()
        self.release.assert_called_once_with()
        self.assertEqual(self.lib.fixture_active_segments(), 4)
        b.close()
        b.close()
        self.slab.close()

    def test_striping_borrowed_ring_cqe_order_and_skip(self):
        b = self.window()
        self.queues.source_slices = self.sources
        writer = self.writer(b.ticket, queue_depth=8, spin_polls=0)
        self.assertEqual(self.lib.fixture_active_segments(), 6)
        self.lib.test_skip_polls(2)
        result = writer.write([(0, 0, 64)], generation=23)
        self.assertEqual((result.nbytes, result.wrs, result.posts, result.by_rail), (64, 8, 4, dict(a=32, b=32)))
        self.assertEqual(result.completions, 8)
        self.assertEqual(self.lib.test_post_calls(), 4)
        self.assertGreater(writer.stats()["empty_polls"], 0)
        self.wakeup.assert_called_once()
        self.assertEqual(self.slab[:64], bytes(range(1, 65)))
        writer.close()
        b.close()

    def test_refuse_gaps_rewrites_and_wrong_epoch(self):
        b = self.window()
        writer = self.writer(b.ticket)
        with self.assertRaises(PermissionError):
            writer.write([(0, 0, 8)], generation=22)
        for spans in ([], [(1, 8, 8)], [(2, 0, 4), (5, 3, 7)], [(False, 0, 1)], [(60, 0, 8)]):
            with self.assertRaises(ValueError):
                writer.write(spans, generation=23)
        self.assertEqual(self.lib.test_post_calls(), 0)
        writer.write([(1, 0, 8)], generation=23)
        with self.assertRaises(ValueError):
            writer.write([(2, 0, 8)], generation=23)
        writer.close()
        with self.assertRaises(PermissionError):
            writer.write([(2, 8, 8)], generation=23)
        b.close()

    def test_partial_acceptance_drained_and_not_published(self):
        b = self.window()
        writer = self.writer(b.ticket)
        self.lib.test_reject_at(1)
        with self.assertRaises(PostRejected):
            writer.write([(2, 0, 24)], generation=23)
        self.assertEqual(self.slab[:8], self.source[2:10])
        self.assertEqual(self.slab[8], 0xdd)
        self.fence.assert_called_once()
        self.assertEqual(writer.stats()["completion_events"], 1)
        self.assertEqual(writer.written_bytes, 0)
        with self.assertRaises(PermissionError):
            writer.write([(2, 0, 8)], generation=23)
        writer.close()
        b.close()

    def test_revocation_after_submit_prevents_watermark(self):
        calls = []
        self.fence.side_effect = lambda **_: calls.append(1)
        writer = self.raw_writer(is_live=lambda _: not calls)
        with self.assertRaises(PermissionError):
            writer.write([(0, 0, 8)], generation=23)
        self.assertEqual(writer.written_bytes, 0)
        writer.close()
        self.release.assert_called_once_with()

    def test_unknown_completion_preserves_ring_and_queue(self):
        for fault in ("lost_reply", "zero_length", "failed_cqe", "visibility", "timeout"):
            with self.subTest(fault=fault), patch("hisparse_onload.append_urma._quarantined", []) as retained:
                self.lib.test_reset()
                self.fence.return_value = None
                writer = self.raw_writer()
                if fault == "lost_reply":
                    self.lib.test_lost_reply(1)
                elif fault == "visibility":
                    self.fence.return_value = False
                elif fault == "timeout":
                    self.lib.test_skip_polls(100)
                    self.wakeup.side_effect = TimeoutError
                else:
                    self.lib.test_zero_completion(1 if fault == "zero_length" else -1)
                with self.assertRaises(DrainError):
                    writer.write([(0, 0, 8)], generation=23)
                with self.assertRaises(DrainError):
                    writer.close()
                self.assertEqual(writer.written_bytes, 0)
                self.assertIn(writer, retained)
                self.release.assert_not_called()

    def test_implicit_length_requires_explicit_option(self):
        self.lib.test_zero_completion(1)
        writer = self.raw_writer(zero_length_write_cqe=True)
        r = writer.write([(1, 0, 16)], generation=23)
        self.assertEqual((r.inferred_cqes, r.inferred_bytes), (2, 16))
        writer.close()

    def test_unexpected_source_and_aliased_cq(self):
        with self.assertRaises(ValueError):
            self.raw_writer(bytearray(64))
        self.bindings["b"] = self.bindings["a"]
        with self.assertRaises(ValueError):
            self.raw_writer()
        self.assertEqual(self.release.call_count, 2)

    def test_registration_rollback_and_stale_ticket(self):
        self.lib.fixture_fail_register(4)
        with self.assertRaises(OSError):
            self.window()
        self.assertEqual(self.lib.fixture_active_segments(), 0)
        b = self.window()
        with self.assertRaises(PermissionError):
            self.writer(b.ticket, generation=22)
        self.lib.fixture_corrupt_import(1)
        with self.assertRaises(ValueError):
            self.writer(b.ticket)
        self.assertEqual(self.release.call_count, 2)
        self.assertEqual(self.lib.fixture_active_segments(), 4)
        b.close()

    def test_reject_padding_and_malformed_descriptor(self):
        with self.assertRaises(ValueError):
            self.window(PAGESIZE + 1)
        b = self.window()
        with self.assertRaises(ValueError):
            replace(b.ticket, read_descriptor=b.ticket.write_descriptor)
        with self.assertRaises(ValueError):
            AppendTicket.from_dict(dict(b.ticket.to_dict(), write=""))
        with self.assertRaises(PermissionError):
            AppendReadView(b.ticket, NativeReadPoolImporter(self.lib, lanes=self.read_lanes), generation=22)
        b.close()

    def test_deduplicate_contexts(self):
        self.contexts["b"] = self.contexts["a"]
        b = self.window()
        self.assertEqual(b.registered_bytes, 2 * PAGESIZE)
        self.assertEqual(self.lib.fixture_active_segments(), 2)
        b.close()

    def test_control_exchange_staged_and_device_abi(self):
        arena = PrivateAppendArena(self.slab, slot_bytes=PAGESIZE)
        scope = "hs1." + "a" * 64 + ".m.private-d1." + "b" * 64
        factory = partial(AppendWindow, contexts=self.contexts, write_library=self.lib)
        owner = AppendOwner(arena, session="test", authorize_scope=lambda key: key == scope, open_window=factory)
        operations = []

        def exchange(request):
            operations.append(request["op"])
            return json.loads(json.dumps(owner(request)))

        importer = NativeReadPoolImporter(self.lib, lanes=self.read_lanes)
        device = SimpleNamespace(data_ptr=lambda: 0x1000000, nbytes=64, device="cuda", is_cuda=True,
                                 is_contiguous=lambda: True)
        device_grant = GpuReadGrant(self.destinations, Mock(return_value=None), device.data_ptr(), device.nbytes)
        binder = NativePullBinder(importer, generation=23, is_live=_live, wait_activity=self.wakeup,
                                  wait_reusable=lambda **_: None, confirm_drained=lambda **_: None,
                                  borrow_gpu=lambda *a, **kw: device_grant, max_wr_bytes=32, queue_depth=2)
        provider = AppendProvider(exchange, session="test", queues=lambda _: self.queues, importer=importer,
                                  binder=binder, write_library=self.lib, is_live=lambda s, g: s == scope and g == 1,
                                  max_wr_bytes=8, post_chain=2, queue_depth=4)
        binding, generation = provider.reserve(scope, 48, "private", self.source)
        self.assertEqual(generation, 1)
        self.assertEqual(binding.writer.rails, ("a", "b"))
        for start in (0, 16, 32):
            binding.writer.write([(start, start, 16)], generation=generation)
        host = mmap(-1, PAGESIZE)
        slab = SimpleNamespace(data_ptr=lambda: C.addressof(C.c_char.from_buffer(host)), nbytes=PAGESIZE)
        with patch("hisparse_onload.urma_read_segments.pinned_bytes", return_value=PAGESIZE):
            staged, g = binder(binding.view, slab, kind="staged", stream=None)
            staged.read([(0, 7, 2, 22)], generation=g)
            staged.close()
        self.assertEqual(host[2:24], self.source[7:29])
        gpu, g = binder(binding.view, device, kind="gpu", stream=SimpleNamespace(device=device.device))
        gpu.read([(0, 2, 10, 21)], generation=g)
        gpu.close()
        self.assertEqual(bytes(self.local[11:32]), self.source[2:23])
        device_grant.release.assert_called_once_with()
        self.assertEqual(operations, ["reserve"])
        binding.close()
        binder.close()
        digest = provider.release(scope, generation, 48, verify=True, abort=False)
        self.assertEqual(sha256(self.source[:48]).hexdigest(), digest)
        self.assertEqual(operations, ["reserve", "release"])
        self.assertEqual(arena.stats()["live_leases"], 0)
        arena.close()
        host.close()
        self.slab.close()

    def test_native_fused_poll_and_deferred_completion(self):
        with patch.dict(os.environ, HISPARSE_APPEND_NATIVE_SINGLE="1"):
            writer = self.raw_writer()
        first = writer.write([(1, 0, 8)], generation=23)
        self.assertEqual(first.timing["native_single_hits"], 1)
        self.lib.test_skip_polls(2)
        second = writer.write([(0, 8, 8)], generation=23)
        self.assertEqual(second.timing["native_single_hits"], 0)
        self.assertEqual(second.timing["native_single_polls"], 2)
        self.assertEqual(self.lib.test_post_calls(), 2)
        self.assertEqual(bytes(self.local[1:17]), bytes(self.source[1:9]) + bytes(self.source[:8]))
        many = writer.write([(1, 16, 16)], generation=23)
        self.assertNotIn("native_single_calls", many.timing)
        self.assertEqual(writer.stats()["native_single_calls"], 2)
        self.assertEqual(writer.stats()["posted_wrs"], 4)
        self.assertEqual(writer.stats()["completion_events"], 4)
        self.assertEqual(writer.stats()["post_calls"], 3)
        self.assertEqual(writer.stats()["written_bytes"], 32)
        self.assertEqual(self.fence.call_count, 3)
        writer.close()

    def test_native_rejection_does_not_publish_or_repost(self):
        writer = self.raw_writer(native_single=True)
        self.lib.test_reject_at(0)
        with self.assertRaises(PostRejected):
            writer.write([(0, 0, 8)], generation=23)
        self.assertEqual(self.lib.test_post_calls(), 1)
        self.assertEqual(writer.written_bytes, 0)
        writer.close()
        self.release.assert_called_once_with()

    def test_native_unknown_quarantines(self):
        with patch("hisparse_onload.append_urma._quarantined", []) as retained:
            for fault in ("lost_reply", "short", "status"):
                self.lib.test_reset()
                writer = self.raw_writer(native_single=True)
                if fault == "lost_reply":
                    self.lib.test_lost_reply(1)
                else:
                    self.lib.test_zero_completion(1 if fault == "short" else -1)
                with self.assertRaises(DrainError):
                    writer.write([(0, 0, 8)], generation=23)
                self.assertEqual(writer.written_bytes, 0)
                self.assertEqual(self.lib.test_post_calls(), 1)
                self.assertIn(writer, retained)
                self.release.assert_not_called()

    def test_disabled_optional_abi(self):
        class PreviousLibrary:
            def __getattr__(self, name):
                if name == "hso_urma_append_one":
                    raise AttributeError(name)
                return getattr(lib, name)

        lib = self.lib
        writer = self.raw_writer(write_library=PreviousLibrary(), native_single=False)
        result = writer.write([(2, 0, 8)], generation=23)
        self.assertEqual(writer.stats()["posted_wrs"], 1)
        self.assertNotIn("native_single_hits", result.timing)
        writer.close()
        with self.assertRaises(NotImplementedError):
            self.raw_writer(write_library=PreviousLibrary(), native_single=True)

    def test_custom_host_visibility_receives_exact_prefix(self):
        sync = Mock(return_value=None)
        b = AppendWindow(self.slab, contexts=self.contexts, write_library=self.lib,
                         generation=23, logical_bytes=120, sync_for_cpu=sync)
        b.acquire_visible(10, 11, timeout_s=0.5)
        sync.assert_called_once()
        args, kwargs = sync.call_args
        self.assertEqual((args[0].nbytes, args[1:], kwargs), (PAGESIZE, (10, 11), {"timeout_s": 0.5}))
        b.close()
        with self.assertRaises(DrainError):
            b.acquire_visible(0, 8)
