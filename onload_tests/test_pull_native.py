import ctypes as C
from mmap import mmap, PAGESIZE
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload.pull_native import GpuReadGrant, NativePullBinder
from hisparse_onload.registered_transport import BindUnsupported
from onload_tests import test_read_segments as fixtures


class BinderTests(TestCase):
    @classmethod
    def setUpClass(cls):
        fixtures.NativePoolTests.setUpClass()
        cls.addClassCleanup(fixtures.NativePoolTests.doClassCleanups)

    def setUp(self):
        t = self.t = fixtures.NativePoolTests()
        self.addCleanup(t.doCleanups)
        t.setUp()
        t.p.add(range(4))
        self.view = self.enterContext(t.p.peer.window(t.p.refs))
        self.spans = self.view.spans([(t.p.refs[0], 0, 0, 8)])
        self.gpu = SimpleNamespace(is_cuda=True, is_contiguous=lambda: True, device="fixture",
                                   data_ptr=lambda: C.addressof(t.buff) + 1, nbytes=128)
        self.stream = SimpleNamespace(device="fixture")
        self.reuse = Mock(return_value=None)
        self.drain = Mock(return_value=None)
        self.release = Mock(return_value=None)
        self.grant = GpuReadGrant(t.destinations, self.release, self.gpu.data_ptr(), 128)
        self.live = True

    def binder(self, **options):
        kw = dict(is_live=lambda g: g == 7 and self.live, generation=7, wait_activity=Mock(),
                  wait_reusable=self.reuse, confirm_drained=self.drain, max_wr_bytes=128, queue_depth=4,
                  borrow_gpu=lambda *a, **kw: self.grant)
        binder = NativePullBinder(self.t.importer, **{**kw, **options})
        self.addCleanup(binder.close)
        return binder

    def test_gpu_loan_reuse_visibility_and_revoke(self):
        binder = self.binder()
        session, generation = binder(self.view, self.gpu, kind="gpu", stream=self.stream)
        self.addCleanup(session.close)
        for _ in range(2):
            session.read(self.spans, generation=generation)
        self.assertEqual(bytes(self.t.buff)[1:9], bytes([1]) * 8)
        for fn in self.reuse, self.drain:
            self.assertEqual(fn.call_count, 2)
            self.assertIs(fn.call_args.kwargs["stream"], self.stream)
            self.assertEqual(fn.call_args.kwargs["kind"], "gpu")
        with self.assertRaises(BufferError):
            binder.close()
        self.live = False
        with self.assertRaises(PermissionError):
            binder(self.view, self.gpu, kind="gpu", stream=self.stream)
        self.release.assert_not_called()
        session.close()
        self.release.assert_called_once_with()
        binder.close()

    def test_reject_bad_grant_and_rollback_failed_session(self):
        with self.assertRaises(BindUnsupported):
            self.binder(borrow_gpu=None)(self.view, self.gpu, kind="gpu", stream=self.stream)
        bad = self.binder(queue_depth=0)
        with self.assertRaises(ValueError):
            bad(self.view, self.gpu, kind="gpu", stream=self.stream)
        self.release.assert_called_once_with()
        bad.close()
        self.gpu.nbytes -= 1
        with self.assertRaises(PermissionError):
            self.binder()(self.view, self.gpu, kind="gpu", stream=self.stream)
        self.assertEqual(self.release.call_count, 2)

    def test_slab_cached_across_sessions_and_reject_shared_fill_cq(self):
        with self.assertRaises(ValueError):
            self.binder(fill_lanes=self.t.lanes)
        mem = mmap(-1, PAGESIZE)
        self.addCleanup(mem.close)
        addr = C.addressof(C.c_ubyte.from_buffer(mem))
        slab = SimpleNamespace(data_ptr=lambda: addr, nbytes=PAGESIZE)
        binder = self.binder()
        with self.assertRaises(ValueError):
            binder.register_host("fill", slab)
        with patch("hisparse_onload.urma_read_segments.pinned_bytes", return_value=PAGESIZE) as pin:
            handle = binder.register_host("staged", slab)
            for _ in range(2):
                session, gen = binder(self.view, slab, kind="staged", stream=None)
                self.addCleanup(session.close)
                session.read(self.spans, generation=gen)
                session.close()
                self.assertIs(binder.register_host("staged", slab), handle)
            pin.assert_called_once()
        self.assertEqual(mem[:8], bytes([1]) * 8)
        self.assertEqual(self.t.lib.fixture_active_segments(), 10)
        with self.assertRaises(ValueError):
            binder.register_host("staged", SimpleNamespace())
        binder.close()
        self.assertEqual(self.t.lib.fixture_active_segments(), 8)

    def test_fill_uses_separate_slab_and_queue_group(self):
        from hisparse_onload.urma_host_cache import LANE

        t, lanes = self.t, {}
        for i, name in enumerate(t.lanes):
            binding = t.lib.test_read_queue_new(i + 10, t.buff, t.buff, len(t.buff))
            self.addCleanup(t.lib.test_queue_free, binding)
            lanes[name] = C.pythonapi.PyCapsule_New(binding.contents.lane, LANE, None)
        backing = mmap(-1, 2 * PAGESIZE)
        self.addCleanup(backing.close)
        start = C.addressof(C.c_ubyte.from_buffer(backing))
        slab = SimpleNamespace(data_ptr=lambda: start, nbytes=PAGESIZE)
        fill = SimpleNamespace(data_ptr=lambda: start + PAGESIZE, nbytes=PAGESIZE)
        binder = self.binder(fill_lanes=lanes)
        with patch("hisparse_onload.urma_read_segments.pinned_bytes", return_value=PAGESIZE):
            binder.register_host("staged", slab)
            with self.assertRaises(ValueError):
                binder.register_host("fill", slab)
            binder.register_host("fill", fill)
        self.assertEqual(t.lib.fixture_active_segments(), 12)
        # New fixture queues use other local contexts, so imported slices cannot be reused.
        with self.assertRaises((PermissionError, ValueError)):
            binder(self.view, fill, kind="fill", stream=None)
        binder.close()
        self.assertEqual(t.lib.fixture_active_segments(), 8)
