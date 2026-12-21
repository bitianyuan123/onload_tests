import ctypes as C
from dataclasses import replace
from mmap import mmap, PAGESIZE
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload.bar1_read import Bar1Window
from hisparse_onload.ops import DrainError
from hisparse_onload.pull_native import GpuReadGrant, NativePullBinder
from hisparse_onload.registered_transport import BindRejected, BindUnsupported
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

    def binder(self, *, autoclose=True, **options):
        kw = dict(is_live=lambda g: g == 7 and self.live, generation=7, wait_activity=Mock(),
                  wait_reusable=self.reuse, confirm_drained=self.drain, max_wr_bytes=128, queue_depth=4,
                  borrow_gpu=lambda *a, **kw: self.grant)
        binder = NativePullBinder(self.t.importer, **{**kw, **options})
        if autoclose:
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

    def bar1(self, budget=2, *, autoclose=True):
        self.mem = mmap(-1, 3 * PAGESIZE)
        self.addCleanup(self.mem.close)
        self.va = C.addressof(C.c_ubyte.from_buffer(self.mem))
        self.addr = 0x1_4000_0000
        self.window = Bar1Window(self.stream.device, 7, self.addr, self.va, PAGESIZE, self.release)
        self.mapper = Mock(return_value=self.window)
        self.gpu.data_ptr = lambda: self.addr + 17
        return self.binder(autoclose=autoclose, borrow_gpu=None, map_bar1=self.mapper, bar1_max_bytes=PAGESIZE * budget,
                           max_dst_sge=4, post_chain=4)

    def test_two_rails_two_bar1_slices_register_once_and_preserve_guards(self):
        b = self.bar1()
        self.mem[:] = b"\xae" * len(self.mem)
        expected = bytearray(self.mem)
        t = self.t
        b.prepare_gpu(self.gpu, stream=self.stream)
        self.assertEqual(t.lib.fixture_active_segments(), 10)
        for offset in (17, PAGESIZE - 128):
            target = SimpleNamespace(**{**vars(self.gpu), "data_ptr": lambda pos=offset: self.addr + pos})
            session, gen = b(self.view, target, kind="gpu", stream=self.stream)
            self.addCleanup(session.close)
            with self.assertRaises(BufferError):
                b.close()
            for step in range(64):
                parts = [(ref, step % 32 + k * 4, 32 * i + 16 * k, 4)
                         for i, ref in enumerate(t.p.refs) for k in range(2)]
                result = session.read(self.view.spans(parts), generation=gen)
                self.assertEqual(result.by_rail, {"a": 16, "b": 16})
                for _, _, dst, n in parts:
                    expected[offset + dst:offset + dst + n] = bytes([1 + dst // 32]) * n
                self.assertEqual(self.mem[:], expected)
            session.close()
            self.release.assert_not_called()
        self.mapper.assert_called_once()
        self.assertEqual(self.drain.call_count, 128)
        self.assertEqual(b.bar1_stats(), dict(pull_bar1_registrations=2, pull_bar1_window_hits=2,
                                              pull_bar1_windows=1, pull_bar1_registered_bytes=PAGESIZE * 2))
        self.assertEqual((t.p.kv.gets, t.p.kv.lookups), ([4], [4]))
        self.release.side_effect = lambda: self.assertEqual(t.lib.fixture_active_segments(), 8)
        b.close()
        self.release.assert_called_once()
        self.assertEqual(b.bar1_stats()["pull_bar1_registered_bytes"], 0)

    def test_bar1_reject_invalid_identity_and_revoke_loan(self):
        b = self.bar1()
        cases = [dict(generation=8), dict(device="cuda:1"), dict(cuda_base=self.addr + 18),
                 dict(cuda_base=self.addr - PAGESIZE + 128), dict(mapped_va=self.va + 1),
                 dict(mapped_va=self.addr), dict(nbytes=PAGESIZE - 1), dict(mapped_va=2**64 - PAGESIZE),
                 dict(nbytes=2 * PAGESIZE)]
        for change in cases:
            with self.subTest(**change):
                self.mapper.return_value = replace(self.window, **change)
                with self.assertRaises(BindRejected):
                    b.prepare_gpu(self.gpu, stream=self.stream)
        self.assertEqual(self.release.call_count, len(cases))
        self.assertEqual(self.t.lib.fixture_active_segments(), 8)
        self.assertEqual(self.t.lib.test_post_calls(), 0)

    def test_bar1_second_rail_failure_and_missing_symbol_never_pin(self):
        b = self.bar1()
        self.t.lib.fixture_fail_register(2)
        with self.assertRaises(BindRejected):
            b.prepare_gpu(self.gpu, stream=self.stream)
        self.assertEqual(self.t.lib.fixture_active_segments(), 8)
        with patch.object(self.t.lib, "hso_urma_register_read_bar1", None), self.assertRaises(BindUnsupported):
            b.prepare_gpu(self.gpu, stream=self.stream)
        self.assertEqual(self.release.call_count, 2)
        self.assertEqual(self.t.lib.fixture_active_segments(), 8)

    def test_bar1_exclusive_mapper_coverage_and_live_generation(self):
        for invalid in (dict(map_bar1=Mock(), bar1_max_bytes=PAGESIZE), dict(bar1_max_bytes=1),
                        dict(map_bar1=Mock(), borrow_gpu=None)):
            with self.assertRaises(ValueError):
                self.binder(**invalid)
        b = self.bar1(budget=4)
        b.prepare_gpu(self.gpu, stream=self.stream)
        release = Mock(return_value=None)
        self.mapper.return_value = replace(self.window, cuda_base=self.addr + PAGESIZE, release=release)
        self.gpu.data_ptr = lambda: self.addr + PAGESIZE + 7
        with self.assertRaises(BindRejected):
            b.prepare_gpu(self.gpu, stream=self.stream)
        release.assert_called_once()
        self.mapper.return_value = replace(self.mapper.return_value, mapped_va=self.va + PAGESIZE)
        b.prepare_gpu(self.gpu, stream=self.stream)
        self.assertEqual(b.bar1_stats()["pull_bar1_windows"], 2)
        session, gen = b(self.view, self.gpu, kind="gpu", stream=self.stream)
        self.addCleanup(session.close)
        self.live = False
        with self.assertRaises(PermissionError):
            session.read(self.spans, generation=gen)
        with self.assertRaises(PermissionError):
            b.prepare_gpu(self.gpu, stream=self.stream)
        self.assertEqual(self.t.lib.test_post_calls(), 0)
        session.close()
        b.close()
        self.assertEqual(release.call_count, 2)

    def test_bar1_never_unmaps_a_live_window_on_bad_subview_or_duplicate_loan(self):
        b = self.bar1()
        b.prepare_gpu(self.gpu, stream=self.stream)
        self.gpu.data_ptr = lambda: self.addr + PAGESIZE - 17
        with self.assertRaises(BindRejected):
            b.prepare_gpu(self.gpu, stream=self.stream)
        self.mapper.assert_called_once()
        self.gpu.data_ptr = lambda: self.addr + PAGESIZE + 1
        with self.assertRaises(BindRejected):
            b.prepare_gpu(self.gpu, stream=self.stream)
        self.release.assert_not_called()
        self.assertEqual(self.t.lib.fixture_active_segments(), 10)
        b.close()
        self.release.assert_called_once()

    def test_bar1_unconfirmed_revoke_quarantines_binder(self):
        b = self.bar1(autoclose=False)
        b.prepare_gpu(self.gpu, stream=self.stream)
        self.release.return_value = False
        with patch("hisparse_onload.bar1_read._quarantined", []) as windows, \
                patch("hisparse_onload.pull_native._quarantined", []) as binders:
            with self.assertRaises(DrainError):
                b.close()
            self.assertEqual(len(windows), 1)
            self.assertEqual(len(binders), 1)
            with self.assertRaises(DrainError):
                b.close()
            self.release.assert_called_once()

    def test_direction_probe_with_real_window_translation_and_native_read_queue(self):
        from contextlib import ExitStack
        from onload_tests.r9_read_probe import WindowReadSession, run

        def factory(*, target, source, destination_bytes):
            kv = fixtures.PoolKV()
            store = fixtures.load_test_sdk().HiSparseStore(kv, 1 << 20, namespace="c4probe",
                                                          integrity_mode="standard")
            scope = store.private_request()
            ref = scope.put("c4", source)
            kv.map_page(ref, offset=29, size=65536)
            table = fixtures.OwnerMetadata()
            token = table.install("test", 1, scope.store, [ref], is_live=lambda _: True)
            opts = dict(max_bytes=1 << 20, max_registered_bytes=1 << 20, max_segments=1, max_entries=1,
                        isolated=True)
            owner = fixtures.OwnerReadPool(table, self.t.exporter, reserve_bytes=128, owner_id="B", **opts)
            peer = fixtures.ReadPoolImports(self.t.importer, **opts)
            leases = ExitStack()
            for item in (scope, table, owner, peer):
                leases.callback(item.close)
            grant = owner.prepare([(token, ref, table.describe(token, [ref])[0])])
            peer.install(grant, [ref])
            view = leases.enter_context(peer.window([ref]))
            binder = self.bar1(budget=4)
            self.mapper.return_value = replace(self.window, nbytes=2 * PAGESIZE)
            self.gpu.nbytes = destination_bytes
            binder.prepare_gpu(self.gpu, stream=self.stream)
            leases.callback(binder.close)
            session, generation = binder(view, self.gpu, kind="gpu", stream=self.stream)
            interval = slice(17, 17 + destination_bytes)
            return SimpleNamespace(
                target=target, generation=generation,
                session=WindowReadSession(session, view, ref, after_close=leases.close),
                reset=lambda byte: self.mem.__setitem__(interval, bytes([byte]) * destination_bytes),
                snapshot=lambda: self.mem[interval],
                control_counts=lambda: dict(owner_rpc=0, worker_get=len(kv.gets), query_meta=len(kv.lookups)),
                verify_bar1=lambda: dict(destination="local_non_pin", same_context=True, read_cqe_errors=0,
                                         bar1_snapshot=self.mem[interval], source_snapshot=kv.objects[ref.key].tobytes()))

        row = run(factory, target="gpu", iterations=32, warmup=2, verify_bar1=True)
        self.assertEqual(row["totals"]["nbytes"], 32 * 8 * 584)
        self.assertEqual(row["totals"]["wrs"], row["totals"]["completions"])
        self.assertFalse(row["physical_path_verified"])
        self.release.assert_called_once()
        self.assertEqual(self.t.lib.fixture_active_segments(), 8)
