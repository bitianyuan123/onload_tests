import os
import unittest
from mmap import PAGESIZE
from types import SimpleNamespace
from unittest.mock import Mock, patch

import torch

from hisparse_onload.mapped_history import MappedHistoryPool, _Region, _aliases, _intersect, _runs
from hisparse_onload.ops import DrainError, _quarantined
from onload_tests.fixture import fixture_store
from onload_tests.replay_kv import DTYPES, LAYOUTS, KVShape


class TestMappedHistory(unittest.TestCase):
    def fixture(self, layout="linear", dtype="float16", heads=2, width=7):
        shape = KVShape(5, heads, width, dtype, layout)
        pool = MappedHistoryPool(layouts=shape.layouts(4), device="cpu", budget_bytes=8 << 20)
        store = fixture_store(4 << 20)
        scope = store.private_request()
        refs = {(layer, page, i): scope.put(f"{layer}/{page}/{i}", raw.numpy())
                for layer in (0, 1) for page in (1, 3)
                for i, raw in enumerate(shape.objects(0, layer, page))}
        hot = torch.zeros((4, 2, heads, width), dtype=DTYPES[dtype])
        return pool, scope, refs, hot, shape

    def test_all_layouts_round_trip_hold_until_close(self):
        for layout in LAYOUTS:
            for dtype in DTYPES:
                with self.subTest(layout=layout, dtype=dtype):
                    pool, scope, refs, hot, shape = self.fixture(layout, dtype)
                    with patch.object(scope.store, "acquire_reads", wraps=scope.store.acquire_reads) as get:
                        binding = pool.bind(scope.store, refs)
                        self.assertTrue(binding.contains(0, 1))
                        self.assertFalse(binding.contains(0, 2))
                        self.assertEqual(scope.store.window_used, shape.page_bytes * 4)
                        with self.assertRaises(BufferError):
                            scope.close()
                        for layer in (0, 1):
                            binding.gather(layer, {3: [(1, 1)], 1: [(0, 2), (0, 2), (3, 0)]}, hot)
                            self.assertTrue(torch.equal(hot[:3], shape.values(0, layer, [8, 16, 5])))
                        binding.gather(1, {}, hot)
                        get.assert_called_once()
                    stats = pool.stats()
                    self.assertEqual(stats["mapped_history_gather_rows"], 6)
                    self.assertEqual(stats["mapped_history_gather_bytes"], 6 * shape.row_bytes)
                    self.assertEqual(stats["mapped_history_lease_bytes"], 4 * shape.page_bytes)
                    self.assertEqual(stats["mapped_history_shm_leases"], 0)
                    binding.close()
                    binding.close()
                    self.assertFalse(binding.contains(0, 1))
                    with self.assertRaises(RuntimeError):
                        binding.gather(0, {3: [(0, 0)]}, hot)
                    self.assertEqual(scope.store.window_used, 0)
                    scope.close()
                    stats = pool.stats()
                    for name in ("registered_bytes", "lease_bytes", "table_bytes", "leases"):
                        self.assertEqual(stats["mapped_history_" + name], 0)
                    self.assertEqual(stats["mapped_history_registrations"], stats["mapped_history_unregistrations"])

    def test_incomplete_and_invalid_selections_fail_before_copy(self):
        pool, scope, refs, hot, _ = self.fixture("split-kv")
        missing = refs.copy()
        missing.pop((0, 3, 1))
        with self.assertRaisesRegex(ValueError, "incomplete"):
            pool.bind(scope.store, missing)
        binding = pool.bind(scope.store, refs)
        with self.assertRaises(KeyError):
            binding.gather(0, {0: [(0, 0)]}, hot)
        for pages in ({1: [(0, 0)], 3: [(0, 0)]}, {1: [(2, 0), (5, 1)]}, {1: [(-1, 1)]}, {1: [(0, 4)]}):
            with self.assertRaises(ValueError):
                binding.gather(0, pages, hot)
        with self.assertRaises(ValueError):
            binding.gather(1, {1: [(0, 0)]}, hot[:1])
        self.assertFalse(hot.any())
        binding.close()
        scope.close()

    def test_budget_charges_aligned_runs_and_reuse(self):
        pool, scope, refs, _, _ = self.fixture()
        key = (0, 1, 0)
        first = pool.bind(scope.store, {key: refs[key]})
        old = pool.stats()["mapped_history_registrations"]
        second = pool.bind(scope.store, {key: refs[key]})
        self.assertEqual(pool.stats()["mapped_history_registrations"], old)
        first.close()
        self.assertEqual(pool.stats()["mapped_history_unregistrations"], 0)
        second.close()
        pool.budget = PAGESIZE - 1
        with self.assertRaises(BufferError):
            pool.bind(scope.store, {key: refs[key]})
        self.assertEqual(scope.store.window_used, 0)
        scope.close()

    def test_device_address_binding_preserves_order_and_shared_leases(self):
        import ctypes

        pool = MappedHistoryPool(device="cpu", budget_bytes=4 * PAGESIZE)
        scope = fixture_store(4 * PAGESIZE).private_request()
        a, b = scope.put("a", b"first"), scope.put("b", b"second")
        with self.assertRaises(ValueError):
            pool.bind_addresses(scope.store, [])
        batch = pool.bind_addresses(scope.store, [b, a])
        alias = pool.bind_addresses(scope.store, [b])
        self.assertEqual([ctypes.string_at(p, n) for p, n in zip(batch.addresses, (6, 5))], [b"second", b"first"])
        self.assertEqual(pool.stats()["mapped_history_table_bytes"], 0)
        self.assertEqual(pool.stats()["mapped_history_plan_bytes_per_side"], 0)
        batch.close()
        self.assertEqual(batch.addresses, ())
        self.assertEqual(ctypes.string_at(alias.addresses[0], 6), b"second")
        self.assertEqual(scope.store.window_used, 6)
        with self.assertRaises(BufferError):
            scope.close()
        alias.close()
        self.assertEqual(pool.stats()["mapped_history_leases"], 0)
        self.assertEqual(pool.stats()["mapped_history_registered_bytes"], 0)
        scope.close()

    def test_partial_registration_rolls_back_and_releases_all(self):
        pool, scope, refs, _, _ = self.fixture()
        before = []
        addresses = iter((PAGESIZE * i for i in (1, 4, 8, 12)))

        def register(region):
            if before:
                raise RuntimeError("second failed")
            before.append(region.start)
            return region.start

        with patch.object(pool, "_payload", lambda lease, size: (next(addresses), size, None)), \
                patch.object(pool, "_map", register), patch.object(pool, "_unmap") as unmap:
            with self.assertRaisesRegex(RuntimeError, "second"):
                pool.bind(scope.store, refs)
            unmap.assert_called_once()
        self.assertEqual(pool.stats()["mapped_history_registered_bytes"], 0)
        self.assertEqual(scope.store.window_used, 0)
        scope.close()

    def _shm_round_trip(self, device):
        from onload_tests.test_read_segments import PoolKV

        client = PoolKV()
        scope = fixture_store(1 << 18, client=client).private_request()
        shape = KVShape(4, 2, 4, "float16", "split-kv")
        pool = MappedHistoryPool(layouts=shape.layouts(4), device=device, budget_bytes=2 * PAGESIZE)
        refs = {(0, page, i): scope.put(f"{page}/{i}", raw.numpy()) for page in (0, 1)
                for i, raw in enumerate(shape.objects(0, 0, page))}
        for pos, ref in enumerate(refs.values()):
            client.map_page(ref, offset=128+pos*ref.size)
        binding = pool.bind(scope.store, refs)
        hot = torch.empty((4, 2, 2, 4), dtype=torch.float16, device=device)
        try:
            for _ in range(7):
                binding.gather(0, {0: [(2, 0)], 1: [(3, 1)]}, hot)
        finally:
            binding.close()
        self.assertTrue(torch.equal(hot[:2].cpu(), shape.values(0, 0, [2, 7])))
        scope.close()
        stats = pool.stats()
        self.assertEqual(stats["mapped_history_shm_leases"], 4)
        self.assertEqual(stats["mapped_history_peak_registered_bytes"], PAGESIZE)
        self.assertEqual(stats["mapped_history_registrations"], 1)
        self.assertEqual(stats["mapped_history_unregistrations"], 1)
        self.assertEqual(stats["mapped_history_plan_bytes_per_side"], 0)
        self.assertEqual(stats["mapped_history_gather_calls"], 7)
        self.assertEqual(stats["mapped_history_timed_calls"], 7 if pool.timing else 0)
        self.assertEqual(client.gets, [4])

    def test_sdk_mapping_proof_and_merged_registration(self):
        self._shm_round_trip("cpu")

    @unittest.skipUnless(os.getenv("HISPARSE_TEST_DEVICE") == "cuda" and torch.cuda.is_available(),
                         "requires CUDA and HISPARSE_TEST_DEVICE=cuda")
    def test_cuda_shm_address_table_and_ring(self):
        for value in ("0", "1"):
            with patch.dict(os.environ, HISPARSE_READ_TIMING=value):
                self._shm_round_trip("cuda")

    def test_proof_rejects_ordinary_buffers_and_unwinds(self):
        pool, scope, refs, _, _ = self.fixture()
        pool.cuda = True
        with self.assertRaises(NotImplementedError):
            pool.bind(scope.store, refs)
        self.assertEqual(scope.store.window_used, 0)
        scope.close()

    def test_drain_before_unmap_and_release(self):
        pool, scope, refs, _, _ = self.fixture()
        binding = pool.bind(scope.store, refs)
        events = []
        binding.streams.add(Mock(synchronize=lambda: events.append("sync")))

        def unmap(region):
            self.assertGreater(scope.store.window_used, 0)
            events.append("unmap")

        with patch.object(pool, "_unmap", unmap):
            binding.close()
        self.assertEqual(events[0], "sync")
        self.assertTrue(events[1:] and set(events[1:]) == {"unmap"})
        self.assertEqual(scope.store.window_used, 0)
        scope.close()

    def test_ambiguous_drain_keeps_original_leases_alive(self):
        for stage in ("sync", "unmap"):
            pool, scope, refs, _, _ = self.fixture()
            binding = pool.bind(scope.store, refs)
            stream = Mock()
            binding.streams.add(stream)
            if stage == "sync":
                stream.synchronize.side_effect = RuntimeError("timeout")
            with patch.object(pool, "_unmap", side_effect=RuntimeError("unmap")) as unmap:
                with self.assertRaises(DrainError):
                    binding.close()
                self.assertEqual(unmap.called, stage == "unmap")
            self.assertIs(_quarantined.pop(), binding)
            with self.assertRaises(DrainError):
                binding.close()
            self.assertEqual(pool.stats()["mapped_history_quarantined"], 1)
            self.assertGreater(scope.store.window_used, 0)
            with self.assertRaises(BufferError):
                scope.close()
            for lease in binding.leases:
                lease.release()
            scope.close()

    def test_run_intersections_respect_mapping_limit_and_gaps(self):
        unit = PAGESIZE
        guard = SimpleNamespace(base=unit, size=8*unit+19)
        payloads = [(unit+7, 9, guard), (unit+100, unit+52, guard), (9*unit, 19, guard)]
        wanted = _runs(payloads)
        self.assertEqual([(r.start, r.stop) for r in wanted], [(unit, 3*unit), (9*unit, 9*unit+19)])
        self.assertEqual(sum(r.charge for r in wanted), 3*unit)
        old = _Region(unit, 2*unit, guard, alias=2*unit)
        reused, new = _intersect([old], wanted)
        self.assertEqual(reused, {old})
        self.assertEqual(new[0].start, 2*unit)
        for region in new:
            region.alias = region.start + unit
        self.assertEqual(_aliases([old, *new], payloads), [2*unit+7, 2*unit+100, 10*unit])
        new[0].alias += 1
        with self.assertRaisesRegex(RuntimeError, "contiguously"):
            _aliases([old, *new], payloads)

    @patch.dict(os.environ, HISPARSE_MAPPED_HISTORY_BYTES="16777216", HISPARSE_PROFILE="1")
    def test_local_ds_replay_keeps_full_pages_and_writes_partial_tail(self):
        from onload_tests.growing_replay import GrowingLocalStore
        from onload_tests.replay_workload import ReplaySpec, run_replay
        from onload_tests.test_replay_kv import PlacementKV

        shape = KVShape(4, 2, 4, "float16", "split-kv")
        spec = ReplaySpec(requests=3, steps=9, layers=2, context_rows=9, topk=4, hot_rows=4,
                          pattern="controlled", miss_count=3)
        client = PlacementKV()
        data = GrowingLocalStore(shape, store=fixture_store(1 << 18, client=client),
                                 owner_id="b", consumer_id="b", layers=2,
                                 context_rows=9, hot_rows=4, decode_steps=9)
        try:
            run_replay(spec, data, max_active=2, batch_size=2)
        finally:
            data.close()
        status = data.stats()
        self.assertFalse(client.objects)
        self.assertEqual(status["mapped_history_peak_lease_bytes"], 2 * 2 * 2 * shape.page_bytes)
        self.assertEqual(status["sdk_current_window_bytes"], 0)
        self.assertGreater(status["mapped_history_gather_rows"], 0)
        self.assertEqual(status["mapped_history_leases"], 0)
        self.assertEqual(status["verified_attention_outputs"], 3 * 9 * 2)
        self.assertEqual(status["verified_decode_rows"], 3 * 9 * 2)
        self.assertEqual(status["transfer"]["read_selected_bytes"], status["selected_onload_bytes"])

    def test_insufficient_sdk_window_releases_before_retry(self):
        pool, scope, refs, _, _ = self.fixture()
        store = scope.store
        original = store.window_bytes
        store._window.limit = 2 * next(iter(refs.values())).size
        with self.assertRaises(BufferError):
            pool.bind(store, refs)
        self.assertEqual(store.window_used, 0)
        store._window.limit = original
        pool.bind(store, refs).close()
        scope.close()

    @unittest.skipUnless(os.getenv("TRITON_INTERPRET") == "1", "Triton interpreter not requested")
    def test_triton_address_lookup_against_cpu_oracle(self):
        from hisparse_onload.mapped_history_kernels import gather
        for layout in LAYOUTS:
            pool, scope, refs, hot, shape = self.fixture(layout, width=132)
            binding = pool.bind(scope.store, refs)
            rows = binding._rows(1, {1: [(0, 2)], 3: [(2, 1), (3, 3)]})
            gather(binding.pages, binding.layout, torch.tensor(rows, dtype=torch.int32),
                   hot.view(torch.uint8), pool.width)
            self.assertTrue(torch.equal(hot[1:], shape.values(0, 1, [17, 5, 18])))
            binding.close()
            scope.close()
