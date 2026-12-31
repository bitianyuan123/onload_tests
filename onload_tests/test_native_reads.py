"""Run with a DataSystem source SDK on PYTHONPATH. No worker, device, or Lab service is required."""

import ctypes
from collections import Counter
from contextlib import nullcontext
from mmap import PAGESIZE, mmap
from threading import Lock
import os
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from hisparse_onload import PageTransfer, RowLayout, Segment, bridge, ops
from hisparse_onload.batch_groups import gather_scoped
from hisparse_onload.mapped_read import ReadMappings, _Declined
from hisparse_onload.testing import Buffer, NativeKVFixture, load_test_sdk


def fake_plan(np, size, copied, intervals):
    """Stand-in for the native plan: a buffer whose bytes are the span table, with plan attributes.

    The SDK exposes plan buffers through the buffer protocol when DS_NATIVE_READ_SPAN_VIEW=1
    (memoryview(plan)), and through ``plan.spans`` otherwise; a plain object cannot satisfy both.
    """
    class Plan(bytes):
        pass

    plan = Plan(np.array([[0, 2, 2]], np.int64).tobytes())
    plan.size, plan.copied, plan.intervals, plan.spans = size, copied, intervals, bytes(plan)
    return plan


class Client(NativeKVFixture):
    def __init__(self):
        super().__init__()
        self.calls = []

    def supports_native_reads(self):
        return True

    def native_read_intervals(self, mode, intervals, *, trusted):
        self.calls.append((mode, intervals, trusted))

        class Batch(list):
            native_calls = 1

            def compact_view(self, start, count):
                return b"".join(i.data for i in self[start:start + count])

        return Batch(Buffer(self.objects[key][offset:offset + length]) for key, offset, length in intervals)


@unittest.skipUnless(hasattr(load_test_sdk().HiSparseStore, "release_native_reads"), "requires DS native SDK")
class NativeReads(unittest.TestCase):
    def test_mixed_tails_keep_remote_reads_in_one_batch_only_for_disjoint_slots(self):
        from hisparse_onload.private_tail import PrivateTail
        kv = Client()
        store = load_test_sdk().HiSparseStore(kv, 256, integrity_mode="standard", native_read_mode="client",
                                              native_read_trusted=True)
        with patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES="64", HISPARSE_SCOPED_READS="1",
                        HISPARSE_MERGE_TAILS="1", HISPARSE_DS_MAP_BYTES="0"):
            tx = PageTransfer(store, profile=True)
        dst, layout, reads = bytearray(8), RowLayout.linear(2, 2), []
        for i in range(2):
            req = store.private_request()
            self.addCleanup(req.close)
            transfer = tx.for_store(req.store)
            ref = req.put("base", b"0A1B")
            tail = PrivateTail(transfer, bytearray(b"2C3D"), 3)
            reads.extend([(transfer, str(i), (ref, dst, layout, layout, [(i, 2*i)])),
                          (tail, str(i), (tail, dst, layout, layout, [(i, 2*i+1)]))])
        gather_scoped(reads, disjoint=True)
        self.assertEqual(dst, b"0A2C1B3D")
        self.assertEqual(len(kv.calls), 1)
        kv.calls.clear()
        gather_scoped(reads)
        self.assertEqual(len(kv.calls), 2)

    @unittest.skipUnless(hasattr(load_test_sdk(), "PageSlice"), "requires the extent SDK")
    def test_extent_c4_write_and_one_physical_read(self):
        kv = Client()
        sdk = load_test_sdk()
        layout = RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8)))
        page = layout.page_bytes
        store = sdk.HiSparseStore(kv, 4 * page, integrity_mode="standard", extent_pages=3,
                                  native_read_mode="client", native_read_trusted=True)
        owner = store.private_request()
        with patch.dict(os.environ, HISPARSE_READ_POLICY="exact", HISPARSE_DS_MAP_BYTES="0",
                        HISPARSE_SCOPED_READS="1", HISPARSE_ACQUIRE_PAGES="8"):
            tx = PageTransfer(owner.store, profile=True)
        data = bytearray((i * 73 + i // 101) % 256 for i in range(3 * page))
        groups = [[(64 * block + i, i) for i in range(64)] for block in (2, 0, 1)]
        with self.assertRaises(ValueError):
            tx.write_extent("bad", data, layout, layout, [groups[0], groups[1][1:]], page)
        refs = tx.write_extent("history", data, layout, layout, groups, page)
        self.assertEqual(len(set(r.parent for r in refs)), 1)
        self.assertEqual(store.window_used, 0)
        self.assertEqual(tx.stats()["write_extent_pages"], 3)
        out = bytearray([193] * page)
        expected = bytearray(out)
        items = []
        for block, row, target in ((2, 63, 6), (0, 1, 7), (1, 0, 15)):
            items.append((refs[block], out, layout, layout, [(row, target)]))
            ops.gather_rows(data, expected, layout, layout, [(groups[block][row][0], target)]).wait()
        tx.gather_batch(items)
        self.assertEqual(out, expected)
        self.assertEqual(len(kv.calls), 1)
        self.assertEqual({k for k, _, _ in kv.calls[0][1]}, {refs[0].parent.key})
        self.assertEqual(sum(n for _, _, n in kv.calls[0][1]), 584 * len(items))
        self.assertEqual(store.window_used, 0)
        owner.close()


    @unittest.skipUnless(hasattr(load_test_sdk(), "PageSlice"), "requires the extent SDK")
    @patch.dict(os.environ, HISPARSE_READ_POLICY="exact", HISPARSE_DS_MAP_BYTES="0", HISPARSE_SCOPED_READS="1",
                HISPARSE_NATIVE_READ_GROUPS="1", HISPARSE_NATIVE_READ_SHARD_BYTES="0")
    def test_c4_two_requests_grouped_extent_views_reach_the_copy_operator(self):
        class Endpoint(Client):
            def release_native_reads(self):
                self.calls.clear()

            def supports_native_read_groups(self):
                return True

            def native_read_groups(self, mode, groups, *, trusted):
                self.calls.append((mode, groups, trusted))
                return [Buffer(b"".join(self.objects[k][s:s+n] for s, n in ranges)) for k, ranges in groups]

        layout = RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8)))
        for mode in ("worker", "client"):
            kv = Endpoint()
            store = load_test_sdk().HiSparseStore(kv, 4 * layout.page_bytes, integrity_mode="standard",
                                                  extent_pages=2, profile=True, native_read_mode=mode,
                                                  native_read_trusted=mode == "client")
            self.addCleanup(store.release_native_reads)
            tx = PageTransfer(store, profile=True)
            dst = bytearray([211] * layout.page_bytes)
            expected, reads = dst.copy(), []
            for slot in (1, 0):
                req = store.private_request()
                self.addCleanup(req.close)
                src = [bytes([slot + 3 + i]) * 36864 + bytes([17 + i]) * 512 + bytes(64) for i in range(2)]
                refs = req.put_extent("prefill", src)
                reader = tx.for_store(req.store)
                for i in (1, 0):
                    pairs = [(63 - slot, 2 * slot + i)]
                    reads.append((reader, str(slot), (refs[i], dst, layout, layout, pairs)))
                    ops.gather_rows(src[i], expected, layout, layout, pairs).wait()
            gather_scoped(reads, disjoint=True)
            self.assertEqual(dst, expected)
            self.assertEqual(len(kv.calls), 1)
            self.assertEqual((kv.calls[0][0], len(kv.calls[0][1]), kv.calls[0][2]), (mode, 2, mode == "client"))
            self.assertEqual(store.profile_snapshot()["read_native_group_ranges"], 8)
            self.assertEqual(store.window_used, 0)

    def test_grant_config_rejected_before_connect(self):
        kv = SimpleNamespace(KVClient=Mock())
        with patch.object(bridge, "import_module", return_value=kv):
            for changes in (dict(native_read_prebind="all"), dict(native_read_prebind="prefetch"),
                            dict(native_commit_bind=True), dict(request_index_format="unsupported"),
                            dict(native_commit_bind=True, native_read_mode="client", native_read_trusted=True,
                                 integrity_mode="strict", sparse_chunk_bytes=128)):
                with self.assertRaises(ValueError):
                    bridge.open_store(changes)
            kv.KVClient.assert_not_called()

    @unittest.skipUnless(hasattr(load_test_sdk(), "PageSlice"), "requires the extent SDK")
    def test_extent_format_checked_before_connect_and_forwarded_to_sdk(self):
        for host_only in (False, True):
            with patch.object(bridge, "import_module") as connect:
                for fmt in ("json", "unsupported"):
                    with self.assertRaisesRegex(ValueError, "request_index_format"):
                        bridge.open_store(dict(extent_pages=2, request_index_format=fmt), host_only=host_only)
                connect.assert_not_called()
            for fmt in ("compact", "hsp3"):
                client = Client()
                client.init = Mock()
                with patch.object(bridge, "import_module", return_value=SimpleNamespace(KVClient=lambda **kw: client)):
                    store = bridge.open_store(dict(local=dict(host="a", port=1), namespace="fmt", window_bytes=128,
                                                   extent_pages=2, request_index_format=fmt), host_only=host_only)
                self.assertEqual(store.request_index_format, fmt)
                owner = store.private_request()
                refs = owner.put_extent("history", [b"abcd", b"efgh"])
                self.assertEqual(refs[0].digest is None, fmt == "compact")
                owner.close()

    def test_range_cache_only_reads_new_bytes_through_native_endpoint(self):
        a, b = Client(), Client()
        a.objects = b.objects
        store = load_test_sdk().HiSparseStore(a, 256, owner_client=b, integrity_mode="standard",
                                              packed_intervals=True, native_read_mode="worker")
        ref = store.put("history", bytes(range(64)))
        with patch.dict(os.environ, HISPARSE_RANGE_CACHE_BYTES="128", HISPARSE_READ_POLICY="exact"):
            tx = PageTransfer(store)
            self.assertEqual(type(tx.staged_cache).__module__, "hisparse_onload.range_cache")
            layout = RowLayout.linear(64, 1)
            for rows in ((2, 9), (2, 9, 15), (15, 9)):
                dst = bytearray(64)
                tx.gather(ref, dst, layout, layout, [(x, i) for i, x in enumerate(rows)])
                self.assertEqual(dst[:len(rows)], bytes(rows))
            self.assertEqual([sum(n for _, _, n in ranges) for _, ranges, _ in a.calls], [2, 1])
            tx.clear_staged_cache()
            with patch.dict(os.environ, HISPARSE_LAB_WRITE_BASE_BYTES="2048"), self.assertRaises(ValueError):
                PageTransfer(store)

    def test_real_store_and_scoped_gather_use_selected_endpoint_and_exact_ranges(self):
        for mode in ("worker", "client"):
            a, b = Client(), Client()
            a.objects = b.objects
            a.init = b.init = Mock()
            options = dict(native_read_mode=mode, native_read_trusted=mode == "client", integrity_mode="standard",
                           local=dict(host="a", port=1), owner=dict(host="b", port=2),
                           window_bytes=256, namespace="test", profile=True)
            kv = SimpleNamespace(KVClient=Mock(side_effect=[a, b]))
            with patch.object(bridge, "import_module", return_value=kv), patch.dict(os.environ):
                os.environ.pop("HISPARSE_SCOPED_READS", None)
                os.environ.pop("HISPARSE_READ_POLICY", None)
                store = bridge.open_store(options)
                tx = PageTransfer(store)
                self.assertTrue(tx.scoped_reads)
                self.assertEqual(tx.read_policy.mode, "exact")
            requests = [store.private_request(), store.private_request()]
            payloads = [b"abcdefgh1234", b"ABCDEFGH5678"]
            refs = [req.put("history", data) for req, data in zip(requests, payloads)]
            layout = RowLayout(4, 12, (Segment(0, 2, 2), Segment(8, 1, 1)))
            dst = bytearray(12)
            entries = [(tx.for_store(req.store), index, (ref, dst, layout, layout, [(2, index)]))
                       for index, (req, ref) in enumerate(zip(requests, refs))]
            a.get_read_only_buffers = b.get_read_only_buffers = Mock(side_effect=AssertionError("unexpected Get"))
            gather_scoped(entries)
            self.assertEqual(dst, b"efEF" + bytes(4) + b"37" + bytes(2))
            expected = [(ref.key, off, size) for ref in refs for off, size in ((4, 2), (10, 1))]
            active, inactive = (a, b) if mode == "worker" else (b, a)
            self.assertEqual(active.calls, [(mode, expected, mode == "client")])
            self.assertFalse(inactive.calls)
            self.assertEqual(store.profile_snapshot()[f"read_native_{mode}_bytes"], 6)
            self.assertEqual(store.window_used, 0)
            for request in requests:
                request.close()

    def test_create_store_preflight_and_shared_transport_pool(self):
        settings = dict(native_read_mode="worker", local=dict(host="a", port=1), owner=dict(host="b", port=2),
                        window_bytes=256, namespace="test", integrity_mode="standard")
        kv = SimpleNamespace(KVClient=Mock())
        with patch.object(bridge, "import_module", return_value=kv), patch.dict(os.environ, clear=True):
            for extra in (dict(integrity_mode="strict"), dict(integrity_mode=None), dict(packed_intervals=0),
                          dict(sparse_chunk_bytes=4), dict(read_transport="lab"), dict(mapped_history_bytes=8),
                          dict(owner=settings["local"]), dict(fast_transport_mem_size=256 << 20),
                          dict(owner=dict(host="b", port=2, fast_transport_mem_size=16 << 20)),
                          dict(client_options=dict(fast_transport_mem_size=0)),
                          dict(client_options=dict(fast_transport_mem_size=(2 << 30) + 1))):
                with self.subTest(extra=extra), self.assertRaises(ValueError):
                    bridge.open_store({**settings, **extra})
            kv.KVClient.assert_not_called()
            for mainline, budget in ((False, 256 << 20), (True, 128 << 20)):
                a, b = Client(), Client()
                a.objects = b.objects
                a.init = b.init = Mock()
                kv.KVClient = Mock(side_effect=[a, b])
                if mainline:
                    kv.DataPlacementPolicy = SimpleNamespace(REQUIRED_SAME_NODE=object())
                    settings["client_options"] = dict(fast_transport_mem_size=budget)
                store = bridge.open_store({**settings, "integrity_mode": "strict", "sparse_chunk_bytes": 2})
                local, remote = [call.kwargs for call in kv.KVClient.call_args_list]
                self.assertEqual([local["fast_transport_mem_size"], remote["fast_transport_mem_size"]], [budget] * 2)
                if mainline:
                    self.assertTrue(local["enable_local_cache"])
                    self.assertFalse(remote["enable_local_cache"])
                    self.assertIs(remote["data_placement_policy"], kv.DataPlacementPolicy.REQUIRED_SAME_NODE)
                else:
                    self.assertFalse(local["enable_cross_node_connection"] or remote["enable_cross_node_connection"])
                ref = store.put("k", b"abcd")
                self.assertIn(".m.data2.", ref.key)
                with store.acquire_read(ref) as lease:
                    self.assertEqual(bytes(lease.view), b"abcd")
                self.assertEqual(a.calls, [("worker", [(ref.key, 0, 4)], False)])

    def test_config_fail_closed(self):
        for options in ({"native_read_mode": "client"}, {"native_read_mode": "invalid"},
                        {"native_read_mode": "worker", "rh2d_mode": "required"},
                        {"native_read_mode": "worker", "packed_intervals": False},
                        {"native_read_mode": "client", "native_read_trusted": 1},
                        {"native_read_mode": "worker", "backend": "mooncake"}):
            with self.assertRaises(ValueError):
                bridge.open_store(options)


@unittest.skipUnless(hasattr(load_test_sdk().HiSparseStore, "acquire_native_rows"), "requires DS row SDK")
class NativeRowAdapterTest(unittest.TestCase):
    def setUp(self):
        import numpy as np
        from hisparse_onload.private_tail import PrivateTail

        class Rows(Client):
            def release_native_reads(self):
                self.releases = True

            def supports_native_rows(self):
                return True

            def select_native_rows(self, rows, page_rows, capacity):
                if rows.tolist() != [[0, 3, 0], [0, 0, 1]] or (page_rows, capacity) != (2, 2):
                    raise ValueError("incorrect normalization")
                cold = SimpleNamespace(count=1)
                return SimpleNamespace(count=2, pages=[(0, 1, 2, 1), (0, 0, 1, 0)],
                                       split=lambda ids: (cold, [[(1, 0)]]) if ids == [0] else None)

            def plan_native_rows(self, selection, keys, slices, source, target, bounds):
                if selection.count != 1 or slices != [(0, 0)] or bounds != [4]:
                    raise ValueError("invalid compact source")
                return fake_plan(np, 2, 2, 1)

            def native_read_rows(self, mode, keys, plan, *, trusted):
                self.calls.append(keys)
                return Buffer(self.objects[keys[0]][:2])

        self.kv = Rows()
        self.store = load_test_sdk().HiSparseStore(self.kv, 256, integrity_mode="standard", native_read_mode="worker",
                                                    profile=True)
        with patch.dict(os.environ, HISPARSE_NATIVE_ROWS="required", HISPARSE_NATIVE_ROWS_MIN="1",
                        HISPARSE_SCOPED_READS="1", HISPARSE_PRIVATE_TAIL_BYTES="64",
                        HISPARSE_MERGE_TAILS="1", HISPARSE_DS_MAP_BYTES="0"):
            self.tx = PageTransfer(self.store, profile=True)
        self.req = self.store.private_request()
        self.addCleanup(self.req.close)
        self.owner = self.tx.for_store(self.req.store)
        self.ref = self.req.put("data", b"0123")
        self.tail = PrivateTail(self.owner, bytearray(b"4567"), 3)
        self.dst = bytearray(4)

    def gather(self):
        layout = RowLayout.linear(2, 2)

        def lookup(layer, slot, page, mask, highest):
            return self.owner, self.tail if page else self.ref

        return self.tx.try_native_rows([(3, 0), (0, 1)], [(self.dst, layout)], lookup, layout=layout)

    @unittest.skipUnless(hasattr(load_test_sdk().HiSparseStore, "new_row_index"), "requires DS row index")
    def test_indexed_mixed_reads_never_resolve_history_in_python(self):
        import numpy as np

        backend = Mock()
        self.kv.native_row_backend = lambda: backend
        self.tx.native_index = True
        layout = RowLayout.linear(2, 2)
        index = self.tx.new_row_index(layout)
        self.assertTrue(index.set(0, self.owner, self.ref, 3))
        self.assertTrue(index.set(1, self.owner, self.tail, 3))
        plan = fake_plan(np, 2, 2, 1)
        batch = backend.PlanIndexedRows.return_value
        batch.plan, batch.tails = plan, [(0, 1, [(1, 0)])]
        batch.count = batch.pages = batch.keys = batch.scopes = 1
        backend.ReadIndexedRows.return_value = SimpleNamespace(is_error=lambda: False), b"01"
        lookup = Mock(side_effect=AssertionError("per-page lookup"))

        def gather():
            return self.tx.try_native_rows([(3, 0), (0, 1)], [(self.dst, layout)], lookup,
                                           layout=layout, indexes=[{0: index}])

        self.assertTrue(gather())
        self.assertEqual(self.dst, b"6701")
        self.assertEqual(self.tx.stats()["read_index_batches"], 1)
        batch.release.assert_called_once()
        backend.ReadIndexedRows.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            gather()
        self.assertEqual(batch.release.call_count, 2)
        self.assertEqual(self.store.window_used, 0)
        lookup.assert_not_called()
        backend.PlanIndexedRows.return_value = None
        with self.assertRaisesRegex(AssertionError, "per-page lookup"):
            gather()
        self.assertEqual(backend.ReadIndexedRows.call_count, 2)
        if hasattr(self.store, "supports_indexed_pairs"):
            self.tx.indexed_pairs = True
            backend.PlanIndexedPairs.return_value = batch
            backend.ReadIndexedRows.side_effect = None
            pairs = np.array([[3, 0], [0, 1]], np.int32)
            self.assertTrue(self.tx.try_native_rows(pairs, [(self.dst, layout)], lookup,
                                                    layout=layout, indexes=[{0: index}]))
            self.assertIs(backend.PlanIndexedPairs.call_args[0][1], pairs)
            self.assertEqual(self.dst, b"6701")
            misaligned = np.frombuffer(bytearray(17), dtype=np.int32, count=4, offset=1).reshape(2, 2)
            misaligned[:] = pairs
            backend.PlanIndexedRows.return_value = batch
            self.assertTrue(self.tx.try_native_rows(misaligned, [(self.dst, layout)], lookup,
                                                    layout=layout, indexes=[{0: index}]))
            self.assertEqual(backend.PlanIndexedRows.call_args[0][1].tolist(), [[0, 3, 0], [0, 0, 1]])
            backend.PlanIndexedPairs.return_value = None
            with self.assertRaisesRegex(AssertionError, "per-page lookup"):
                gather()
            self.assertEqual(self.store.window_used, 0)
        index.erase(1)
        self.assertFalse(index.tails)
        index.clear()

    def test_required_index_rejects_legacy_bindings(self):
        with patch.dict(os.environ, HISPARSE_NATIVE_ROWS="required", HISPARSE_NATIVE_INDEX="required",
                        HISPARSE_SCOPED_READS="1", HISPARSE_DS_MAP_BYTES="0"):
            with self.assertRaisesRegex(ValueError, "native index requires"):
                PageTransfer(self.store)

    def test_mixed_reads_without_host_lease_for_tail(self):
        self.assertTrue(self.gather())
        self.assertEqual(self.dst, b"6701")
        self.assertEqual(self.kv.calls, [(self.ref.key,)])
        self.assertEqual(self.tx.stats()["read_row_tails"], 1)
        self.assertFalse(self.store.window_used)
        self.tail.mask = 1
        with self.assertRaisesRegex(ValueError, "unwritten"):
            self.gather()
        self.assertEqual(len(self.kv.calls), 1)

    def test_uncertain_copy_quarantines_single_lease(self):
        with patch.object(ops, "_quarantined", []) as held, patch.object(
                ops, "gather_rows", side_effect=ops.DrainError("unconfirmed")):
            with self.assertRaises(ops.DrainError):
                self.gather()
            self.assertEqual((len(held), self.store.window_used), (1, 2))
            with self.assertRaises(BufferError):
                self.store.release_native_reads()
            held[0].release()
            self.assertFalse(self.store.window_used)


class MappingTests(unittest.TestCase):
    def setUp(self):
        self.data = mmap(-1, 4 * PAGESIZE)
        self.addCleanup(self.data.close)
        self.base = ctypes.addressof(ctypes.c_char.from_buffer(self.data))
        self.lib = Mock()
        self.lib.hisparse_unmap_host.return_value = 0
        self.lib.hisparse_map_host.side_effect = self.register
        self.quota = ops._PinnedBudget(4 * PAGESIZE)
        self.pool = ReadMappings(PAGESIZE, "device", self.lib, self.quota)
        self.counters = Counter()
        self.layout = RowLayout.linear(2, 4)
        self.item = (None, None, self.layout, self.layout, [(1, 0)])
        self.torch = SimpleNamespace(Tensor=type("Tensor", (), {}), cuda=SimpleNamespace(device=lambda device: nullcontext()))
        self.modules = patch.dict("sys.modules", torch=self.torch)
        self.modules.start()
        self.addCleanup(self.modules.stop)

    def register(self, address, size, readonly, output):
        self.assertEqual(readonly, 1)
        ctypes.cast(output, ctypes.POINTER(ctypes.c_void_p))[0] = address + 4096
        return 0

    def lease(self, offset):
        view = memoryview(self.data)[offset:offset + 8].toreadonly()
        self.addCleanup(view.release)
        return SimpleNamespace(view=view, shm_region=lambda: (self.base, len(self.data), offset, self.data))

    def test_mapping_stride_registers_adjacent_pages_once(self):
        with patch.dict(os.environ, HISPARSE_DS_MAP_STRIDE_BYTES=str(2 * PAGESIZE)):
            pool = ReadMappings(4 * PAGESIZE, "device", self.lib, self.quota)
        for offset in (4, PAGESIZE + 4):
            with pool.plan([self.lease(offset)], [self.item], 8, self.counters) as (runs, _):
                self.assertEqual(int(runs[0, 0]), self.base + 4096 + offset + 4)
        self.assertEqual(self.counters["read_ds_map_registrations"], 1)
        self.assertEqual(self.counters["read_ds_map_hits"], 1)
        self.assertEqual(pool.used, 2 * PAGESIZE)
        pool.close()
        with patch.dict(os.environ, HISPARSE_DS_MAP_STRIDE_BYTES="7"), self.assertRaises(ValueError):
            ReadMappings(PAGESIZE, "device", self.lib, self.quota)

    def test_lru_never_evicts_active_region_and_reuses_same_mapping(self):
        a, b = self.lease(12), self.lease(PAGESIZE)
        with self.pool.plan([a], [self.item], 8, self.counters) as (runs, payload):
            self.assertEqual((runs.tolist(), payload), ([[self.base + 4096 + 16, 0, 4]], 4))
            with self.assertRaisesRegex(_Declined, "budget"), self.pool.plan([b], [self.item], 8, self.counters):
                pass
            with self.pool.plan([a], [self.item], 8, self.counters):
                self.assertEqual(self.lib.hisparse_map_host.call_count, 1)
            with self.assertRaises(ops.DrainError):
                self.pool.close()
        with self.pool.plan([b], [self.item], 8, self.counters):
            self.assertEqual(self.counters["read_ds_map_evictions"], 1)
            self.assertEqual(self.quota.used, PAGESIZE)
        self.pool.close()
        self.assertEqual(self.quota.used, 0)
        self.assertEqual(self.lib.hisparse_unmap_host.call_count, 2)

    def test_split_across_registration_boundary_and_reject_bad_mapping(self):
        pool = ReadMappings(2 * PAGESIZE, "device", self.lib, self.quota)
        pool.stride = PAGESIZE
        start = pool.stride - 6
        lease = self.lease(start)
        with pool.plan([lease], [self.item], 8, self.counters) as (runs, payload):
            alias = self.base + 4096 + pool.stride
            self.assertEqual(runs.tolist(), [[alias - 2, 0, 2], [alias, 2, 2]])
            self.assertEqual(payload, 4)
        lease.shm_region = lambda: (self.base, len(self.data), 0, self.data)
        with self.assertRaises(ValueError), pool.plan([lease], [self.item], 8, self.counters):
            pass
        pool.close()

    def test_vectorized_mapping_splits_and_holds_each_registration_once(self):
        pool = ReadMappings(4 * PAGESIZE, "device", self.lib, self.quota)
        pool.stride = PAGESIZE
        start = PAGESIZE - 10
        view = memoryview(self.data)[start:start + 160].toreadonly()
        self.addCleanup(view.release)
        lease = SimpleNamespace(view=view, shm_region=lambda: (self.base, len(self.data), start, self.data))
        pairs = [(i, 39 - i) for i in range(40)]
        item = (None, None, self.layout, self.layout, pairs)
        with pool.plan([lease], [item], 160, self.counters) as (runs, payload):
            self.assertEqual((len(runs), payload), (41, 160))
            self.assertEqual(self.counters["read_ds_map_vector_batches"], 1)
            self.assertEqual([r.users for r in pool.regions.values()], [1, 1])
            out = bytearray(160)
            self.data[start:start + 160] = bytes(range(160))
            for addr, dest, length in runs.tolist():
                off = addr - self.base - 4096
                out[dest:dest + length] = self.data[off:off + length]
            self.assertEqual(out, b"".join(bytes(range(4*i, 4*i+4)) for i in reversed(range(40))))
        pairs[-1] = (39, 39)
        with self.assertRaisesRegex(ValueError, "same destination"), pool.plan([lease], [item], 160, self.counters):
            pass
        pool.close()

    def test_uncertain_dma_retains_registration_and_source(self):
        with patch.object(ops, "_quarantined", []) as quarantine:
            with self.assertRaises(ops.DrainError), self.pool.plan(
                [self.lease(0)], [self.item], 8, self.counters
            ):
                raise ops.DrainError("event failed")
            with self.assertRaises(ops.DrainError):
                self.pool.close()
            self.assertFalse(self.lib.hisparse_unmap_host.called)
            self.assertEqual(self.quota.used, PAGESIZE)
            self.assertTrue(quarantine)

    def test_map_failure_does_not_leak_pin_budget(self):
        self.lib.hisparse_map_host.side_effect = None
        self.lib.hisparse_map_host.return_value = -1
        with self.assertRaisesRegex(_Declined, "unsupported"), self.pool.plan(
            [self.lease(0)], [self.item], 8, self.counters
        ):
            pass
        self.assertEqual(self.quota.used, 0)
        self.pool.close()


class MappedDeviceTests(unittest.TestCase):
    def test_registered_c4_two_source_mappings_one_launch_and_reuse(self):
        try:
            import torch
        except ImportError:
            self.skipTest("requires PyTorch")
        if not torch.cuda.is_available():
            self.skipTest("requires CUDA hardware")
        if not hasattr(ops._native(), "hisparse_copy_registered"):
            if os.environ.get("HISPARSE_TEST_REQUIRE_MAPPED") == "1":
                self.fail("missing registered gather symbol")
            self.skipTest("load the CUDA copy library")
        from hisparse_onload.mapped_read import gather_registered

        layout = RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8)))
        key = torch.device("cuda", torch.cuda.current_device())
        target = torch.full((layout.page_bytes,), 199, dtype=torch.uint8, device=key)
        stream = torch.cuda.current_stream(key)
        expected = bytearray([199] * layout.page_bytes)
        entries, leases = [], []
        pool = ReadMappings(4 * 65536, key, ops._native(), ops._pinned_quota)
        for i, row in enumerate((2, 63)):
            data = mmap(-1, 2 * 65536)
            self.addCleanup(data.close)
            base = ctypes.addressof(ctypes.c_char.from_buffer(data))
            offset = 65536 - 576 * row - 144
            data[offset:offset + layout.page_bytes] = bytes([i + 21]) * layout.page_bytes
            view = memoryview(data)[offset:offset + layout.page_bytes].toreadonly()
            self.addCleanup(view.release)
            leases.append(SimpleNamespace(view=view, shm_region=Mock(return_value=(base, len(data), offset, data))))
            entries.append((None, target, layout, layout, [(row, i)]))
            ops.gather_rows(view, expected, layout, layout, [(row, i)]).wait()
        self.addCleanup(pool.close)
        tx = SimpleNamespace(store=SimpleNamespace(read_mapping_cache=Mock(return_value=pool)), ds_map_bytes=pool.limit,
                             ds_map_required=True, profile=True, _lock=Lock(), _counts=Counter())
        for _ in range(2):
            copied, _ = gather_registered(tx, leases, entries, stream)
            self.assertEqual(copied, 2 * 584)
            self.assertEqual(target.cpu().numpy().tobytes(), bytes(expected))
        self.assertEqual(tx._counts["read_ds_map_batches"], 2)
        self.assertEqual(tx._counts["read_ds_map_registrations"], 4)
        self.assertEqual(tx._counts["read_ds_map_hits"], 4)
