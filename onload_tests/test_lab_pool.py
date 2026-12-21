"""Pool registration, immutable object leases and READs over the Lab mTLS protocol."""

from collections import Counter, namedtuple
import ctypes
import mmap
import os
from pathlib import Path
import shutil
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

import numpy as np

from hisparse_onload import DrainError, lab_control as ctl
from hisparse_onload.lab_direct import Binding, Owner, PITCH, settings
from hisparse_onload.lab_fabric import READ
from hisparse_onload.lab_pool import PoolExports, PoolImports
from hisparse_onload.testing import load_test_sdk
from hisparse_onload.urma_host_cache import _WIRE
from .test_lab_direct import KV, connected, setup_mock, store


PAGE = mmap.PAGESIZE
SIZES = (2 * PITCH + 333, PITCH + 501)
BUDGET = sum((n + PAGE - 1) // PAGE * PAGE for n in SIZES)
CHUNK = 64 * 1024
CONFIG = dict(source="pool", pool_bytes=BUDGET, pool_isolated=True, max_pages=3, binding_cache_entries=2)
Ref = namedtuple("Ref", "key size")


class MappedKV(KV):
    def __init__(self):
        super().__init__()
        self.maps = []
        for size in SIZES:
            data = mmap.mmap(-1, size)
            base = ctypes.addressof(ctypes.c_ubyte.from_buffer(data))
            self.maps.append(SimpleNamespace(base=base, size=size, data=data))
        self.slots = iter(((0, 71), (0, PITCH + 98), (1, 501)))
        self.lookups = 0

    def set_immutable(self, key, value, *, durable, dependencies=()):
        if len(value) != PITCH:
            return super().set_immutable(key, value, durable=durable, dependencies=dependencies)
        with self.lock:
            if key not in self.objects:
                index, offset = next(self.slots)
                page = memoryview(self.maps[index].data)[offset:offset + PITCH]
                page[:] = value
                self.objects[key] = page.toreadonly()

    def get_object_locations(self, keys):
        self.lookups += 1
        return super().get_object_locations(keys)

    def shm_region(self, view):
        ptr = np.frombuffer(view, dtype=np.uint8).ctypes.data
        region = next(m for m in self.maps if m.base <= ptr < m.base + m.size)
        return region.base, region.size, ptr - region.base, region

    def close(self):
        self.objects.clear()
        for region in self.maps:
            region.data.close()


@unittest.skipUnless(os.getenv("HISPARSE_UMDK_INCLUDE_DIR") and shutil.which("openssl"), "UMDK headers + openssl")
class PoolSession(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.cfg = dict(setup_mock(Path(tmp.name), os.environ["HISPARSE_UMDK_INCLUDE_DIR"]), **CONFIG)

    def setUp(self):
        self.ns = "lab-" + uuid4().hex
        self.kv = MappedKV()
        self.addCleanup(self.kv.close)
        self.owner = store(self.kv, self.ns)
        self.req = store(self.kv, self.ns).private_request()
        self.addCleanup(self.req.close)
        self.scope = self.req.store._source_scope
        self.refs = [self.req.put(str(i), bytes([i]) * PITCH) for i in (1, 2, 3)]
        self.pages = [(self.scope, ref) for ref in self.refs]
        sdk = patch.object(load_test_sdk().ReadLease, "shm_region",
                           lambda lease: self.kv.shm_region(lease.view), create=True)
        sdk.start()
        self.addCleanup(sdk.stop)

    def session(self, **kwargs):
        return connected(dict(self.cfg, **kwargs), self.ns, lambda _: self.owner, "read")

    def test_cross_mapping_read_and_retire(self):
        x, y, z = self.refs
        with self.session() as s:
            s.prepare(self.pages[:1])
            s.prepare(self.pages)
            self.assertIs(s.table[x].region, s.table[y].region)
            self.assertIsNot(s.table[y].region, s.table[z].region)
            self.assertEqual(self.owner.window_used, 3 * PITCH)
            calls = s.stats()["direct_control_calls"], self.kv.lookups
            spans = [(0, 0, 0, 3), (1, 11, 3, 2), (2, PITCH - 4, 5, 4)]
            for _ in range(2):
                s.prepare(self.pages)
                result = s.transfer(self.refs, spans)
                self.assertEqual(result, b"\x01" * 3 + b"\x02" * 2 + b"\x03" * 4)
                self.assertRaises(DrainError, s.retire, x)
                s.release_buffer()
            stats = s.stats()
            self.assertEqual((stats["direct_control_calls"], self.kv.lookups), calls)
            self.assertEqual(stats["direct_prepare_calls"], 2)
            self.assertEqual(stats["direct_binding_cache_hits"], 1)
            self.assertEqual(stats["direct_source_copy_bytes"], 0)
            self.assertEqual(stats["direct_owner_copy_ns"], 0)
            self.assertEqual(stats["direct_owner_acquire_ns"], sum(
                stats["direct_owner_" + name + "_ns"] for name in ("scope", "location", "lease")))
            self.assertEqual(stats["direct_pool_registered_bytes"], sum(SIZES))
            self.assertEqual(stats["direct_pool_accounted_bytes"], BUDGET)
            self.assertEqual(stats["direct_pool_hits"], 1)
            self.assertEqual((stats["direct_imports"], stats["direct_owner_registrations"]), (2, 2))
            old = s.table[x]
            s.retire(x)
            self.assertEqual(self.owner.window_used, 2 * PITCH)
            self.assertEqual(s.stats()["direct_binding_cache_invalidations"], 1)
            self.assertRaises(KeyError, s.transfer, self.refs, spans)
            s.prepare(self.pages)
            self.assertGreater(s.table[x].ticket, old.ticket)
            self.assertIs(s.table[x].region, old.region)
            self.assertEqual(s.stats()["direct_imports"], 2)
            self.assertEqual(s.transfer([y, x], [(0, 0, 0, 1), (1, 0, 1, 1)]), b"\x02\x01")
            s.release_buffer()
            for ref in self.refs:
                s.retire(ref)
            self.assertEqual((self.owner.window_used, s.table), (0, {}))
            self.assertEqual(s.stats()["direct_pool_live_bytes"], sum(SIZES))
        self.assertEqual(s.stats()["direct_pool_live_bytes"], 0)
        self.req.close()
        self.assertEqual(self.kv.objects, {})

    def test_pool_cache_uses_registered_memory_and_skips_hot_wrs(self):
        import torch
        from hisparse_onload import PageTransfer
        from hisparse_onload.lab_local import HostConsumer
        from hisparse_onload.lab_ranges import C4, DirectGather

        with self.session() as session:
            session.slab = torch.frombuffer(session.slab, dtype=torch.uint8)
            consumer = HostConsumer()
            consumer.mapped = True
            tx = PageTransfer(self.req.store._parent, profile=True).for_store(self.req.store)
            gather = DirectGather(self.req.store._parent, session, consumer, "exact",
                                  row_cache_bytes=584 * 8, direct_fill=True)
            pages = [SimpleNamespace(owner=self.req, transfer=tx, ref=r, users=1) for r in self.refs]
            gather.prepare(pages)
            dst = torch.zeros(PITCH, dtype=torch.uint8)
            before = session.stats()
            for rows in ((1, 3), (1, 3), (1, 7)):
                dst.zero_()
                gather.gather([(tx, None, (ref, dst, C4, C4, [(r, i*2+k) for k, r in enumerate(rows)]))
                               for i, ref in enumerate(self.refs)], stream=None)
                for i in range(3):
                    self.assertTrue(dst[1152*i:1152*(i+1)].eq(i + 1).all())
                    self.assertTrue(dst[36864+i*16:36864+(i+1)*16].eq(i + 1).all())
                self.assertFalse(dst[-64:].any())
            after = session.stats()
            self.assertEqual(after["direct_transfers"], 2)
            self.assertEqual(after["direct_bytes"], (6 + 3) * 584)
            self.assertEqual(after["direct_wr_count"], after["direct_cqe_count"])
            self.assertEqual(after["direct_control_calls"], before["direct_control_calls"])
            self.assertEqual(tx.stats()["row_cache_hits"], 9)
            self.assertGreaterEqual(tx.stats()["row_cache_direct_rows"], 6)
            gather.close()
            self.assertEqual(self.owner.window_used, 0)

    def test_chunks_coalesce_in_one_batch_and_keep_payload_offsets(self):
        with self.session(pool_chunk_bytes=PAGE) as s:
            s.prepare(self.pages[:2])
            x, y = self.refs[:2]
            self.assertIs(s.table[x].region, s.table[y].region)
            self.assertEqual(s.stats()["direct_imports"], 1)
            self.assertEqual(s.transfer([y, x], [(0, 37, 0, 3), (1, PITCH - 1, 3, 1)]),
                             bytes([2, 2, 2, 1]))
            s.release_buffer()

    def test_incremental_crossing_requires_fresh_registration(self):
        with self.session(pool_chunk_bytes=PAGE) as s:
            s.prepare(self.pages[:1])
            self.assertLess(s.stats()["direct_pool_registered_bytes"], SIZES[0])
            with self.assertRaisesRegex(ctl.Rejected, "BufferError"):
                s.prepare(self.pages[1:2])
            self.assertEqual(self.owner.window_used, PITCH)
            self.assertEqual(s.transfer(self.refs[:1], [(0, 5, 0, 1)]), bytes([1]))
            s.release_buffer()

    def test_split_pool_crossing_read_retire_and_alias_protection(self):
        boundary = CHUNK - PITCH - 98
        x, y = self.refs[:2]
        for compact in (False, True):
            with self.subTest(compact=compact), self.session(
                    pool_chunk_bytes=CHUNK, pool_split_bindings=True, compact_io=compact) as s:
                s.prepare(self.pages[:1])
                s.prepare(self.pages[1:2])
                self.assertEqual(s.config["version"], 4)
                self.assertIs(s.table[x].region, s.table[y].region)
                self.assertEqual([b.size for b in s.table[y].parts], [boundary, PITCH - boundary])
                self.assertEqual(s.stats()["direct_pool_registered_bytes"], SIZES[0])
                self.assertEqual(s.stats()["direct_source_copy_bytes"], 0)
                before = s.stats()["direct_control_calls"]
                spans = np.array([[0, PITCH - 1, 0, 1], [1, boundary - 4, 1, 7],
                                  [1, boundary, 8, 3], [1, 0, 11, 3]], dtype=np.uint32)
                for _ in range(2):
                    self.assertEqual(s.transfer([x, y], spans, offset=64, capacity=14), b"\1" + b"\2" * 13)
                    self.assertRaises(DrainError, s.retire, y)
                    s.release_buffer(64)
                self.assertEqual(s.stats()["direct_metadata_hits"], 4)
                self.assertEqual(s.stats()["direct_pool_split_transfers"], 2)
                self.assertEqual(s.stats()["direct_pool_split_ranges"], 2)
                self.assertEqual(s.stats()["direct_bytes"], 28)
                for invalid in ((2, 0, 0, 1), (1, PITCH - 1, 0, 2), (1, 2**32 - 1, 0, 2)):
                    self.assertRaises((ValueError, OSError), s.transfer, [x, y], np.array([invalid], dtype=np.uint32))
                self.assertEqual(s.stats()["direct_control_calls"], before)
                self.assertEqual(s.stats()["direct_transfers"], 2)
                self.assertEqual(s.stats()["direct_pool_native_plans"], 2 if compact else 0)
                self.assertEqual(s.stats()["direct_pool_native_plan_ns"] > 0, compact)
                old = s.table[y]
                s.retire(y)
                self.assertRaises(KeyError, s.transfer, [x, y], spans)
                s.prepare(self.pages[1:2])
                self.assertGreater(s.table[y].ticket, old.ticket)
                self.assertEqual(s.stats()["direct_pool_reused_bindings"], 1)
                self.assertEqual(s.stats()["direct_pool_split_pages"], 2)
                self.assertEqual(s.stats()["direct_imports"], 2)
                self.assertEqual(s.transfer([y], [(0, 0, 0, PITCH)]), b"\2" * PITCH)
                s.release_buffer()
            self.assertEqual(self.owner.window_used, 0)
            self.assertEqual(s.stats()["direct_pool_live_bytes"], 0)

    def test_split_pool_budget_rejection_and_batch_coalescing(self):
        with self.session(pool_chunk_bytes=CHUNK, pool_split_bindings=True, pool_bytes=CHUNK) as s:
            s.prepare(self.pages[:1])
            with self.assertRaisesRegex(ctl.Rejected, "BufferError"):
                s.prepare(self.pages[1:2])
            self.assertEqual(s.stats()["direct_pool_registered_bytes"], CHUNK)
            self.assertEqual(s.transfer(self.refs[:1], [(0, 0, 0, 1)]), b"\1")
            s.release_buffer()
        with self.session(pool_chunk_bytes=CHUNK, pool_split_bindings=True) as s:
            s.prepare(self.pages[:2])
            self.assertEqual((s.stats()["direct_pool_split_pages"], s.stats()["direct_imports"]), (0, 1))
            self.assertEqual(s.transfer(self.refs[:2], [(1, 0, 0, PITCH)]), b"\2" * PITCH)
            s.release_buffer()

    def test_256k_boundary_random_bytes_native_and_legacy_compact(self):
        from hisparse_onload import lab_fabric

        self.req.close()
        chunk = 256 * 1024
        data = mmap.mmap(-1, 3 * chunk)
        base = ctypes.addressof(ctypes.c_ubyte.from_buffer(data))
        self.kv.maps.append(SimpleNamespace(base=base, size=len(data), data=data))
        self.kv.slots = iter(((2, 93), (2, chunk - 11007), (2, chunk + PITCH)))
        rng = np.random.default_rng(711)
        contents = [rng.bytes(PITCH) for _ in range(3)]
        req = store(self.kv, self.ns).private_request()
        self.addCleanup(req.close)
        refs = [req.put(str(i), value) for i, value in enumerate(contents)]
        pages = [(req.store._source_scope, ref) for ref in refs]
        rows, expected = [], bytearray()
        for i, off in [(1, 11000), (1, 11007), (1, 0), *rng.integers([0, 0], [3, PITCH - 584], (175, 2))]:
            rows.append([i, off, len(expected), 584])
            expected.extend(contents[i][off:off + 584])
        raw = np.asarray(rows, dtype=np.uint32).tobytes()
        immutable = np.frombuffer(raw, dtype=np.uint32).reshape(-1, 4)
        extra = sum(int(i == 1 and off < 11007 < off + n) for i, off, _, n in rows)
        original = lab_fabric._load

        class Legacy:
            def __init__(self, path):
                self.lib = original(path)

            def __getattr__(self, attr):
                if attr == "hso_lab_transfer_compact_split_timed":
                    raise AttributeError(attr)
                return getattr(self.lib, attr)

        for native in (False, True):
            with self.subTest(native=native), patch.object(lab_fabric, "_load", original if native else Legacy), \
                    patch.dict(os.environ, HISPARSE_LAB_FAST_BINDINGS="1"), self.session(
                        pool_chunk_bytes=chunk, pool_bytes=chunk * 2, pool_split_bindings=True) as s:
                s.prepare(pages[2:])
                s.prepare(pages[1:2])
                s.prepare(pages[:1])
                self.assertEqual(s.stats()["direct_pool_accounted_bytes"], chunk * 2)
                self.assertEqual(s.stats()["direct_pool_reused_bindings"], 1)
                self.assertEqual(s.transfer(refs, immutable), expected)
                s.release_buffer()
                self.assertEqual(s.stats()["direct_pool_native_plans"], int(native))
                self.assertEqual(s.stats()["direct_pool_split_ranges"], extra)
                self.assertEqual(s.stats()["direct_borrowed_plan_calls"], int(native))
                self.assertEqual(s.stats()["direct_wr_count"], s.stats()["direct_cqe_count"])
                self.assertEqual(s.stats()["direct_bytes"], len(expected))
                overflow = np.zeros((ctl.MAX_RANGES, 4), dtype=np.uint32)
                overflow[:, 0] = 1
                overflow[:, 1] = 11006
                overflow[:, 2] = np.arange(ctl.MAX_RANGES) * 2
                overflow[:, 3] = 2
                self.assertRaises((OSError, BufferError), s.transfer, refs, overflow)
                self.assertEqual(s.stats()["direct_transfers"], 1)
                self.assertEqual(s.transfer(refs, immutable), expected)
                s.release_buffer()
                self.assertEqual(s.stats()["direct_pool_split_ranges"], 2 * extra)
                self.assertEqual(immutable.tobytes(), raw)

    def test_budget_rejection_preserves_prior_lease(self):
        with self.session(pool_bytes=BUDGET - PAGE) as s:
            s.prepare(self.pages[:1])
            with self.assertRaisesRegex(ctl.Rejected, "BufferError"):
                s.prepare(self.pages)
            self.assertEqual((self.owner.window_used, len(s.table)), (PITCH, 1))
            s.prepare(self.pages[:2])
            self.assertEqual(s.transfer(self.refs[:2], [(1, 19, 0, 1)]), b"\x02")
            s.release_buffer()
        self.assertEqual(self.owner.window_used, 0)

    def test_missing_sdk_does_not_fall_back_to_copy(self):
        with self.session() as s:
            with patch.object(load_test_sdk().ReadLease, "shm_region", None):
                with self.assertRaisesRegex(ctl.Rejected, "ValueError"):
                    s.prepare(self.pages)
            self.assertEqual((self.owner.window_used, s.table, s.pool.regions), (0, {}, {}))
            s.prepare(self.pages)
        self.assertEqual(self.owner.window_used, 0)


def descriptor(idx, base=PAGE, size=PAGE - 3):
    return [idx, size, _WIRE.pack(bytes(16), 1, 2, base, size, 0, 3).hex()]


def response(segments, links):
    return dict(segments=segments, bindings=links, source_copy_bytes=0, pool_resolve_ns=1, pool_register_ns=2)


class PoolContract(unittest.TestCase):
    def setUp(self):
        self.endpoint = Mock()
        self.counts = Counter()
        self.imports = PoolImports(self.endpoint, CONFIG)

    def install(self, segments, links, live=()):
        refs = [Ref(i, 8) for i in range(len(links))]
        return self.imports.install(response(segments, links), refs, live, self.counts, Binding)

    def test_read_only_and_isolation(self):
        self.assertEqual(settings(CONFIG)["version"], 3)
        self.assertRaises(PermissionError, settings, dict(CONFIG, pool_isolated=False))
        for bad in (True, 0, PAGE + 1):
            self.assertRaises(ValueError, settings, dict(CONFIG, pool_bytes=bad))
        owner = SimpleNamespace(durable=False, integrity_mode="standard")
        self.assertRaisesRegex(ValueError, "READ-only", Owner, CONFIG, owner, self.endpoint, "write")

        for bad in (True, -1, PAGE + 1, BUDGET + PAGE):
            self.assertRaises(ValueError, settings, dict(CONFIG, pool_chunk_bytes=bad))

    def test_version_negotiation_and_split_limits(self):
        old = dict(CONFIG, pool_chunk_bytes=CHUNK)
        cfg = dict(old, pool_split_bindings=True)
        self.assertEqual(settings(old), settings(dict(old, pool_split_bindings=False)))
        self.assertEqual(settings(cfg)["version"], 4)
        for invalid in (dict(old, pool_split_bindings=1), dict(cfg, pool_chunk_bytes=0),
                        dict(cfg, source="borrow"), dict(cfg, source="arena")):
            self.assertRaises(ValueError, settings, invalid)
        store = SimpleNamespace(durable=False, integrity_mode="standard")
        owner = Owner(dict(cfg, owner_id="B"), store, self.endpoint, "read")
        self.assertRaises(ValueError, owner.start, {"settings": settings(old), "mode": "read"})
        self.endpoint.connect.assert_not_called()

    def test_split_rejects_gaps_missing_tails_and_aliases_before_import(self):
        cfg = dict(CONFIG, pool_split_bindings=True, pool_chunk_bytes=CHUNK)
        first = descriptor(1, PAGE, PAGE)
        second = descriptor(2, 2 * PAGE, PAGE)
        for tail, right, link in (([2], second, PAGE - 4), ([0], second, PAGE - 4),
                                  ([0, 2], second, PAGE - 4), ([True, 0], second, PAGE - 4),
                                  ([2, 0], descriptor(2, 3 * PAGE), PAGE - 4),
                                  ([2, 0], second, PAGE - 8), ([1, 0], second, PAGE - 4),
                                  ([2, 0], second, PAGE)):
            with self.subTest(tail=tail, link=link):
                data = response([first, right], [[1, link, 1], [2, 0, 2]])
                data["pool_tails"] = tail
                self.assertRaises(ValueError, PoolImports(self.endpoint, cfg).install, data,
                                  [Ref(1, 8), Ref(2, 8)], [], self.counts, Binding)
        data = response([first], [[1, 0, 1]])
        self.assertRaises(ValueError, PoolImports(self.endpoint, cfg).install, data,
                          [Ref(1, 8)], [], self.counts, Binding)
        data["pool_tails"] = [0]
        self.assertRaises(ValueError, self.imports.install, data, [Ref(1, 8)], [], self.counts, Binding)
        self.endpoint.imported.assert_not_called()

    def test_nonzero_chunk_relative_offsets(self):
        buf = mmap.mmap(-1, 32 * PAGE)
        self.addCleanup(buf.close)
        base = ctypes.addressof(ctypes.c_ubyte.from_buffer(buf))
        guard = SimpleNamespace(base=base, size=len(buf))
        cfg = dict(CONFIG, pool_chunk_bytes=2 * PAGE, pool_bytes=4 * PAGE)
        exports = PoolExports(self.endpoint, cfg)
        def lease(off):
            view = memoryview(buf)[off:off + 6].toreadonly()
            self.addCleanup(view.release)
            return SimpleNamespace(view=view, shm_region=lambda: (base, len(buf), off, guard))
        self.endpoint.register_pool_slice.side_effect = lambda a, n, g: SimpleNamespace(
            size=n, wire=descriptor(1, a, n)[2], backing=g, close=Mock())
        slots, _ = exports.install([lease(10 * PAGE + 7), lease(5 * PAGE + 3)], 6, [])
        self.assertEqual([s[2] for s in slots], [7, PAGE + 3])
        self.assertEqual(exports.size, 4 * PAGE)
        reused, extra = exports.install([lease(11 * PAGE + 1)], 6, [])
        self.assertEqual((reused[0][0], extra["segments"]), (slots[0][0], []))
        self.assertRaises(BufferError, exports.install, [lease(14 * PAGE)], 6, [])
        self.assertEqual(self.endpoint.register_pool_slice.call_count, 2)
        exports.close()

    def test_invalid_descriptors_and_bindings_precede_import(self):
        first, second = descriptor(1), descriptor(2, 2 * PAGE)
        one, two = [[1, 0, 1]], [[1, 0, 1], [2, 0, 2]]
        for segments, links in (
            ([first, first], two), ([first, descriptor(2)], two),
            ([descriptor(1, size=PAGE + 1), second], two), ([descriptor(1, 0)], one),
            ([descriptor(1, PAGE + 1)], one), ([descriptor(1, (1 << 64) - PAGE, PAGE)], one),
            ([[1, PAGE, first[2]]], one), ([[1, PAGE, "00"]], one),
            ([first], [[1, -1, 1]]), ([first], [[1, PAGE - 10, 1]]),
            ([first], [[1, 0, 1], [2, 7, 1]]), ([first], [[1, 0, 1], [1, 8, 1]]),
            ([first, second], [[1, 0, 1], [2, 9, 1]]), ([first], [[1, 0, 2]]),
        ):
            with self.subTest(segments=segments, links=links):
                self.assertRaises(ValueError, self.install, segments, links)
        self.assertRaises(BufferError, self.install, [descriptor(1, size=BUDGET + 1)], one)
        self.endpoint.imported.assert_not_called()

    def test_no_ticket_replay_or_live_alias(self):
        segment = descriptor(1)
        self.endpoint.imported.return_value = SimpleNamespace(size=segment[1], close=Mock())
        live = self.install([segment], [[3, 0, 1]]).values()
        self.assertRaises(ValueError, self.install, [], [[3, 16, 1]])
        self.assertRaises(ValueError, self.install, [], [[4, 4, 1]], live)
        self.assertRaises(ValueError, self.install, [descriptor(2)], [[4, 8, 2]])
        self.install([], [[4, 0, 1]])
        self.endpoint.imported.assert_called_once_with(segment[2], segment[1], READ)
        self.imports.close()
        self.endpoint.imported.return_value.close.assert_called_once()

    def test_partial_import_failure_rolls_back(self):
        first = SimpleNamespace(size=PAGE - 3, close=Mock())
        self.endpoint.imported.side_effect = [first, OSError()]
        with self.assertRaises(OSError):
            self.install([descriptor(1), descriptor(2, 2 * PAGE)], [[1, 0, 1], [2, 0, 2]])
        first.close.assert_called_once()
        self.assertEqual((self.imports.regions, self.imports.bases, self.counts), ({}, {}, {}))
        self.assertEqual((self.imports.size, self.imports.high_ticket), (0, 0))

    def test_failed_rollback_quarantines_import(self):
        first = SimpleNamespace(size=PAGE - 3, close=Mock(side_effect=OSError()))
        self.endpoint.imported.side_effect = [first, OSError()]
        with patch("hisparse_onload.lab_pool._quarantined", []) as held:
            with self.assertRaises(DrainError):
                self.install([descriptor(1), descriptor(2, 2 * PAGE)], [[1, 0, 1], [2, 0, 2]])
            self.assertIs(held[0][1], first)
        self.assertEqual(self.imports.regions, {})

    def test_lease_bounds_and_partial_export_failure(self):
        kv = MappedKV()
        self.addCleanup(kv.close)
        exports = PoolExports(self.endpoint, CONFIG)
        leases = []
        for m in kv.maps:
            view = memoryview(m.data)[1:1 + PITCH].toreadonly()
            self.addCleanup(view.release)
            leases.append(SimpleNamespace(view=view, shm_region=Mock(return_value=(m.base, m.size, 1, m))))
        m = kv.maps[0]
        for offset in (0, -1, m.size - PITCH + 1):
            bad = SimpleNamespace(view=leases[0].view, shm_region=lambda: (m.base, m.size, offset, m))
            self.assertRaises(ValueError, exports.install, [bad], PITCH, [])
        self.assertRaises(ValueError, exports.install, leases[:1] * 2, PITCH, [])
        self.endpoint.register_pool.assert_not_called()
        first = SimpleNamespace(size=m.size, wire=descriptor(1, m.base, m.size)[2], close=Mock())
        self.endpoint.register_pool.side_effect = [first, OSError()]
        self.assertRaises(OSError, exports.install, leases, PITCH, [])
        first.close.assert_called_once()
        self.assertEqual((exports.regions, exports.size), ({}, 0))
