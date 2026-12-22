"""End-to-end pool READ using a real SDK lease and the software URMA queue fixture."""

import ctypes as C
import json
from mmap import mmap, PAGESIZE as PAGE
import os
from pathlib import Path
from types import SimpleNamespace
import shutil
import subprocess
import tempfile
from unittest import TestCase, SkipTest
from unittest.mock import Mock, patch

import numpy as np

from hisparse_onload.ops import DrainError
from hisparse_onload.owner_metadata import OwnerMetadata
from hisparse_onload.read_segments import (
    OwnerReadPool, ReadPoolImports, NativeReadPoolExporter, NativeReadPoolImporter,
)
from hisparse_onload.registered_transport import BindRejected
from hisparse_onload.testing import load_test_sdk, NativeKVFixture
from hisparse_onload.urma_host_cache import CONTEXT, LANE, SOURCE_SLICE, _WIRE
from hisparse_onload.urma_owner import _Binding
from hisparse_onload.urma_pull import open_read_session
from hisparse_onload.urma_read_queue import load_read_library


class _Page(np.ndarray):
    def _ShmRegion(self, view):
        guard = self.guard
        return guard.base, guard.size, self.ctypes.data - guard.base, guard


class PoolKV(NativeKVFixture):
    def __init__(self):
        super().__init__()
        self.gets, self.lookups = [], []
        self.maps = {}

    def get_read_only_buffers(self, keys):
        self.gets.append(len(keys))
        return super().get_read_only_buffers(keys)

    def get_object_locations(self, keys):
        self.lookups.append(len(keys))
        return [(len(self.objects[key]), ["B"]) for key in keys]

    def map_page(self, ref, name=0, offset=0, size=PAGE):
        if name not in self.maps:
            slab = mmap(-1, size)
            self.maps[name] = SimpleNamespace(slab=slab, base=C.addressof(C.c_uint8.from_buffer(slab)), size=size)
        guard = self.maps[name]
        page = np.ndarray((ref.size,), dtype=np.uint8, buffer=guard.slab, offset=offset).view(_Page)
        page.guard = guard
        page[:] = np.frombuffer(self.objects[ref.key], np.uint8)
        page.setflags(write=False)
        self.objects[ref.key] = page


def _region(n):
    return SimpleNamespace(registered_bytes=n, read_only=True, isolated=True, descriptor=b"mock",
                           revoke_and_drain=Mock(return_value=None))


def _options(count):
    return dict(max_bytes=count * 64, max_registered_bytes=PAGE * count * 4,
                max_entries=count, max_segments=count, isolated=True)


class _Store:
    def __init__(self, count, register=None, importer=None, chunk=0, **limits):
        self.kv = PoolKV()
        self.store = load_test_sdk().HiSparseStore(self.kv, (count + 2) * 64, namespace="readpool",
                                                  integrity_mode="standard")
        self.private = self.store.private_request()
        self.refs = [self.private.put(f"op-{i}", bytes([i+1]) * 64) for i in range(count)]
        self.table = OwnerMetadata()
        self.scope = self.table.install("peer", 1, self.private.store, self.refs, is_live=lambda _: True)
        self.handles = self.table.describe(self.scope, self.refs)
        self.register = register or Mock(side_effect=lambda base, n, guard: _region(n))
        self.importer = importer or Mock(side_effect=lambda desc, n: _region(n))
        opts = dict(_options(count), **limits)
        self.owner = OwnerReadPool(self.table, self.register, reserve_bytes=32, chunk_bytes=chunk, owner_id="B", **opts)
        self.peer = ReadPoolImports(self.importer, **opts)
        self.kv.gets.clear()

    def prepare(self, indices):
        return self.owner.prepare([(self.scope, self.refs[i], self.handles[i]) for i in indices])

    def add(self, indices):
        msg = json.loads(json.dumps(self.prepare(indices)))
        self.peer.install(msg, [self.refs[i] for i in indices])
        return msg

    def close(self):
        self.peer.close()
        self.owner.close()
        self.table.close()
        self.private.close()
        if self.store.window_used or self.kv.objects:
            raise AssertionError("leaked READ leases")


class PoolTests(TestCase):
    def test_straddling_page_window_and_import_alias(self):
        def register(base, n, guard):
            region = _region(n)
            region.descriptor = str(base)
            return region

        def importer(wire, n):
            region = _region(n)
            region.base, region.size = int(wire), n
            return region

        p = self.pool(4, overlap_segments=True, register=register, importer=importer)
        for ref, pos in zip(p.refs, [0, PAGE - 32, PAGE + 64, PAGE * 2 - 32]):
            p.kv.map_page(ref, offset=pos, size=4*PAGE)
        self.assertEqual(p.add([0])["segments"][0][1], PAGE)
        manifest = p.prepare([1])
        self.assertEqual(manifest["segments"][0][1], 2*PAGE)
        manifest["bindings"][0][2] = 0
        with self.assertRaisesRegex(ValueError, "overlapping"):
            p.peer.install(manifest, [p.refs[1]])
        manifest["bindings"][0][2] = PAGE - 32
        p.peer.install(manifest, [p.refs[1]])
        self.assertFalse(p.add([2])["segments"])
        self.assertEqual(p.add([3])["segments"][0][1], 2*PAGE)
        self.assertEqual(p.peer.source_bytes, (PAGE, 2*PAGE, 2*PAGE))
        p.owner.retire(p.peer.retire(p.refs))

    def test_overlap_still_charges_both_registrations(self):
        p = self.pool(2, overlap_segments=True, max_registered_bytes=2*PAGE)
        p.kv.map_page(p.refs[0], offset=0, size=3*PAGE)
        p.kv.map_page(p.refs[1], offset=PAGE - 32)
        p.prepare([0])
        with self.assertRaisesRegex(BufferError, "budget"):
            p.prepare([1])

    def pool(self, count=3, **kwargs):
        pool = _Store(count, **kwargs)
        self.addCleanup(pool.close)
        return pool

    def test_reuse_and_retire(self):
        p = self.pool()
        for i, ref in enumerate(p.refs):
            p.kv.map_page(ref, offset=17+i*80)
        p.add([0, 1])
        self.assertEqual(p.add([2])["segments"], [])
        self.assertEqual(p.kv.gets, [2, 1])
        self.assertEqual(p.kv.lookups, [2, 1])
        self.assertEqual(p.register.call_count, 1)
        self.assertEqual(p.importer.call_count, 1)
        x, y, z = p.refs
        b1, b2 = p.peer.bindings([x, z])
        self.assertIs(b1.region, b2.region)
        self.assertEqual(p.peer.source_bytes, (PAGE,))
        self.assertEqual(p.peer.spans([(z, 3, 0, 8)]), [(0, 180, 0, 8)])
        for bad in (-1, 60, False):
            with self.assertRaises(ValueError):
                p.peer.spans([(x, bad, 0, 5)])
        with p.peer.window([x]) as view:
            with self.assertRaises(BufferError):
                p.peer.retire([x])
            with self.assertRaises(PermissionError):
                view.spans([(z, 3, 0, 8)])
        with self.assertRaises(PermissionError):
            view.spans([(x, 0, 0, 8)])
        tickets = p.peer.retire([x])
        p.owner.retire(tickets)
        self.assertEqual(p.store.window_used, 128)
        with self.assertRaises(PermissionError):
            p.owner.retire(tickets)
        with self.assertRaises(PermissionError):
            p.peer.spans([(x, 0, 0, 8)])
        self.assertEqual(p.owner.stats()["registered_bytes"], PAGE)
        p.add([0])
        self.assertEqual(p.register.call_count, 1)
        self.assertGreater(p.peer.bindings([x])[0].generation, tickets[0])
        p.close()
        self.assertEqual(p.peer.stats()["registered_bytes"], 0)

    def test_selection_over_64_segments(self):
        p = self.pool(67)
        for i, ref in enumerate(p.refs):
            p.kv.map_page(ref, name=i, offset=i)
        p.add(range(67))
        self.assertEqual(p.kv.lookups, [64, 3])
        self.assertEqual(p.kv.gets, [67])
        with self.assertRaises(BufferError):
            with p.peer.window(p.refs):
                self.fail()
        for _ in range(2):
            widths = []
            for cm in p.peer.windows(p.refs):
                with cm as view:
                    widths.append(len(view.regions))
                    self.assertEqual(view.source_bytes, (PAGE,) * len(view.refs))
                    self.assertEqual(view.spans([(view.refs[0], 0, 0, 1)])[0][0], 0)
            self.assertEqual(widths, [64, 3])
        self.assertEqual(p.importer.call_count, 67)

    def test_chunk_budget_and_conflicting_live_boundaries(self):
        p = self.pool(chunk=PAGE, max_registered_bytes=PAGE)
        for ref, off in zip(p.refs, [10, PAGE-8, PAGE+80]):
            p.kv.map_page(ref, offset=off, size=2*PAGE)
        p.add([0])
        for i in (1, 2):
            with self.assertRaises(BufferError):
                p.add([i])
        self.assertEqual(p.register.call_count, 1)
        self.assertEqual(p.store.window_used, 64)

    def test_manifest_is_validated_before_import(self):
        p = self.pool()
        p.kv.map_page(p.refs[0], offset=101)
        original = p.prepare([0])
        for field, bad in enumerate((False, 0.0, PAGE - 2, "bad", True, "other")):
            msg = json.loads(json.dumps(original))
            msg["bindings"][0][field] = bad
            with self.assertRaises(ValueError):
                p.peer.install(msg, p.refs[:1])
        p.importer.assert_not_called()
        p.peer.install(original, p.refs[:1])
        msg = original
        p.owner.retire(p.peer.retire(p.refs[:1]))
        msg["segments"].clear()
        with self.assertRaises(ValueError):
            p.peer.install(msg, p.refs[:1])

    def test_atomic_registration_and_import_rollback(self):
        p = self.pool()
        for i, ref in enumerate(p.refs):
            p.kv.map_page(ref, name=i)
        r = _region(PAGE)
        p.register.side_effect = [r, BindRejected()]
        with self.assertRaises(BindRejected):
            p.prepare([0, 1])
        r.revoke_and_drain.assert_called_once()
        self.assertEqual(p.store.window_used, 0)
        p.register.side_effect = [_region(PAGE), _region(PAGE)]
        bad = _region(PAGE)
        bad.read_only = False
        first = _region(PAGE)
        p.importer.side_effect = [first, bad]
        with self.assertRaises(PermissionError):
            p.add([0, 1])
        for region in (first, bad):
            region.revoke_and_drain.assert_called_once()
        self.assertFalse(p.peer.source_bytes)

    def test_reject_unmapped_or_wrong_owner_and_refuse_unisolated(self):
        p = self.pool()
        with self.assertRaises(PermissionError):
            ReadPoolImports(p.importer, **dict(_options(3), isolated=False))
        with self.assertRaises((AttributeError, NotImplementedError)):
            p.prepare([0])
        p.kv.map_page(p.refs[0])
        with patch.object(p.kv, "get_object_locations", return_value=[(64, ["A"])]), self.assertRaises(PermissionError):
            p.prepare([0])
        self.assertEqual(p.store.window_used, 0)
        p.register.assert_not_called()

    def test_failed_consumer_is_never_retired(self):
        p = _Store(1)
        p.kv.map_page(p.refs[0])
        p.add([0])
        with patch("hisparse_onload.read_segments._quarantined", []) as held:
            with self.assertRaises(DrainError), p.peer.window(p.refs):
                raise DrainError("unknown consumer")
            self.assertTrue(held)
            with self.assertRaises(DrainError):
                p.peer.retire(p.refs)
            with self.assertRaises(DrainError):
                p.peer.close()
        self.assertEqual(p.store.window_used, 64)


class NativePoolTests(TestCase):
    @classmethod
    def setUpClass(cls):
        include = os.getenv("HISPARSE_URMA_INCLUDE_DIR")
        if not include or not shutil.which("cc"):
            raise SkipTest("URMA headers and a C compiler required")
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        tests = Path(__file__).resolve().parent
        native = tests.parent / "hisparse_onload/native"
        output = Path(directory.name) / "read_pool.so"
        subprocess.run(["cc", "-std=gnu11", "-Wall", "-Wextra", "-Werror", "-fPIC", "-shared",
                        "-DHISPARSE_URMA_OWNER_FIXTURE", "-I", include, "-I", str(native),
                        str(native / "urma_writes.c"), str(native / "urma_host_cache.c"),
                        str(tests / "test_urma_writes.c"), str(tests / "urma_host_cache_fixture.c"),
                        "-o", str(output)], check=True)
        lib = cls.lib = load_read_library(output)
        lib.test_read_queue_new.argtypes = [C.c_uint32, C.c_void_p, C.c_void_p, C.c_uint32]
        lib.test_read_queue_new.restype = C.POINTER(_Binding)
        lib.test_queue_free.argtypes = [C.POINTER(_Binding)]
        lib.test_reset.restype = lib.test_queue_free.restype = None
        lib.fixture_host_context.argtypes = [C.c_int]
        lib.fixture_host_context.restype = C.c_void_p
        lib.fixture_fail_register.argtypes = [C.c_int]
        lib.fixture_fail_register.restype = None

    def setUp(self):
        self.lib.test_reset()
        self.lib.fixture_fail_register(0)
        self.assertEqual(self.lib.fixture_active_segments(), 0)
        self.buff = (C.c_uint8 * 130)(*([0xff] * 130))
        self.destinations, self.contexts, self.lanes = {}, {}, {}
        capsule = C.pythonapi.PyCapsule_New
        capsule.argtypes, capsule.restype = [C.c_void_p, C.c_char_p, C.c_void_p], C.py_object
        for i, name in enumerate(("a", "b")):
            binding = self.lib.test_read_queue_new(i + 1, self.buff, self.buff, len(self.buff))
            self.addCleanup(self.lib.test_queue_free, binding)
            self.lanes[name] = capsule(binding.contents.lane, LANE, None)
            self.contexts[name] = capsule(self.lib.fixture_host_context(i), CONTEXT, None)
            self.destinations[name] = capsule(binding.contents.destination, SOURCE_SLICE, None)
        self.exporter = NativeReadPoolExporter(self.lib, contexts=self.contexts)
        self.importer = NativeReadPoolImporter(self.lib, lanes=self.lanes)
        self.p = _Store(4, self.exporter, self.importer)
        self.addCleanup(self.p.close)
        for i, ref in enumerate(self.p.refs):
            self.p.kv.map_page(ref, name=i // 2, offset=13 + i * 97)

    def test_registered_multi_rail_128_reads_then_retire(self):
        p = self.p
        p.add(range(4))
        self.assertEqual(self.lib.fixture_active_segments(), 8)
        self.assertEqual(p.owner.stats()["registered_bytes"], 4 * PAGE)
        self.assertEqual(p.peer.stats()["registered_bytes"], 4 * PAGE)
        release = Mock(return_value=None)
        with p.peer.window(p.refs) as view:
            reg = self.importer.bind(view, destinations=self.destinations, destination_bytes=128,
                                     wait_activity=Mock(), confirm_drained=Mock(return_value=None), release=release)
            session = open_read_session(reg, rails=tuple(self.lanes), source_bytes=view.source_bytes,
                                        read_library=self.lib, generation=7, is_live=lambda g: g == 7,
                                        wait_reusable=lambda **kw: None, max_wr_bytes=128, max_dst_sge=4,
                                        post_chain=8, queue_depth=8, batch_routing="contiguous")
        for i in range(128):
            with p.peer.window(p.refs) as v:
                plan = v.spans([
                    (ref, i % 56 + k * 4, j * 32 + k * 16, 4)
                    for j, ref in enumerate(p.refs) for k in range(2)])
                result = session.read(plan, generation=7)
                self.assertEqual((result.nbytes, result.posts, result.wrs, result.sges, result.completions),
                                 (32, 2, 4, 8, 4))
                self.assertEqual(result.by_rail, {"a": 16, "b": 16})
        self.assertEqual(self.lib.test_post_calls(), 256)
        pattern = b"".join((bytes([j]) * 4 + bytes([255]) * 12) * 2 for j in range(1, 5))
        self.assertEqual(bytes(self.buff), b"\xff" + pattern + b"\xff")
        self.assertEqual(p.kv.gets, [4])
        self.assertEqual(p.kv.lookups, [4])
        with self.assertRaises(BufferError):
            p.peer.retire(p.refs)
        session.close()
        release.assert_called_once()
        p.owner.retire(p.peer.retire(p.refs))
        self.assertEqual(p.store.window_used, 0)
        p.close()
        self.assertEqual(self.lib.fixture_active_segments(), 0)

    def test_rejection_unwinds_native_handles(self):
        self.lib.fixture_fail_register(2)
        with self.assertRaises(BindRejected):
            self.p.add([0])
        self.assertEqual(self.lib.fixture_active_segments(), 0)
        self.assertEqual(self.p.store.window_used, 0)

    def test_reject_foreign_peer_and_wrong_permission(self):
        msg = self.p.prepare([0])
        entry = msg["segments"][0]
        original = bytes.fromhex(entry[2])
        for index in (1, 5):
            fields = list(_WIRE.unpack_from(original, _WIRE.size))
            fields[index] ^= 1
            entry[2] = (original[:_WIRE.size] + _WIRE.pack(*fields)).hex()
            with self.assertRaises(BindRejected):
                self.p.peer.install(msg, self.p.refs[:1])
            self.assertEqual(self.lib.fixture_active_segments(), 2)

    def test_held_local_read_slab_reused_and_borrowed_foreground(self):
        self.p.add([0, 1])
        backing = mmap(-1, PAGE)
        self.addCleanup(backing.close)
        addr = C.addressof(C.c_uint8.from_buffer(backing))
        slab = SimpleNamespace(data_ptr=lambda: addr)
        with patch("hisparse_onload.urma_read_segments.pinned_bytes", return_value=PAGE):
            handle = self.importer.register_host(slab)
        self.assertEqual(handle.registered_bytes, 2 * PAGE)
        self.assertEqual(self.lib.fixture_active_segments(), 6)
        for i in range(2):
            with self.p.peer.window(self.p.refs[:2]) as sources:
                reg = self.importer.bind(sources, destinations=handle.destinations, destination_bytes=PAGE,
                                         wait_activity=Mock(), confirm_drained=Mock(return_value=None),
                                         lanes=self.lanes, release=lambda: None)
                session = open_read_session(reg, rails=tuple(self.lanes), source_bytes=sources.source_bytes,
                                            read_library=self.lib, generation=7, is_live=lambda g: g == 7,
                                            wait_reusable=lambda **kw: None, max_wr_bytes=128, max_dst_sge=4,
                                            post_chain=8, queue_depth=8, batch_routing="contiguous")
                plan = sources.spans([(self.p.refs[0], i, i * 16, 3), (self.p.refs[1], i, 3 + i * 16, 5)])
                session.read(plan, generation=7)
                self.assertEqual(backing[i * 16:i * 16 + 9], bytes([1]*3 + [2]*5 + [0]))
                with self.assertRaises(BufferError):
                    handle.close()
                session.close()
            self.assertEqual(self.lib.fixture_active_segments(), 6)
        handle.close()
        handle.close()
        self.assertEqual(self.lib.fixture_active_segments(), 4)

    def test_foreign_local_read_lane_refused_before_submission(self):
        self.p.add([0])
        release = Mock(return_value=None)
        wrong = {"a": self.lanes["b"], "b": self.lanes["a"]}
        with self.p.peer.window(self.p.refs[:1]) as sources:
            with self.assertRaises(ValueError):
                self.importer.bind(sources, destinations=self.destinations, destination_bytes=128,
                                   wait_activity=Mock(), confirm_drained=Mock(return_value=None),
                                   lanes=wrong, release=release)
        release.assert_called_once()
        self.assertEqual(self.lib.test_post_calls(), 0)
