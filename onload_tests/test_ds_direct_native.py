"""DS grants through the native UMDK queue ABI and C++ READ issuer with CPU-backed memory."""

import ctypes as C
from contextlib import nullcontext
from importlib.util import find_spec
from mmap import mmap, PAGESIZE
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import SkipTest, TestCase
from unittest.mock import Mock, patch

import numpy as np

from hisparse_onload import client_gpu
from hisparse_onload.bar1_read import Bar1Window
from hisparse_onload.client_lanes import _capsule
from hisparse_onload.ds_direct import ClientLink, DirectControl, DirectImports
from hisparse_onload.pull_transport import PullTransport
from hisparse_onload.registered_transport import BindRejected
from hisparse_onload.testing import load_test_sdk
from hisparse_onload.urma_host_cache import CONTEXT, _WIRE
from hisparse_onload.urma_read_segments import NativeReadPoolExporter
from .test_client_lanes import topology
from .test_read_segments import PoolKV


class _Endpoint(PoolKV):
    def __init__(self, lib):
        super().__init__()
        lib.mock_owner_context.argtypes = [C.c_uint]
        lib.mock_owner_context.restype = C.c_void_p
        ctx = {f"r{i}": _capsule(lib.mock_owner_context(i), CONTEXT) for i in range(2)}
        self.exporter = NativeReadPoolExporter(lib, contexts=ctx)
        self.holds = {}
        self.ready = {}
        self.allocations = []
        self.partition = False
        self.events = []

    def register(self, key):
        data = self.objects[key]
        slab = mmap(-1, PAGESIZE)
        slab[:len(data)] = data
        base = C.addressof(C.c_ubyte.from_buffer(slab))
        guard = SimpleNamespace(base=base, size=PAGESIZE, slab=slab)
        if self.partition:
            self.objects[key] = memoryview(slab)[:len(data)].toreadonly()
            self.allocations.append((self.objects[key], slab))
        return self.exporter(base, PAGESIZE, guard)

    @staticmethod
    def supports_direct_reads():
        return True

    def prepare_direct_reads(self, keys, rails, session):
        self.events.append(("prepare", len(keys)))
        rows = []
        for key in keys:
            data = self.objects[key]
            prepared = key in self.ready
            region = self.holds[session, key] = self.ready.pop(key) if prepared else self.register(key)
            endpoints = []
            for i in range(rails):
                wire = region.descriptor[i * _WIRE.size:(i + 1) * _WIRE.size]
                eid, uasid = _WIRE.unpack(wire)[:2]
                endpoints.append(dict(index=i, jetty_id=i + 3, jetty_token=41, segment=wire, eid=eid, uasid=uasid))
            rows.append(dict(key=key, size=len(data), version=1, owner="B", epoch="first", token=f"lease{len(rows)}",
                             rails=endpoints, read_partition=self.partition, preregistered=prepared))
        return rows

    def release_direct_reads(self, keys, session, *, rails):
        self.events.append(("release", len(keys)))
        for key in keys:
            region = self.holds.pop((session, key))
            slab = region.guard.slab
            region.revoke_and_drain()
            if not self.partition:
                slab.close()

    def close_partitions(self):
        for value, slab in self.allocations:
            value.release()
            slab.close()
        self.allocations.clear()


class _Target(np.ndarray):
    device = "cuda:0"
    is_cuda = True

    def is_contiguous(self):
        return True

    def data_ptr(self):
        return self.ctypes.data


class NativeDirectTest(TestCase):
    @classmethod
    def setUpClass(cls):
        include = os.getenv("HISPARSE_URMA_INCLUDE_DIR")
        if not include or not shutil.which("cc") or find_spec("_hisparse_read_plan") is None:
            raise SkipTest("requires HISPARSE_URMA_INCLUDE_DIR, cc and the native C++ row engine")
        tmp = TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        tests = Path(__file__).parent
        native = tests.parent / "hisparse_onload/native"
        cls.path = str(Path(tmp.name) / "direct.so")
        subprocess.run(["cc", "-std=gnu11", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC", "-pthread",
                        "-DHISPARSE_URMA_OWNER_FIXTURE", "-I", include, "-I", native, native / "urma_writes.c",
                        native / "urma_host_cache.c", native / "urma_client_lanes.c", tests / "test_urma_writes.c",
                        tests / "urma_host_cache_fixture.c", tests / "urma_client_lanes_fixture.c", "-o", cls.path],
                       check=True)
        cls.lib = C.CDLL(cls.path)

    def setUp(self):
        self.lib.test_reset()
        self.lib.fixture_corrupt_import(0)
        self.lib.fixture_fail_register(0)
        self.lib.mock_configure(0, 0, 0, 0)
        self.kv = _Endpoint(self.lib)
        self.addCleanup(self.kv.close_partitions)
        store = load_test_sdk().HiSparseStore(self.kv, PAGESIZE, namespace="client-direct", integrity_mode="standard")
        self.request = store.private_request()
        self.addCleanup(self.request.close)
        self.scope = self.request.store
        self.refs = [self.request.put(f"op-{i}", bytes(range(64 * i, 64 * (i + 1)))) for i in range(4)]
        self.kv.gets.clear()
        self.slab = mmap(-1, PAGESIZE)
        self.target = np.frombuffer(self.slab, np.uint8).view(_Target)
        self.stream = Mock(device=self.target.device)
        self.stream.query.return_value = True
        self.cuda = Mock()
        self.cuda.select.side_effect = lambda *args: nullcontext()
        self.mapper = Mock()
        self.mapper.close.return_value = None
        self.release = Mock(return_value=None)
        self.enterContext(patch.object(client_gpu, "_Cuda", return_value=self.cuda))
        self.enterContext(patch.object(client_gpu, "_installed_factory", return_value=Mock(return_value=self.mapper)))
        self.enterContext(patch("hisparse_onload.urma_read_segments.pinned_bytes", return_value=PAGESIZE))
        self.enterContext(patch.dict(os.environ, HISPARSE_READ_PLANNER="native", HISPARSE_READ_ISSUER="native",
                                     HISPARSE_READ_THREAD="1", HISPARSE_READ_TIMING="1"))

    def link(self, gpu):
        link = ClientLink(library=self.path, devices=topology()["devices"],
                          queue=dict(max_wr_bytes=128, max_dst_sge=4, queue_depth=8, post_chain=8, cq_batch=8,
                                     stripe_threshold_bytes=1, batch_routing="contiguous"),
                          gpu=dict(provider="fixture", bar1_max_bytes=2 * PAGESIZE) if gpu else None)
        imports = DirectImports(link, max_entries=4, max_segments=4, max_registered_bytes=8 * PAGESIZE,
                                max_bytes=256)
        source = "partition" if self.kv.partition else "snapshot"
        return PullTransport(DirectControl(self.kv, link, imports, read_source=source), imports, link,
                             staging=None if gpu else self.target)

    def run_transfer(self, gpu, partition=False):
        self.kv.partition = partition
        if partition:
            for ref in self.refs:
                self.kv.ready[ref.key] = self.kv.register(ref.key)
            self.assertEqual(self.lib.fixture_active_segments(), 8)
        tx = self.link(gpu)
        self.addCleanup(tx.close)
        tx.prepare(self.scope, self.refs, origin="history")
        self.assertEqual(self.lib.fixture_active_segments(), 16)
        self.assertEqual(self.kv.events, [("prepare", 4)])
        self.target.is_cuda = gpu
        if gpu:
            self.target.data_ptr = lambda: 16 * PAGESIZE
            self.mapper.map_bar1.return_value = Bar1Window(
                self.target.device, tx.bind._generation, self.target.data_ptr(), self.target.ctypes.data,
                PAGESIZE, self.release)
        self.lib.test_skip_polls(3)
        steps = 128
        for step in range(steps):
            self.target[:] = 0xa5
            rows = [(ref, step % 56 + k * 4, j * 32 + k * 16 + 1, 4)
                    for j, ref in enumerate(self.refs) for k in range(2)]
            expected = bytearray([0xa5]) * PAGESIZE
            for ref, offset, pos, n in rows:
                expected[pos:pos+n] = self.kv.objects[ref.key][offset:offset+n]
            self.assertEqual(sum(tx.foreground.read(rows, self.target, self.stream if gpu else None)), 32)
            self.assertEqual(self.slab[:], bytes(expected))
        self.assertEqual(self.lib.fixture_active_segments(), 18)
        self.assertEqual(self.kv.events, [("prepare", 4)])
        self.assertFalse(self.kv.gets)
        prefix = "pull_gpu_" if gpu else "pull_staged_"
        stats = tx.stats()
        for field, unit in dict(bytes=32, wrs=4, sges=8, posts=2, completions=4, rail_0_bytes=16,
                                rail_1_bytes=16, native_issues=1, native_plans=1, thread_issues=1).items():
            self.assertEqual(stats[prefix + field], steps * unit, field)
        self.assertEqual(self.lib.test_post_calls(), 2 * steps)
        self.assertEqual(stats["pull_ds_preregistered"], 4 if partition else 0)
        self.assertEqual(stats["pull_ds_snapshot_bytes"], 0 if partition else 256)
        self.assertEqual(stats["pull_ds_partition_bytes"], 256 if partition else 0)
        self.assertFalse(self.kv.ready)
        self.assertEqual(stats["pull_binds"], 1)
        self.assertEqual(stats["pull_bind_hits"], steps - 1)
        self.assertEqual(stats["pull_ds_live_registered_bytes"], 8 * PAGESIZE)
        tx.discard(self.scope)
        self.assertEqual(self.kv.events, [("prepare", 4), ("release", 4)])
        self.assertEqual(tx.stats()["pull_ds_live"], 0)
        self.assertEqual(self.lib.fixture_active_segments(), 2)
        tx.close()
        self.assertFalse(self.kv.holds)
        self.assertEqual(self.lib.fixture_active_segments(), 0)
        self.assertEqual(self.lib.mock_live(), 0)
        if gpu:
            self.assertEqual(self.cuda.flush.call_count, steps + 1)
            self.mapper.map_bar1.assert_called_once()
            self.release.assert_called_once_with()
            self.mapper.close.assert_called_once_with()

    def test_staged_thread_issuer_wr_lists_and_reverse_completions(self):
        self.run_transfer(False)

    def test_gpu_thread_issuer_wr_lists_visibility_and_release(self):
        self.run_transfer(True)

    def test_borrow_prepared_partition_to_staged(self):
        self.run_transfer(False, partition=True)

    def test_borrow_prepared_partition_to_gpu(self):
        self.run_transfer(True, partition=True)

    def test_rejected_native_import_retires_every_ds_grant(self):
        tx = self.link(False)
        self.addCleanup(tx.close)
        self.lib.fixture_corrupt_import(1)
        with self.assertRaises(BindRejected):
            tx.prepare(self.scope, self.refs)
        self.assertEqual(self.kv.events, [("prepare", 4), ("release", 4)])
        self.assertFalse(self.kv.holds)
        self.assertEqual(self.lib.fixture_active_segments(), 0)
        self.assertEqual(self.lib.test_post_calls(), 0)
        tx.close()
        self.assertEqual(self.lib.mock_live(), 0)
