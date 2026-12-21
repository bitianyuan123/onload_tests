"""CPU integration of the out-of-tree adapters against unmodified factory code."""

from contextlib import contextmanager
import importlib.util
import os
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from hisparse_onload.framework_pages import HostPages
from hisparse_onload.mooncake import _protocol
from hisparse_onload.testing import NativeKVFixture, load_test_sdk

try:
    import torch
except ImportError:
    torch = None


ROOT = Path(__file__).resolve().parents[1]
FORK = Path(os.getenv("HISPARSE_SGLANG_ROOT", ROOT / "sglang")) / "python/sglang/srt/mem_cache"
UPSTREAM = ROOT / "research_src/sglang-current/python/sglang/srt/mem_cache"


@contextmanager
def native_store():
    kv = NativeKVFixture()
    kv.init = Mock()
    config = dict(namespace="test", local=dict(host="local", port=1), window_bytes=16, profile=True)
    sdk = _protocol() if os.getenv("HISPARSE_PROTOCOL_FILE") else load_test_sdk()
    modules = {"yr.datasystem.hisparse": sdk,
               "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: kv)}
    with patch.dict(sys.modules, modules):
        yield config, kv


def _source(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@contextmanager
def dynamic_backend(root, store, **options):
    disabled = SimpleNamespace(get=lambda: None)
    envs = SimpleNamespace(SGLANG_TEST_HICACHE_BACKEND_RANDOM_DELAY=disabled,
                           SGLANG_TEST_HICACHE_BACKEND_RANDOM_FAILURE=disabled)
    with patch.dict(sys.modules, {"sglang.srt.environ": SimpleNamespace(envs=envs)}):
        sys.modules.pop("hisparse_onload.framework_sglang", None)
        api = _source("sglang.srt.mem_cache.hicache_storage", root / "hicache_storage.py")
        factory = _source("_test_sglang_factory", root / "storage/backend_factory.py")
        extra = dict(backend_name="hisparse-pages", module_path="hisparse_onload.framework_sglang",
                     class_name="HiSparseStorage", interface_v1=1, compatibility_id="model-test", store=store)
        config = api.HiCacheStorageConfig(0, 1, 0, 1, 0, 1, True, False, True, "test",
                                         extra_config=extra, **options)
        pool = _Pool()
        backend = factory.StorageBackendFactory.create_backend("dynamic", config, pool)
        try:
            backend.register_mem_pool_host(pool)
            backend.register_mem_host_pool_v2(pool, api.PoolName.KV)
            backend.on_host_pools_registered()
            yield api, backend, pool
        finally:
            backend.close()


class _Pool:
    page_size = 2
    logical_size = 16

    def __init__(self):
        self.data = torch.arange(64, dtype=torch.uint8).reshape(self.logical_size, 4)

    def get_data_page(self, offset, flat):
        return self.data[offset:offset + 2].flatten()

    def get_dummy_flat_data_page(self):
        return torch.empty(8, dtype=torch.uint8)

    def set_from_flat_data_page(self, offset, data):
        self.data[offset:offset + 2].copy_(data.reshape(2, 4))


class PagesTest(unittest.TestCase):
    def test_immutable_domain_and_integrity(self):
        with native_store() as (config, kv):
            pages = HostPages(config, "model", "plugin")
            other = HostPages(config, "other", "plugin")
            key = pages.address(b"k")
            self.assertNotEqual(key, other.address(b"k"))
            self.assertTrue(pages.write([key], lambda i: memoryview(b"data"))[0])
            self.assertTrue(pages.write([key], lambda i: memoryview(b"data"))[0])
            self.assertFalse(pages.write([key], lambda i: memoryview(b"oops"))[0])
            ref, = pages.resolve([key])
            kv.objects[ref.key] = b"oops"
            with self.assertRaises(ValueError):
                pages.read([key], lambda *_: self.fail("corrupt data reached the consumer"))
            self.assertEqual(pages.store.window_used, 0)
            pages.close()
            other.close()

    def test_mode_and_compatibility(self):
        with native_store() as (config, _):
            for extra in (dict(rh2d_mode="required"), dict(host_cache={}), dict(rh2d_provider="multirail")):
                with self.assertRaises(ValueError):
                    HostPages(config | extra, "id", "plugin")
            with self.assertRaises(ValueError):
                HostPages(config, "", "plugin")

    def test_disappearing_object_and_window(self):
        with native_store() as (config, kv):
            pages = HostPages(config, "model", "plugin")
            keys = [pages.address(bytes([i])) for i in range(3)]
            data = [bytes([i]) * 8 for i in range(3)]
            self.assertEqual(pages.write(keys, lambda i: memoryview(data[i])), [True] * 3)
            delivered = {}
            def copy(i, view):
                delivered[i] = bytes(view)
                return True

            with patch.object(kv, "get_read_only_buffers", wraps=kv.get_read_only_buffers) as calls:
                self.assertEqual(pages.read(keys, copy), [True] * 3)
                self.assertEqual(calls.call_count, 2)
            self.assertEqual(delivered, dict(enumerate(data)))
            delivered.clear()
            with patch.object(kv, "get_read_only_buffers", wraps=kv.get_read_only_buffers) as calls:
                self.assertEqual(pages.read([keys[0], keys[0], keys[2]], copy), [True] * 3)
                self.assertEqual(calls.call_count, 1)
            self.assertEqual(delivered, {0: data[0], 1: data[0], 2: data[2]})
            del kv.objects[pages.resolve(keys)[1].key]
            delivered.clear()
            self.assertEqual(pages.read(keys, copy), [True, False, True])
            self.assertEqual(delivered, {0: data[0], 2: data[2]})
            self.assertEqual(pages.store.window_used, 0)
            pages.close()


@unittest.skipUnless(torch is not None and FORK.exists(), "SGLang sources and CPU torch required")
class HiCacheTest(unittest.TestCase):
    def _roundtrip(self, root, config):
        with dynamic_backend(root, config) as (api, backend, pool):
            keys = ["a", "b", "c"]
            offsets = torch.arange(6)
            before = pool.data.clone()
            self.assertEqual(backend.batch_set_v1(keys, offsets), [True] * 3)
            self.assertEqual(backend.batch_exists(["a", "x", "b"]), 1)
            self.assertIsNone(backend.get("a", torch.empty(9, dtype=torch.uint8)))
            self.assertTrue(backend.exists("b"))
            self.assertEqual(backend.get("b").tolist(), before[2:4].flatten().tolist())
            pool.data.fill_(255)
            status = backend.batch_get_v1(["c", "x", "a"], offsets)
            self.assertEqual(status, [True, False, True])
            self.assertTrue(torch.equal(pool.data[:2], before[4:6]))
            self.assertTrue(torch.equal(pool.data[4:6], before[:2]))
            self.assertTrue((pool.data[2:4] == 255).all())
            self.assertTrue((pool.data[6:] == 255).all())
            guard = pool.data.clone()
            for bad in ([1, 2], [0, 3], [0], [-2, -1], [16, 17], [0.0, 1.0]):
                self.assertEqual(backend.batch_get_v1(["a"], torch.tensor(bad)), [False])
            self.assertEqual(backend.batch_get_v1(["a", "c"], torch.tensor([0, 1, 0, 1])), [False] * 2)
            self.assertTrue(torch.equal(pool.data, guard))
            self.assertFalse(backend.clear())

    def test_fork_factory(self):
        with native_store() as (config, _):
            self._roundtrip(FORK, config)

    @unittest.skipUnless(UPSTREAM.exists(), "upstream SGLang source snapshot unavailable")
    def test_upstream_factory(self):
        with native_store() as (config, _):
            self._roundtrip(UPSTREAM, config)

    def test_sidecar_prefix_and_offsets(self):
        with native_store() as (config, _), dynamic_backend(FORK, config) as (api, backend, pool):
            keys = list("abcde")
            self.assertEqual(backend.batch_set_v1(keys, torch.arange(10)), [True] * 5)
            side = _Pool()
            name = api.PoolName.SWA
            backend.register_mem_host_pool_v2(side, name)
            rows = torch.tensor([0, 1, 2, 3, 6, 7, 8, 9])
            transfer = api.PoolTransfer(name, host_indices=rows, keys=list("abde"))
            self.assertEqual(backend.batch_set_v2([transfer]), {name: [True] * 4})
            trailing = api.PoolTransfer(name, hit_policy=api.PoolHitPolicy.TRAILING_PAGES, keys=list("de"))
            full = backend.batch_exists_v2(keys, [trailing])
            self.assertEqual(full.kv_hit_pages, 5)
            self.assertEqual(full.restorable_prefix_pages, [1, 2, 5])
            self.assertEqual(backend.batch_exists_v2(keys, [transfer]).restorable_prefix_pages, [1, 2])
            side.data.fill_(255)
            malformed = [api.PoolTransfer(name, host_indices=rows[:1], keys=["a"]),
                         api.PoolTransfer(name, host_indices=rows[1:4], keys=["b"])]
            self.assertEqual(backend.batch_get_v2(malformed), {name: [False] * 2})
            self.assertTrue((side.data == 255).all())
            self.assertEqual(backend.batch_get_v2([transfer]), {name: [True] * 4})
            self.assertTrue(torch.equal(side.data[rows], pool.data[rows]))
            self.assertTrue((side.data[4:6] == 255).all())

    def test_refuse_unified(self):
        with native_store() as (config, _), self.assertRaisesRegex(ValueError, "rank-local"):
            with dynamic_backend(FORK, config, unified_suffixes=["other"]):
                self.fail("unsupported mapping accepted")

    @unittest.skipUnless(os.getenv("MOONCAKE_TEST_MASTER"), "set MOONCAKE_TEST_MASTER for TCP")
    def test_mooncake_tcp(self):
        from onload_tests.mooncake_probe import _master
        with patch.dict(os.environ, {"MC_STORE_MEMCPY": "0"}), _master(Path(os.environ["MOONCAKE_TEST_MASTER"])) as addr:
            setup = dict(local_hostname="127.0.0.1", metadata_server="P2PHANDSHAKE", global_segment_size=16 << 20,
                         local_buffer_size=4 << 20, protocol="tcp", rdma_devices="", master_server_addr=addr)
            config = dict(backend="mooncake", mooncake=setup, window_bytes=65536, namespace="isolated")
            self._roundtrip(FORK, config)


@unittest.skipIf(torch is None, "framework adapters need torch")
@patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES="512", HISPARSE_ASYNC_SEAL_DEPTH="4",
            HISPARSE_SEAL_BATCH_PAGES="2", HISPARSE_SEAL_BORROW="1", HISPARSE_TAIL_ARENA="1",
            HISPARSE_SEAL_NX_WORKERS="2", HISPARSE_PRIVATE_DATA_RECEIPT="1")
class GroupedAdapterTests(unittest.TestCase):
    def test_vllm_mirror_two_blocks(self):
        from hisparse_onload import PageTransfer
        from hisparse_onload.testing import fixture_store
        path = Path(os.getenv("HISPARSE_VLLM_ROOT", ROOT / "vllm")) / "vllm/v1/hisparse"
        if not (path / "external_source.py").is_file():
            self.skipTest("requires vLLM R9 external source")
        with patch.dict(sys.modules):
            _source("vllm.v1.hisparse.plan_export", path / "plan_export.py")
            module = _source("_seal_source", path / "external_source.py")
            kv = NativeKVFixture()
            tx = PageTransfer(fixture_store(4096, client=kv), profile=True)
            source = module.SourceLayer(tx, page_rows=4, row_bytes=16, num_pages=16)
            rows = torch.arange(128, dtype=torch.uint8).reshape(2, 4, 16)
            try:
                source.mirror(rows, [(0, 4, 3), (4, 8, 3)])
                source.mirror(rows, [(3, 7, 1), (7, 11, 1)])
                source.guard.poll_seals(drain=True)
                self.assertEqual(tx.stats()["seal_batch_groups"], 1)
                restored = torch.zeros_like(rows)
                source.gather(restored, [(4 + i, i) for i in range(8)])
                self.assertTrue(torch.equal(restored, rows))
            finally:
                source.close()
            self.assertFalse(kv.objects or tx.store.window_used or tx.tail_pool.used)

    def test_sglang_coordinator_two_layers(self):
        from hisparse_onload import PageTransfer
        path = FORK.parents[3] / "test/manual/mem_cache/test_hisparse_datasystem_cpu.py"
        if not path.is_file():
            self.skipTest("requires SGLang HiSparse coordinator fixture")
        with patch.dict(sys.modules):
            fixture = _source("_seal_coordinator", path)
            case = fixture.TestHostOnload()
            case.setUpClass()
            case.setUp()
            c = case.c
            c.kv_layers[1] = c.kv_layers[0] + 40
            c.transfer = PageTransfer(c.store, profile=True)
            state = c.requests[0] = c._new_state("seal-test")
            try:
                for row in (0, 1):
                    c._write_rows(state, row, [row], c.kv_layers, decode=True)
                state.seals.drain()
                self.assertEqual(c.transfer.stats()["seal_batch_groups"], 1)
                for layer, tensor in c.kv_layers.items():
                    c._apply_plan([(0, 0, 6), (0, 1, 7)], layer)
                    self.assertTrue(torch.equal(tensor[6:8], tensor[:2]))
            finally:
                state.close()
                c._write_pipeline.close()
                case.doCleanups()
            self.assertFalse(case.client.objects or c.store.window_used or c.transfer.tail_pool.used)
