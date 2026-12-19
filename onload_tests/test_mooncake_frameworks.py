"""Exercise checkout adapters via real Mooncake configuration. Only the device transport is simulated with a master."""

from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import runpy
import sys
import tempfile
from unittest.mock import patch

import torch

from hisparse_onload import PageTransfer, open_store
from .mooncake_probe import _master
from .test_mooncake import MooncakeFixture
from .test_rh2d import InMemoryDeviceRead, cpu_destination

ROOT = Path(__file__).resolve().parents[1]
_MASTER = os.getenv("MOONCAKE_TEST_MASTER")
if _MASTER:
    import mooncake as _real_mooncake


class _OwnerRead(InMemoryDeviceRead):
    def release(self):
        self.payload.release()
        super().release()


class TestMooncakeFrameworks(MooncakeFixture):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.dict(os.environ, HISPARSE_DS_CONFIG="", HISPARSE_TEST_DEVICE="cpu",
                                     HISPARSE_EXPECTED_OWNER_ID="", HISPARSE_PROFILE="1", HISPARSE_READ_POLICY="0",
                                     HISPARSE_PRIVATE_TAIL_BYTES="0", MC_STORE_MEMCPY="0"))
        self.enterContext(patch("hisparse_onload.testing.load_test_sdk", return_value=self.sdk))
        self.enterContext(patch("hisparse_onload.bridge._rh2d_destination", cpu_destination))
        self.enterContext(patch("hisparse_onload.providers._installed_factory", side_effect=self.factory))
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "mooncake.json"
        owner_cfg = dict(self.config)
        if _MASTER:
            self.enterContext(patch.dict(sys.modules, mooncake=_real_mooncake))
            addr = self.enterContext(_master(Path(_MASTER)))
            setup = dict(local_hostname="127.0.0.1", metadata_server="P2PHANDSHAKE", global_segment_size=0,
                         local_buffer_size=4 << 20, protocol="tcp", rdma_devices="", master_server_addr=addr)
            self.config["mooncake"] = setup
            owner_cfg["mooncake"] = dict(setup, global_segment_size=16 << 20)
        self.owner = open_store(owner_cfg, host_only=True)
        self.addCleanup(self.owner.close)
        self.reads = []

    def factory(self, group, name):
        self.assertEqual((group, name), ("hisparse_onload.device_reads", "cpu_owner"))
        return lambda **kwargs: self

    def acquire_verified_device_read(self, key, size, digest):
        buffer, = self.owner._reader.get_read_only_buffers([key])
        view = buffer.immutable_data().cast("B")
        self.assertEqual((len(view), sha256(view).hexdigest()), (size, digest))
        lease = _OwnerRead(view)
        self.reads.append(lease)
        return lease

    def load(self, relative):
        path = ROOT / relative
        if not path.is_file():
            self.skipTest(f"framework checkout required at {path}")
        return runpy.run_path(str(path))

    def check(self, transfer, mode, expected=None):
        self.assertEqual(transfer.store.rh2d_mode, mode)
        self.assertIn("mooncake_snapshot_keys", transfer.store.profile_snapshot())
        stats = transfer.stats()
        if expected:
            self.assertEqual((stats["read_pages"], stats["read_selected_bytes"]), expected)
        self.assertGreater(stats["read_pages"], 0)
        route = "rh2d" if mode == "required" else "host"
        self.assertEqual(stats["read_" + route + "_pages"], stats["read_pages"])
        self.assertEqual(stats.get("read_rh2d_fallback_pages", 0), 0)
        self.assertEqual(len(self.reads), stats["read_pages"] if mode == "required" else 0)
        self.assertTrue(all(read.released for read in self.reads))
        self.assertEqual(transfer.store.window_used, 0)
        self.assertEqual(transfer.store.profile_snapshot()["mooncake_device_reads"], 0)

    def configure(self, mode):
        self.reads.clear()
        cfg = dict(self.config, rh2d_mode=mode)
        if mode == "required":
            cfg["rh2d_provider"] = "cpu_owner"
        self.path.write_text(json.dumps(cfg), encoding="utf-8")
        return patch.dict(os.environ, HISPARSE_DS_CONFIG=str(self.path))

    def test_vllm_cross_worker_prefix_indexer_and_sparse_cow(self):
        self.enterContext(patch.object(sys, "path", [str(ROOT / "vllm"), *sys.path]))
        suite = self.load("vllm/tests/v1/kv_connector/unit/test_hisparse_external_source.py")
        for mode in ("staged", "required"):
            with self.subTest(mode=mode), self.configure(mode), ExitStack() as stack:
                case = suite["TestExternalSource"]("test_cross_worker_prefix_indexer_and_sparse_decode")
                case.setUp()
                stack.callback(case.transfer.store.close)
                stack.callback(case.doCleanups)
                case.test_cross_worker_prefix_indexer_and_sparse_decode()
                self.check(case.transfer, mode, (5, 80))

    def test_sglang_prefix_restore_decode_and_private_release(self):
        suite = self.load("sglang/test/manual/mem_cache/test_hisparse_datasystem_cpu.py")
        case_type = suite["TestHostOnload"]
        case_type.setUpClass()
        for mode in ("staged", "required"):
            with self.subTest(mode=mode), self.configure(mode), ExitStack() as stack:
                case = case_type("test_prefill_prefix_decode_and_release")
                case.setUp()
                stack.callback(lambda: case.c.store.close())
                stack.callback(case.doCleanups)
                case.test_prefill_prefix_decode_and_release()
                self.check(case.c.transfer, mode)

    def test_sglang_same_step_repairs_only_one_cold_row(self):
        suite = self.load("sglang/test/manual/mem_cache/test_hisparse_datasystem_cpu.py")
        case_type = suite["TestHostOnload"]
        case_type.setUpClass()
        for mode in ("staged", "required"):
            with self.subTest(mode=mode), self.configure(mode), ExitStack() as stack:
                case = case_type("test_same_step_only_materializes_recorded_misses")
                case.setUp()
                c = case.c
                c.store = open_store(json.loads(self.path.read_text()))
                c.transfer = PageTransfer(c.store)
                stack.callback(c.store.close)
                stack.callback(case.doCleanups)
                req = case.req(0)
                c.admit_request_into_staging(req)
                case.addCleanup(c.release_request, req)
                selected = torch.tensor([[1, 3]])
                expected = c.kv_layers[0][selected[0]].clone()
                c.kv_layers[0][9].copy_(expected[0])
                c.kv_layers[0][10].fill_(255)

                def plan(*args, record_plan):
                    self.assertTrue(record_plan)
                    if not torch.equal(c.kv_layers[0][10], expected[1]):
                        c._miss_count[0] = 1
                        c._miss_src[0, 0] = 3
                        c._miss_dst[0, 0] = 10
                    return torch.tensor([[9, 10]], dtype=torch.int32)

                with patch.object(suite["CPUKernel"], "_run_swap_in_kernel", side_effect=plan):
                    for _ in range(2):
                        slots = c.swap_in_selected_pages(torch.tensor([0]), torch.tensor([5]), selected, 0)
                        self.assertTrue(torch.equal(c.kv_layers[0][slots[0].long()], expected))
                        self.check(c.transfer, mode, (1, 3))

    def test_sglang_hicache_host_only_never_opens_device_provider(self):
        suite = self.load("sglang/test/manual/mem_cache/test_hisparse_datasystem_cpu.py")
        _, _, cache, storage = suite["cpu_modules"]()
        settings = dict(self.config, rh2d_mode="required", rh2d_provider="must_not_load")
        extra = dict(datasystem=settings, compatibility_id="model-v1")
        config = cache.HiCacheStorageConfig(0, 1, 0, 1, 0, 1, True, False, True, "test", extra_config=extra)
        plugin = storage.DataSystemStorage(config)
        self.addCleanup(plugin.store.close)
        page = torch.arange(16, dtype=torch.uint8)
        self.assertTrue(plugin.set("prefix", page))
        self.assertTrue(torch.equal(plugin.get("prefix"), page))
        self.assertEqual(plugin.store.rh2d_mode, "staged")
        self.assertIn("mooncake_snapshot_keys", plugin.store.profile_snapshot())
