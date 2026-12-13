"""Run the checked-out framework adapters with a CPU transport double."""

import os
import runpy
import sys
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import torch

from hisparse_onload import PageTransfer, open_store, testing
from onload_tests.test_rh2d import OwnerProvider, cpu_destination


ROOT = Path(__file__).resolve().parents[1]


class TestFrameworkReadRoutes(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(
            patch.dict(
                os.environ,
                HISPARSE_DS_CONFIG="",
                HISPARSE_TEST_DEVICE="cpu",
                HISPARSE_PROFILE="1",
            )
        )
        self.stack.enter_context(
            patch("hisparse_onload.bridge._rh2d_destination", cpu_destination)
        )

    def load_framework_test(self, path):
        path = ROOT / path
        if not path.is_file():
            self.skipTest(f"framework checkout required at {path}")
        return runpy.run_path(str(path))

    def store(self, client, window, mode):
        self.provider = OwnerProvider(client)
        config = dict(local=dict(host="reader.test", port=1001), namespace="framework",
                      window_bytes=window, rh2d_mode=mode, rh2d_provider="field", profile=True)
        modules = {"yr.datasystem.hisparse": testing.load_test_sdk(),
                   "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: client)}
        with (patch.dict(sys.modules, modules), patch.object(client, "init", create=True),
              patch("hisparse_onload.bridge.resolve_device_read_provider", return_value=self.provider) as bind):
            store = open_store(config)
        self.assertEqual(store.rh2d_mode, mode)
        self.assertEqual(bind.call_count, int(mode == "required"))
        return store

    def assert_route(self, transfer, mode):
        counters = transfer.stats()
        path = "host" if mode == "staged" else "rh2d"
        pages = counters[f"read_{path}_pages"]
        self.assertGreater(pages, 0)
        self.assertEqual(counters["read_pages"], pages)
        self.assertEqual(len(self.provider.leases), 0 if mode == "staged" else pages)
        self.assertTrue(all(lease.released for lease in self.provider.leases))
        self.assertEqual(counters.get("read_rh2d_fallback_pages", 0), 0)
        return pages, counters["read_selected_bytes"]

    def test_vllm_import_indexer_and_sparse_rows(self):
        self.stack.enter_context(
            patch.object(sys, "path", [str(ROOT / "vllm"), *sys.path])
        )
        suite = self.load_framework_test(
            "vllm/tests/v1/kv_connector/unit/test_hisparse_external_source.py"
        )
        for mode in ("staged", "required"):
            with self.subTest(mode=mode), ExitStack() as step:
                case = suite["TestExternalSource"](
                    "test_cross_worker_prefix_indexer_and_sparse_decode"
                )
                step.callback(case.doCleanups)
                step.enter_context(
                    patch.object(
                        testing, "fixture_store",
                        lambda size, *, client: self.store(client, size, mode),
                    )
                )
                case.setUp()
                case.test_cross_worker_prefix_indexer_and_sparse_decode()
                self.assertEqual(self.assert_route(case.transfer, mode), (5, 80))

    def test_sglang_materializes_one_miss_then_none(self):
        suite = self.load_framework_test(
            "sglang/test/manual/mem_cache/test_hisparse_datasystem_cpu.py"
        )
        case_type = suite["TestHostOnload"]
        case_type.setUpClass()
        for mode in ("staged", "required"):
            with self.subTest(mode=mode), ExitStack() as step:
                case = case_type("test_same_step_only_materializes_recorded_misses")
                step.callback(case.doCleanups)
                case.setUp()
                c = case.c
                c.store = self.store(case.client, 128, mode)
                c.transfer = PageTransfer(c.store, profile=True)
                if mode == "staged":
                    case.test_same_step_only_materializes_recorded_misses()
                else:
                    # The staged regression asserts one host acquire.
                    req = case.req(0)
                    c.admit_request_into_staging(req)
                    case.addCleanup(c.release_request, req)
                    selected = torch.tensor([[1, 3]])
                    hot = torch.tensor([[9, 10]], dtype=torch.int32)
                    expected = c.kv_layers[0][selected[0]].clone()
                    c.kv_layers[0][9].copy_(expected[0])
                    c.kv_layers[0][10].fill_(255)

                    def plan(*args, record_plan):
                        self.assertTrue(record_plan)
                        if not torch.equal(c.kv_layers[0][10], expected[1]):
                            c._miss_count[0] = 1
                            c._miss_src[0, 0] = 3
                            c._miss_dst[0, 0] = 10
                        return hot

                    with (
                        patch.object(
                            suite["CPUKernel"], "_run_swap_in_kernel", side_effect=plan
                        ),
                        patch.object(
                            c.store,
                            "acquire_read",
                            side_effect=AssertionError("receiver staged a page"),
                        ),
                    ):
                        for _ in range(2):
                            result = c.swap_in_selected_pages(
                                torch.tensor([0]), torch.tensor([5]), selected, 0
                            )
                            torch.testing.assert_close(
                                c.kv_layers[0][result[0].long()], expected
                            )
                            self.assertEqual(len(self.provider.leases), 1)
                self.assertEqual(self.assert_route(c.transfer, mode), (1, 3))

    def test_sglang_hicache_whole_pages_stay_on_host_with_shared_required_config(self):
        suite = self.load_framework_test("sglang/test/manual/mem_cache/test_hisparse_datasystem_cpu.py")
        sdk, _, cache, storage = suite["cpu_modules"]()
        client = testing.NativeKVFixture()
        modules = {"yr.datasystem.hisparse": sdk,
                   "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: client)}
        settings = dict(local=dict(host="reader.test", port=1001), namespace="hicache", window_bytes=256,
                        rh2d_mode="required", rh2d_provider="not-installed")
        config = cache.HiCacheStorageConfig(0, 1, 0, 1, 0, 1, True, False, True, "test",
                                           extra_config={"datasystem": settings, "compatibility_id": "m1"})
        with (patch.dict(sys.modules, modules), patch.object(client, "init", create=True),
              patch("hisparse_onload.providers.entry_points", return_value=[]) as entries):
            plugin = storage.DataSystemStorage(config)
            entries.assert_not_called()
            with self.assertRaisesRegex(RuntimeError, "found 0"):
                open_store(settings)
        page = torch.arange(16, dtype=torch.uint8)
        self.assertTrue(plugin.set("prefix", page))
        self.assertTrue(torch.equal(plugin.get("prefix"), page))
        self.assertEqual(plugin.store.rh2d_mode, "staged")


if __name__ == "__main__":
    unittest.main()
