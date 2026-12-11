"""Run the checked-out framework adapters with a CPU transport double."""

import os
import runpy
import sys
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

import torch

from hisparse_onload import PageTransfer, testing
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
        options = {} if mode == "staged" else {"rh2d_mode": mode}
        return testing.load_test_sdk().HiSparseStore(
            client, window, device_read_provider=self.provider, profile=True, **options
        )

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


if __name__ == "__main__":
    unittest.main()
