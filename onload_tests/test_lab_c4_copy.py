import io
import json
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import numpy as np
import torch

from . import lab_c4_copy as copy


class C4CopyTest(unittest.TestCase):
    def test_no_cuda_blocks_without_cpu_substitution(self):
        out = io.StringIO()
        with patch.object(torch.cuda, "is_available", return_value=False), patch("sys.stdout", out):
            code = copy.main(["--lab-root", ".", "--vllm-root", ".", "--device", "cuda"])
        self.assertEqual(code, 77)
        self.assertEqual(json.loads(out.getvalue())["status"], "BLOCKED")

    def test_zero_event_interval_is_not_a_speedup(self):
        def times(x):
            return dict(wall_ns=dict(p50=x, p95=2*x, p99=3*x),
                        stream_envelope_ns=dict(p50=0, p95=x, p99=x))
        ratio = copy._ratios(dict(lab_bound_copy=times(2), mapped=times(3)))["mapped"]
        self.assertIsNone(ratio["stream_envelope_ns"]["p50"])
        self.assertEqual(ratio["wall_ns"]["p99"], 1.5)

    def test_corrupted_guard_scale_and_padding_fail(self):
        expected = np.full(copy._HOT + 2 * copy._GUARD, copy._FILL, dtype=np.uint8)
        for off in (0, -1, copy._GUARD, copy._GUARD + 36864, copy._GUARD + 37439):
            actual = expected.copy()
            actual[off] ^= 1
            with self.assertRaises(copy.ProbeError):
                copy._check(actual, expected)

    def test_prebound_still_copies_both_device_inputs(self):
        src = torch.arange(8, dtype=torch.uint8)
        dst = torch.zeros_like(src)
        spans = np.array([[1, 2, 3]], dtype=np.int64)
        plan = SimpleNamespace(scatter=spans, payload=len(src))
        stream = SimpleNamespace(cuda_stream=7)
        for mapped in (True, False):
            host = torch.zeros((2, 3), dtype=torch.int64)
            consumer = SimpleNamespace(mapped=mapped, host=host.numpy(), plan=host,
                                       device_plan=torch.zeros_like(host), payload=torch.zeros_like(src),
                                       submit=lambda *args: "submitted")
            payload, descriptors = (src, host) if mapped else (consumer.payload, consumer.device_plan)

            def kernel(data, out, desc, count, stream):
                self.assertEqual((data, out, desc, count, stream),
                                 (payload.data_ptr(), dst.data_ptr(), descriptors.data_ptr(), 1, 7))
                self.assertTrue(torch.equal(src, payload))
                np.testing.assert_array_equal(descriptors[:1].numpy(), spans)
                return 0

            consumer.kernel = kernel
            call, raw = copy._compact_calls(consumer, src, dst, plan, stream)
            self.assertEqual(call(), "submitted")
            raw()

    @unittest.skipUnless(os.getenv("HISPARSE_LAB_ROOT") and os.getenv("HISPARSE_VLLM_ROOT"), "requires Lab sources")
    def test_both_captured_snapshot_and_cold_hs083(self):
        result = copy.run(Path(os.environ["HISPARSE_LAB_ROOT"]), Path(os.environ["HISPARSE_VLLM_ROOT"]))
        self.assertEqual((result["status"], result["iterations"]), ("PREPARED", 0))
        cases = result["cases"]
        self.assertEqual([(row["initial"], row["step"], row["ordinary_misses"], row["pages"],
                           row["prebuilt_payload_bytes"]) for row in cases],
                         [("captured", 1, 475, 24, 277400), ("captured", 2, 108, 28, 63072),
                          ("cold", 1, 511, 30, 298424), ("cold", 2, 108, 28, 63072)])
        self.assertEqual(cases[1]["payload_sha256"], cases[3]["payload_sha256"])
        self.assertNotEqual(cases[1]["pairs_sha256"], cases[3]["pairs_sha256"])
        self.assertTrue(all("arms" not in row for row in cases))
