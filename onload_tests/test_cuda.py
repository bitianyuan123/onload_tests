import os
import unittest
from unittest.mock import patch

import numpy as np
import torch

from hisparse_onload import RowLayout, Segment, gather_rows, write_blocks


@unittest.skipUnless(torch.cuda.is_available(), "needs a CUDA device")
class TestDeviceTransfer(unittest.TestCase):
    def test_c4_mapped_and_staging_match_host_reference(self):
        layout = RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8)))
        rows = [(0, 64), (64, 0), (63, 63), (65, 7), (63, 63)]
        size = 2 * layout.page_bytes
        cpu = np.random.default_rng(9).integers(0, 256, size, dtype=np.uint8)
        expected = np.full(size, 199, dtype=np.uint8)
        gather_rows(cpu, expected, layout, layout, rows).wait()
        stream = torch.cuda.Stream()
        for mapped in (False, True):
            with (
                self.subTest(mapped=mapped),
                torch.cuda.stream(stream),
                patch.dict(os.environ, HISPARSE_STAGING_BYTES="255"),
            ):
                dst = torch.full((size,), 199, dtype=torch.uint8, device="cuda")
                done = gather_rows(
                    cpu, dst, layout, layout, rows, mapped=mapped, stream=stream
                )
                done.wait()
                done.wait()
                if mapped and os.getenv("HISPARSE_TEST_REQUIRE_MAPPED") == "1":
                    self.assertEqual(done.path, "mapped")
                np.testing.assert_array_equal(dst.cpu().numpy(), expected)
                out = np.full(size, 199, dtype=np.uint8)
                reference = out.copy()
                write_blocks(expected, reference, layout, layout, rows).wait()
                saved = write_blocks(
                    dst, out, layout, layout, rows, mapped=mapped, stream=stream
                )
                saved.wait()
                if mapped and os.getenv("HISPARSE_TEST_REQUIRE_MAPPED") == "1":
                    self.assertEqual(saved.path, "mapped")
                np.testing.assert_array_equal(out, reference)

    def test_producer_dependency_and_independent_destination_stride(self):
        producer, copy = torch.cuda.Stream(), torch.cuda.Stream()
        layout = RowLayout.linear(2, 7, 32)
        dense = RowLayout.linear(2, 7)
        with torch.cuda.stream(producer):
            raw = torch.arange(128, dtype=torch.uint8, device="cuda")
        copy.wait_stream(producer)
        out = bytearray(14)
        write_blocks(raw[3:], out, layout, dense, [(3, 0), (0, 1)], stream=copy).wait()
        self.assertEqual(out, bytes(range(42, 49)) + bytes(range(3, 10)))


if __name__ == "__main__":
    unittest.main()
