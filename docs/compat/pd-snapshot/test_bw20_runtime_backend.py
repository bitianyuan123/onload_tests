import unittest

import numpy as np

from bw20_runtime_backend import Runtime, _indices, _shape, history


class RuntimeGeometry(unittest.TestCase):
    def test_row_tags_identify_request_and_logical_position(self):
        a = history(255, 131070, 4, 656)
        self.assertEqual((a.dtype, a.shape), (np.uint8, (4, 656)))
        self.assertTrue(np.array_equal(a[1:3], history(255, 131071, 2, 656)))
        self.assertFalse(np.array_equal(a, history(254, 131070, 4, 656)))
        expected = ((((255 << 22) | 131071) * 1664525 + 1013904223) ^ (163 * 2654435761)) & 0xFFFFFFFF
        self.assertEqual(int(a.view(np.uint32)[1, -1]), expected)

    def test_large_layout_and_invalid_worker_inputs(self):
        self.assertEqual(_shape("mixed", 256, 131072, 4096, 8192, 128, 656, 64, 0), 2050)
        with self.assertRaises(ValueError):
            _shape("hbm", 1, 16384, 512, 511, 128, 656, 64, 0)
        with self.assertRaises(ValueError):
            _shape("hbm", 1, 16384, 512, 512, 128, 584, 64, 0)
        with self.assertRaisesRegex(ValueError, "source"):
            Runtime(mode="remote", batch=16, context=16384, topk=512, hot_rows=512, steps=128)

    def test_index_replay_rejects_padding_duplicates_and_future_rows(self):
        valid = _indices([[0, 7], [7, 3]], 2, 2, 7)
        self.assertEqual(valid.dtype, np.int32)
        for bad in ([[2, 3], [4, 4]], [[2, 3], [4, -1]], [[0, 5], [8, 6]], [[0.0, 4.0], [1.0, 6.0]]):
            with self.assertRaises(ValueError):
                _indices(bad, 2, 2, 7)


if __name__ == "__main__":
    unittest.main()
