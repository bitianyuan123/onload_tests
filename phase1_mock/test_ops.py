import unittest

from phase1_mock.ops import Completion, gather_rows, write_blocks


class OperatorTests(unittest.TestCase):
    def test_delayed_full_object_write(self):
        target = bytearray.fromhex("ee ee ee ee")
        fence = write_blocks(memoryview(target), bytes.fromhex("10 11 12 13"))
        self.assertFalse(fence.done)
        with self.assertRaises(RuntimeError):
            fence.result()
        self.assertEqual(target, bytes.fromhex("ee ee ee ee"))
        fence.complete()
        self.assertTrue(fence.done)
        self.assertEqual(target, bytes.fromhex("10 11 12 13"))
        target[0] = 0xAB
        fence.complete()
        self.assertEqual(target[0], 0xAB)

    def test_commit_receives_only_successful_full_write(self):
        target = bytearray(b"zz")
        for binding, source in [(memoryview(target), b"x"), (memoryview(b"zz"), b"xy")]:
            with self.subTest(source=source):
                fence = write_blocks(binding, source)
                with self.assertRaises(ValueError):
                    fence.complete()
                self.assertTrue(fence.done)
                with self.assertRaises(ValueError):
                    fence.result()
                self.assertEqual(target, b"zz")

    def test_padded_rows_and_repeated_selection(self):
        page = memoryview(bytes.fromhex("10 11 99 12 13 99"))
        hot = bytearray([0xEE] * 12)
        plan = [(1, 2), (0, 0), (1, 2)]
        fence = gather_rows(page, hot, plan, 2, src_stride=3, dst_stride=4)
        plan.clear()
        self.assertEqual(hot, bytes([0xEE] * 12))
        fence.complete()
        self.assertEqual(hot, bytes.fromhex("10 11 ee ee ee ee ee ee 12 13 ee ee"))

    def test_invalid_plan_never_writes_first_valid_row(self):
        page = memoryview(b"abcd")
        for pair in [(-1, 0), (0, -1), (2, 1), (1, 2), (1, 0)]:
            with self.subTest(pair=pair):
                hot = bytearray(b"zzzz")
                fence = gather_rows(page, hot, [(0, 0), pair], 2)
                with self.assertRaises(ValueError):
                    fence.complete()
                self.assertEqual(hot, b"zzzz")

    def test_empty_plan_and_invalid_strides(self):
        hot = bytearray(b"zz")
        gather_rows(memoryview(b""), hot, [], 2).complete()
        for width, stride in [(0, 0), (2, 1)]:
            with self.subTest(width=width, stride=stride), self.assertRaises(ValueError):
                gather_rows(memoryview(b"ab"), hot, [(0, 0)], width, dst_stride=stride).complete()
        self.assertEqual(hot, b"zz")

    def test_failed_completion_runs_only_once(self):
        calls = []

        def fail():
            calls.append(1)
            raise OSError("injected transfer failure")

        fence = Completion(fail)
        for drive in [fence.complete, fence.complete, fence.result]:
            with self.assertRaisesRegex(OSError, "injected"):
                drive()
        self.assertTrue(fence.done)
        self.assertEqual(calls, [1])


if __name__ == "__main__":
    unittest.main()
