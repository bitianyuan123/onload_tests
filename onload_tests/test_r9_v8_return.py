import unittest

from onload_tests.r9_v8_return import compare, metrics, section


class ReturnTest(unittest.TestCase):
    line = ("read-full pull-gpu tok/s= 10 steady=20 p50=1 p95=4 sel=1024 sealed=256 "
            "prep=0.02s trans=0.01s wr/post=2 sge/wr=1.1")

    def test_read_only_sections(self):
        log = "=== ./tables/example ===\n" + self.line + "\n\n=== ./other ===\n" + self.line
        data = metrics(section(log, "example"))
        gpu = data["full", "pull-gpu"]
        self.assertEqual(gpu["prep"], 0.02)
        host = dict(gpu, p95=2, sealed=512)
        self.assertEqual(compare(host, gpu)["p95_ratio"], 2)
        self.assertEqual(compare(host, gpu)["sealed_bytes_delta"], -256)
        with self.assertRaises(ValueError):
            compare(dict(host, sel=2048), gpu)
        with self.assertRaises(ValueError):
            section(log + "\n" + log, "example")

    def test_reject_corrupt(self):
        for rows in ([self.line, self.line], [self.line.replace("20", "nan")],
                     [self.line.replace("256", "2048")], [self.line[:-12]]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                metrics(rows)


if __name__ == "__main__":
    unittest.main()
