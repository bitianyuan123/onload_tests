import unittest
from archive_rows import reduce_run
from profile_threads import report


class ArchiveTest(unittest.TestCase):
    def test_native_totals_and_chain_ceiling(self):
        run = dict(status="pass", compact_plan=True, chain=16, arm="indexed")
        counts = dict(compact_plan_batches=512, compact_plan_ranges=262144,
                      posts=16384, wrs=262144, completed=262144)
        metrics = dict(n=512, wall_ns={}, cpu_ns={}, release_ns={},
                       sdk=dict(total={}), native=dict(total=counts))
        row = dict(a=metrics, b=metrics, paired_b_minus_a_ns=dict(wall_ns={}))
        data = dict(axis="layout", runs=dict(a=run, b=run), by_shape={str(i): row for i in range(6)})
        records = list(reduce_run(data, "ab", True))
        self.assertEqual(records[0]["arms"]["b"]["native"]["total"]["compact_plan_batches"], 512)
        counts["posts"] = 4096
        with self.assertRaisesRegex(ValueError, "impossible chain"):
            list(reduce_run(data, "ab", True))
        counts["posts"] = 16384
        del counts["compact_plan_batches"]
        with self.assertRaisesRegex(ValueError, "missing compact"):
            list(reduce_run(data, "ab", True))

    def test_tid_reuse_and_exit(self):
        a = dict(comm="reader", cpu=1, runtime_ns=40, runqueue_ns=8)
        b = dict(a, cpu=2, runtime_ns=54, runqueue_ns=13)
        result = report({(1, 1): a, (2, 1): a}, {(1, 1): b, (2, 2): b}, 20)
        self.assertEqual((result["born"], result["exited"], result["matched"]), (1, 1, 1))
        self.assertEqual(result["threads"][0]["runqueue_ns"], 5)

    def test_sample_offset_and_unresolved_denominator(self):
        from profile_samples import summarize
        data = summarize(["cycles:u: 7fff1234 foo(int)+0x24 (/tmp/app)"] * 3 +
                         ["cycles:u: 77 [unknown] ([unknown])", "bad record"])
        self.assertEqual(data["events"], {"cycles:u": 4})
        self.assertEqual((data["malformed"], data["unresolved"]), (1, 1))
        hot = data["instructions"][0]
        self.assertEqual((hot["module"], hot["offset"], hot["fraction"]), ("app", "0x24", .75))
        self.assertNotIn("7fff", str(data))
        with self.assertRaises(ValueError):
            summarize([])

    def test_rejects_different_source_pages_before_amortization(self):
        runs = {k: dict(lifecycle=dict(input_sha256=k)) for k in ["a", "b"]}
        with self.assertRaisesRegex(ValueError, "mismatched source"):
            list(reduce_run(dict(runs=runs, by_shape=dict.fromkeys(range(6))), "ab", True))
