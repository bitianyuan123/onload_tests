import unittest
from bw24_flight import analyze


def batch(i):
    tag = f"batch={i} rail=0 jetty=3 wrs=16 posts=2 window_ns=100 cqe_lo_wr_ns=400 cqe_hi_wr_ns=800"
    return [f"[URMA_NATIVE_READ_ROUTES] batch={i} wrs=16 posts=2",
            f"[URMA_NATIVE_READ_QUEUE] {tag} pipeline=1",
            f"[URMA_NATIVE_READ_FLIGHT] {tag} ring=1 peak_lo_wr=8 peak_hi_wr=16 empty_lo_ns=20 empty_hi_ns=50"]


class Flight(unittest.TestCase):
    def test_unordered(self):
        r = analyze(reversed(batch(0) + batch(1)), batches=1, warmup=1, ring=1, expected=dict(posts=2, wrs=16))
        self.assertEqual(r["queues"][0]["mean_lo_wr"], 4)
        self.assertEqual(r["queues"][0]["empty_hi_fraction"], .5)

    def test_incomplete(self):
        x = batch(0)
        for bad in (x[1:], x[:-1], x+x, batch(1), x + ["[URMA_NATIVE_READ_FLIGHT_INCOMPLETE] batch=0"]):
            with self.assertRaises(ValueError):
                analyze(bad, batches=1, warmup=0)

    def test_inconsistent(self):
        for a, b in (("peak_lo_wr=8", "peak_lo_wr=1"), ("empty_lo_ns=20", "empty_lo_ns=70"),
                     ("ring=1", "ring=0"), ("wrs=16", "wrs=15")):
            x = batch(0)
            x[-1] = x[-1].replace(a, b)
            with self.assertRaises(ValueError):
                analyze(x, batches=1, warmup=0, ring=1)
        with self.assertRaises(ValueError):
            analyze(batch(0), batches=1, warmup=0, expected=dict(wrs=16, posts=1))
