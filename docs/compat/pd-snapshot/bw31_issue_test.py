"""Small complete, incomplete and overlapping READ traces for the BW31 physical queue report."""

import unittest

from bw31_issue import analyze


def sample(i, start, finish, observed, returned, jetty=3):
    window = returned - start
    low, high = max(0, observed - finish), observed - start
    meta = f"batch={i} rail=0 jetty={jetty} wrs=1 posts=1 window_ns={window} cqe_lo_wr_ns={low} cqe_hi_wr_ns={high}"
    return [
        f"[URMA_NATIVE_READ_ROUTES] batch={i} posts=1 wrs=1",
        f"[URMA_NATIVE_READ_QUEUE] {meta} pipeline=0",
        f"[URMA_NATIVE_READ_FLIGHT] {meta} ring=0 peak_lo_wr={int(low > 0)} peak_hi_wr=1 "
        f"empty_lo_ns={window - high} empty_hi_ns={window - low}",
        f"[URMA_NATIVE_READ_CHAIN_EDGE] batch={i} seq=0 rail=0 jetty={jetty} shard=0 start={start} "
        f"finish={finish} returned={returned} wrs=1 groups={observed}/1,",
    ]


class QueueFlightTest(unittest.TestCase):
    def test_overlapping_reads_share_one_physical_queue(self):
        lines = sample(0, 2, 4, 8, 10) + sample(1, 10, 14, 26, 28) + sample(2, 15, 20, 30, 35)
        x = analyze(lines[::-1], warmup=1, batches=2, active_sqs=1, expected={"wrs": 2, "posts": 2})
        self.assertEqual(x["active_ns"], 25)
        self.assertEqual(x["peak_active_reads"], 2)
        self.assertEqual(x["all_sqs"]["peak_wr"], [2, 2])
        self.assertEqual(x["all_sqs"]["mean_wr"], [22 / 25, 31 / 25])
        self.assertAlmostEqual(x["all_sqs"]["empty_fraction"][0], 0.2)

    def test_cqe_before_post_return_and_inactive_time(self):
        lines = sample(0, 1, 4, 3, 5) + sample(1, 9, 10, 11, 13, jetty=5)
        x = analyze(lines, warmup=0, batches=2, active_sqs=2)
        self.assertEqual(x["active_ns"], 8)
        self.assertEqual(x["elapsed_ns"], 12)
        self.assertEqual(x["queues"][0]["mean_wr"], [0, 2 / 8])
        self.assertEqual(x["all_sqs"]["empty_fraction"], [0.5, 7 / 8])

    def test_rejects_partial_duplicate_or_unmatched_edges(self):
        lines = sample(0, 10, 14, 26, 28)
        for altered in (lines[:-1], lines + lines, lines[:-1] + [lines[-1].replace("26/", "27/")],
                        lines[:-1] + [lines[-1][:-1]], lines[:-1] + [lines[-1].replace("seq=0", "seq=1")]):
            with self.assertRaises(ValueError):
                analyze(altered, warmup=0, batches=1)


if __name__ == "__main__":
    unittest.main()
