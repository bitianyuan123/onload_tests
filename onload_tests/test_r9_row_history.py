from unittest import TestCase
from unittest.mock import patch

from . import r9_row_history as history


class R4RowHistoryTests(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.trace = history.replay()

    def test_prefill_subset(self):
        counts = self.trace.summary()
        self.assertEqual(counts["prefill_rows"] + counts["excluded_decode_misses"], counts["hbm_misses"])
        self.assertEqual((counts["prefill_rows"], counts["distinct_rows"], counts["reused_rows"]),
                         (51205, 11700, 4990))
        for i, items in enumerate(self.trace.batches):
            for (rid, layer, page), offsets in items.items():
                self.assertEqual(rid // history.BATCH_SIZE, i // history.BATCHES_PER_WAVE)
                self.assertEqual(layer, i % history.SPEC.layers)
                self.assertLess(page * history.PAGE_ROWS, history.SPEC.context_rows)
                self.assertEqual(len(set(offsets)), len(offsets))

    def test_model_compares_payload_and_full_hits(self):
        page = history.model(self.trace, "page", 256, 2)
        row = history.model(self.trace, "row", 256, 1)
        self.assertEqual((page["hit_rows"], page["full_hit_batches"], page["cold_bytes"]), (41193, 78, 35295232))
        self.assertEqual((row["hit_rows"], row["full_hit_batches"], row["cold_bytes"]), (39379, 103, 3027456))
        self.assertEqual(page["exact_bypass_cold_bytes"], 15592448)
        self.assertEqual(row["cold_bytes"], row["cold_demand_bytes"])
        self.assertEqual(page["demand_rows"], row["demand_rows"])
        self.assertEqual(page["nonempty_batches"], row["nonempty_batches"])

    def test_reject_unmatched_replay_and_unusable_budget(self):
        with patch.object(history, "run_replay", return_value={"trace_id": history.TRACE_ID, "batch_schedule_id": ""}):
            with self.assertRaisesRegex(ValueError, "fingerprint"):
                history.replay()
        with self.assertRaisesRegex(ValueError, "budget"):
            history.model(self.trace, "page", 3, 2)
