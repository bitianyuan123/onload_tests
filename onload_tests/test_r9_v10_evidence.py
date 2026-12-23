import json
import unittest

from onload_tests import r9_v10_evidence as report


def transcript(edit=lambda group, row: None):
    yield "=== ./scripts/ignore.sh ==="
    yield "exit 1"
    for group in report.SCREEN + report.FINALS:
        final = group in report.FINALS
        after = group == "reserve-after"
        diag = group in ("diag-fused", "prof-live")
        yield f"=== ./env/{group}-rows.jsonl ===\r\n"
        for i in range(5 if final else 1, 0, -1):
            for arm in report.ARMS:
                m = dict.fromkeys(report.METRICS + report.COUNTERS, 1)
                m.update(tokens_per_s=i * (2 if after else 1), decode_active_s=2,
                         selected_bytes=(26962944 if final else 5375744) if arm != "hbm" else 0,
                         samples=4800 if final else 960, steady_itl_samples=4760 if final else 952,
                         steady_batch_samples=1190 if final else 238, row_requests=4, row_hits=2,
                         row_batches=2, row_full_hit_batches=1, row_overlap_batches=1, row_fill_bytes=32)
                m.update(pull_selected_bytes=m["selected_bytes"], pull_total_wire_bytes=m["selected_bytes"])
                for k in report.STAGES + report.QUEUE:
                    m[k + "_ns"] = 1_000_000_000
                for prefix in ("pull_staged_", "pull_gpu_"):
                    for k in ("wrs", "posts", "sges", "inferred_cqes", "transfer_ns"):
                        m[prefix + k] = 1
                if not final:
                    for k in report.METRICS:
                        if "99" in k:
                            del m[k]
                reasons = ["unstable_trials"] if final else [
                    "insufficient_repeats", "insufficient_distinct_batch_intervals",
                    "insufficient_steady_layers", "insufficient_steady_itls", "screening_only"]
                if diag:
                    reasons.append("diagnostic_only")
                row = dict(status="EXPLORATORY_ONLY", exclusions=reasons, phase=f"r{i}", arm=arm,
                           case="origin" if final else "screen", metrics=m, diagnostic=diag,
                           tail=dict(arm=arm, seed=4807 if final else 917, batch_size=4, page_rows=16,
                                     diagnostic=diag, intervals=dict(samples=m["steady_batch_samples"], p99_ms=1)),
                           env=dict(HISPARSE_NATIVE_READ=int(after), HISPARSE_MISS_QUEUE_WIDTH=8 if after else 0,
                                    HISPARSE_PULL_JOIN=int(after), private_field="do-not-export"))
                edit(group, row)
                yield json.dumps(row)


class TestV10Evidence(unittest.TestCase):
    def test_round_order_units_and_redaction(self):
        result = report.audit(transcript())
        self.assertEqual(result["rows"], 152)
        self.assertEqual(result["exclusions"]["unstable_trials"], 80)
        host = result["runs"]["reserve-after"]["pull-host"]
        self.assertEqual(host["mean_seconds"]["delta_wait"], 1)
        self.assertEqual(host["wait_pct"], 50)
        self.assertEqual(result["paired"]["pull-gpu"]["tokens_per_s"]["changes_pct"], [100] * 5)
        self.assertNotIn("do-not-export", json.dumps(result))

    def test_outlier_is_retained(self):
        stats = report.paired([10] * 5, [9, 9, 9, 9, 20])
        self.assertGreater(stats["change_pct"], 0)
        self.assertLess(stats["bootstrap_pct"][0], 0)
        self.assertGreater(stats["bootstrap_pct"][1], 0)
        self.assertAlmostEqual(stats["leave_one_out_pct"][-1], -10)
        with self.assertRaises(ValueError):
            report.paired([10] * 4, [10] * 4)

    def test_missing_and_duplicate_rows(self):
        lines = list(transcript())
        for invalid in (lines[:-1], lines + lines[-1:], lines + lines[2:3]):
            with self.assertRaises(ValueError):
                report.parse(invalid)

    def test_bad_comparisons_fail_closed(self):
        for change in (lambda r: r.update(exclusions=[]), lambda r: r["tail"].update(seed=0),
                       lambda r: r["metrics"].update(pull_total_wire_bytes=0),
                       lambda r: r["metrics"].update(tokens_per_s=float("nan")),
                       lambda r: r["env"].update(HISPARSE_NATIVE_READ=0)):
            def edit(group, row):
                if group == "reserve-after" and row["arm"] == "pull-gpu":
                    change(row)

            with self.assertRaises(ValueError):
                report.parse(transcript(edit))
