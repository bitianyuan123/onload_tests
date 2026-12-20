from hashlib import sha256
import json
from pathlib import Path
import unittest

from . import lab_archive02 as archive


def _case():
    one = dict(archive._FIXED, direct_completion_batches=12, direct_post_calls=12, direct_poll_calls=12,
               read_ns=90, read_direct_plan_ns=20, read_direct_visible_ns=40, direct_transfer_ns=30,
               direct_lookup_ns=10, direct_post_ns=3, direct_poll_ns=2, read_direct_descriptors_ns=1,
               gather_submit_ns=10, gather_drain_release_ns=5)
    times = dict(wall_ns=140, onload_ns=100, attention_and_drain_ns=25, plan_export_ns=10,
                 resolve_submit_ns=5, incremental_write_ns=0, thread_cpu_ns=130)
    digest = sha256(b"test").hexdigest()
    n = archive._N
    rows = [dict(times, metrics=one.copy(), step=2, ordinal=i, warmup=i < archive._WARM, misses=108,
                 newest=0, pages=28, write_begin_ns=i*200, start_ns=i*200+1, end_ns=i*200+141,
                 output_sha256=digest) for i in range(n + archive._WARM)]
    s = dict(totals={k: v*n for k, v in one.items()},
             direct_final={k: v*len(rows) for k, v in one.items() if k.startswith("direct_")},
             timings={k: dict(samples=n, p50=v, p95=v, p99=v, mean=v) for k, v in times.items()},
             output_sha256=sha256((digest*n).encode()).hexdigest())
    return rows, s


class Archive02Test(unittest.TestCase):
    def test_ledger_and_residuals(self):
        rows, s = _case()
        active, end = archive._steps(rows, s, 0)
        self.assertEqual(len(active), 1024)
        self.assertEqual(end, rows[-1]["end_ns"])
        self.assertEqual(active[0]["onload_outside_read_ns"], 10)
        self.assertEqual(active[0]["transfer_other_ns"], 15)
        self.assertEqual(active[0]["read_other_ns"], 14)
        self.assertEqual(active[0]["visible_outside_transfer_ns"], 10)

    def test_fail_closed(self):
        rows, s = _case()
        for key, value in (("warmup", False), ("step", 1), ("ordinal", 1), ("wall_ns", 0),
                           ("misses", 0), ("output_sha256", "other")):
            with self.assertRaises(ValueError):
                archive._steps([dict(rows[0], **{key: value})] + rows[1:], s, 0)
        for key, value in (("direct_cqe_count", 183), ("direct_control_calls", 1),
                           ("direct_poll_calls", 10), ("direct_lookup_ns", 31), ("read_ns", 200)):
            with self.assertRaises(ValueError):
                archive._counters(dict(rows[0]["metrics"], **{key: value}), 1)
                archive._stages(dict(rows[0], metrics=dict(rows[0]["metrics"], **{key: value})))
        with self.assertRaisesRegex(ValueError, "step count"):
            archive._steps(rows[1:], s, 0)
        with self.assertRaisesRegex(ValueError, "process or step order"):
            archive._steps(rows, s, 10)
        s["timings"]["wall_ns"]["p99"] += 1
        with self.assertRaisesRegex(ValueError, "steps vs summary"):
            archive._steps(rows, s, 0)

    def test_precomputed_quantiles_are_not_pair_differences(self):
        a, b = ([dict(ns=k) for k in arm] for arm in ((100, 1, 5), (1, 2, 100)))
        measure = archive._compare(a, b)["ns"]
        self.assertEqual(measure["quantile_delta_ns"]["p50"], 3)
        self.assertEqual(measure["paired_step_delta_ns"]["p50"], -1)
        self.assertEqual(archive._linear([10, 12])["p50"], 11)
        self.assertEqual(archive._nearest([10, 12])["p50"], 10)

    def test_archive_summary(self):
        data = Path(__file__).resolve().parents[1] / "docs/compat/lab-archive02-stats.json"
        result = json.loads(data.read_text())
        self.assertEqual(len(result["evidence"]["source_sha256"]), 20)
        self.assertEqual(result["evidence"]["measured_per_arm"], 2048)
        self.assertEqual(result["final_linear_A_minus_B"]["onload_ns"]["A_ns"]["p50"], 444395)
        for arm in result["final_slowest_1pct_vs_rest"].values():
            for metric in arm.values():
                self.assertEqual(metric["slowest_steps"], 21)
                self.assertAlmostEqual(sum(metric["exclusive_mean_gap_ns"].values()), metric["mean_gap_ns"])
