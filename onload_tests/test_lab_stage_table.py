import unittest

import numpy as np

from . import lab_fair_timing as fair, lab_stage_table


class StageTableTests(unittest.TestCase):
    def test_queue_and_gc_tables_keep_step_and_lifecycle_units_separate(self):
        values = np.array([[42000, 82000, 100000]])
        base = dict.fromkeys(("wall_ns", "with_write_ns", "onload_ns", "pre_attention_ns",
                              "thread_cpu_ns", "gpu_service_cpu_ns"), values)
        base.update(gpu_hit_rows=np.array([[0, 10, 20]]), gpu_miss_rows=np.array([[20, 10, 0]]),
                    newest=np.array([[False, False, False]]))
        other = dict(base, wall_ns=values-4000, gpu_credit_bytes=np.array([[4, 4, 0]]),
                     gpu_copy_window_ns=np.array([[0, 7000, 0]]), gpu_exposed_wait_ns=np.array([[8100, 18000, 0]]),
                     direct_issuer_batches=np.array([[1, 1, 0]]), write_base_cache_hits=np.array([[0, 1, 0]]),
                     write_base_cache_ns=np.array([[0, 9000, 0]]), incremental_write_ns=np.array([[0, 123000, 0]]))
        meta = dict(tail_mode="commit", seal_every=0, queue=True, timing="end_sync", fused=True,
                    gc_policy="freeze", resources=dict(gc_frozen={"mean": 4}, peak_rss_kib={"maximum": 23}),
                    lifecycle_mean_ns=dict(sequence_wall_ns=9000000, process_cpu_ns=9800000,
                                           issuer_thread_ns=400000, gc_start_ns=30000, gc_end_ns=20000))
        cases = {}
        for name, arrays in (("baseline", base), ("candidate", other)):
            totals = fair._cohort(arrays, np.ones_like(values, dtype=bool))
            cases[name] = dict(meta, early=name=="candidate", active_steps=3, active_ns=totals["timings_ns"],
                               active_counts=totals["counts"], cold_steps={"count": 2},
                               gpu_cohorts=fair._gpu_cohorts(arrays), write_steps=fair._cohort(arrays, values == 82000))
        comparison = fair._compare(base, other, meta, meta, None)
        data = dict(workload="test", device="cuda", rounds=1, baseline="baseline", instrumented=False,
                    preattention_completion_boundary=False, p99_exploratory=True, cases=cases,
                    candidate_minus_baseline={"candidate": comparison}, native_gap={}, paired_sha256="", steps_sha256="")
        text = lab_stage_table.table(data)
        for snippet in ("|candidate|3|—|—|", "|candidate|True|2|8|", "|candidate|mixed|1|78.00|7.00|18.00|",
                        "|candidate|1|82.00|78.00|-4.00|探索|", "|candidate|9.000|9.800|freeze|0.030|0.020|4|23|",
                        "|candidate|1|1|—|9.00|—|123.00|123.00|"):
            self.assertIn(snippet, text)
        comparison["matched_mixed"] = dict(eligible=False, reason="different_row_counts")
        self.assertIn("冷热行数不符", lab_stage_table.table(data))


if __name__ == "__main__":
    unittest.main()
