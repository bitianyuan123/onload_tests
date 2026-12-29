import unittest

from bw19_optical import abba, four_flow_summaries, hits, measurements, ports, stage_656


class OpticalAudit(unittest.TestCase):
    def test_drop_whole_incomplete_block(self):
        rates = {i: x for i, x in enumerate([15, 40, 41, 15, None, 1, 1, 1], 1)}
        result = abba(rates, 1)
        self.assertEqual((result["A"], result["B"], result["delta_pct"]), (15, 40.5, [170]))
        self.assertEqual(result["failed"], [5])
        rates[1] = None
        self.assertIsNone(abba(rates, 1)["B"])

    def test_656_credit_and_trial_labels(self):
        rows, outcomes = [], {}
        for block in range(201701, 202202, 100):
            for j, treatment in enumerate([False, True, True, False]*2):
                i = block+j
                if i == 201805:
                    outcomes[i] = None
                    continue
                rate = 40 if treatment else 15
                rows.append(dict(trial=i, steps="65536", rows_per_ctx="4096", issuers_per_ctx="4",
                                 sq_per_ctx="8", W_per_ctx="2048", GBps=rate,
                                 notify="ordered-each" if treatment else "plain"))
                if i < 202201:
                    outcomes[i] = rate
        result = stage_656(rows, outcomes)[1]
        self.assertEqual(result["A_config"]["credit_per_sq"], 256)
        self.assertEqual(result["B_config"]["notify"], "ordered-each")
        self.assertEqual((result["complete"], result["failed"]), (1, [201805]))
        rows[9]["notify"] = "plain"
        with self.assertRaises(ValueError):
            stage_656(rows, outcomes)

    def test_ignore_ambiguous_zeros_and_partial_windows(self):
        def reading(i, v):
            values = {"ummu_pmcg_0/tbu_tlb_cache_hit_rate/":
                      dict(run_ns=1, running_pct=100, raw=v, hit_pct=v or None, zero_ambiguous=not v)}
            return dict(begin=[i], end=[i+2], values=values)
        doc = dict(workload={}, pmu=dict(samples=[reading(0, 23), reading(2, 0), reading(4, 99)]))
        self.assertEqual(hits(doc, 0), dict(total=3, nonzero=2, median_nonzero=61, local_window_nonzero_pct=None))
        doc["workload"]["windows"] = [dict(begin=[1], end=[6])]
        self.assertEqual(hits(doc, 0)["local_window_nonzero_pct"], [99])
        doc["pmu"]["samples"] = [reading(2, 0)]
        self.assertIsNone(hits(doc, 0)["median_nonzero"])

    def test_four_flow_wall(self):
        ids = [*range(201400, 201408), *range(201601, 201609), 202304, 202305, 202306]
        lines = [(n, f"T{i} u0,u1,u2,u3 size=584 rows=512 q=2 t=2 W=1024 steps=65536 notify=plain "
                  "| GB/s=110.27 wall_ms=2843 all_active=0.99 per_flow=[27.7, 27.6, 27.8, 27.8]")
                 for n, i in enumerate(ids)]
        self.assertEqual(len(four_flow_summaries(lines)), 19)
        lines[0] = (0, lines[0][1].replace("2843", "3000"))
        with self.assertRaises(ValueError):
            four_flow_summaries(lines)

    def test_parse_namespaces_and_validate_port_shape(self):
        text = "T42 single rc 0 GB/s 42 A[p4=0x3 p5=0x2 ] B[p4=0x1 p5=0x2 ]"
        self.assertEqual(ports([(1, text)], False)[42]["A"], [3, 2])
        with self.assertRaises(ValueError):
            ports([(1, text)], True)
        with self.assertRaises(ValueError):
            ports([(1, text), (2, text)], False)
        self.assertEqual(measurements([(1, "T42 A rc 1 RAW: discarded")]), {42: None})


if __name__ == "__main__":
    unittest.main()
