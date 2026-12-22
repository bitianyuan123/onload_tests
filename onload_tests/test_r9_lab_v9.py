from itertools import product
import unittest

from onload_tests.r9_lab_v9 import _anchors, _history, _paired, _rounds, _table, _tail, _weights


class V9EvidenceTest(unittest.TestCase):
    def test_folded_and_compact_columns(self):
        text = "=== ./rounds.csv ===\ngroup,group,arm\nmixed,mixed,issuer\n"
        self.assertEqual(_table(text, "rounds"), [{"group": "mixed", "arm": "issuer"}])
        with self.assertRaises(ValueError):
            _table(text.replace("mixed,mixed", "mixed,mixed-fence"), "rounds")
        header = ",".join(f"f{i}" for i in range(36))
        transport = (f"=== ./transport.csv ===\n{header}\n"
                     + "g,a,miss_queue," + ",".join(map(str, range(3, 15))) + "\n"
                     + "g,a,direct_setup," + ",".join(map(str, range(15, 36))) + ",,,\n")
        queue, setup = _table(transport, "transport")
        self.assertEqual((queue["f14"], queue["f15"], setup["f14"], setup["f15"], setup["f35"]),
                         ("14", "", "", "15", "35"))
        with self.assertRaises(ValueError):
            _table(transport.replace("35,,,", "35,,," + "36"), "transport")

    def test_history_exclusive_totals(self):
        row = dict(write_ns=10000000, commit_ns=8000000, metadata_ns=2000000, owner_ns=4000000,
                   base_read_ns=0, bind_ns=200000, drain_ns=300000, checksum_ns=500000,
                   data_set_ns=1200000, confirm_ns=2500000, intent_set_ns=600000, intent_verify_ns=500000)
        parts = _history(row)
        self.assertAlmostEqual(sum(parts.values()), 10.0)
        self.assertEqual(parts["owner_other"], 0.3)
        with self.assertRaises(ValueError):
            _history({**row, "confirm_ns": 4000000})

    def test_accounting_and_ack(self):
        rows = [dict(group="test", arm="tail", round=str(i), steps_sha256=f"{i:064x}",
                     first_wall_ns="10", first_inc_ns="0", sum_active_wall_ns="50",
                     sum_active_inc_ns="23", drain_ns="7", critical_ns="90", sequence_ns="100",
                     n_active="127", timing="end_sync", tail_mode="private", seal_every="4",
                     commits="8", tail_commits="8", receipt="False", ack_rows="32")
                for i in range(8)]
        self.assertEqual(_rounds(rows)["test", "tail"], rows)
        for changed in ({"ack_rows": "31"}, {"commits": "32"}, {"critical_ns": "83"},
                        {"steps_sha256": rows[1]["steps_sha256"]}, {"timing": "fenced"}):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                _rounds([{**rows[0], **changed}, *rows[1:]])

    def test_bootstrap_matches_exhaustive_draws_from_full_samples(self):
        size = 4
        k = size * 127 // 100 + 1
        arms = [[[v * 200 + w * 11 for v in range(127)] for w in offsets]
                for offsets in ((40, 29, 4, 18), (36, 23, 33, 1))]
        compact = [_tail([{"n_active": "127", "top": " ".join(
            f"{127 - i}:{v}" for i, v in enumerate(sorted(run, reverse=True)[:k]))}
                          for run in arm], "top") for arm in arms]

        def delta(draw):
            a, b = [sorted((v for i in draw for v in arm[i]), reverse=True)[k - 1] for arm in arms]
            return (b - a) / 1000

        values = sorted(delta(draw) for draw in product(range(size), repeat=size))
        self.assertEqual(sum(ways for _, ways in _weights(size)), len(values))
        self.assertEqual(_paired(*compact, size),
                         dict(delta_p99_us=delta(range(size)), exact_round_ci95_us=[values[6], values[-7]]))
        with self.assertRaises(ValueError):
            _tail([{"n_active": "127", "top": "1:9 1:8"}], "top")

    def test_initial_report_checks_group_and_arm(self):
        main = ["native-graph", "hbm", "local-overlap", "pool-read-overlap"]
        pool = ["pool-read-overlap-" + k for k in ("base-receipt", "async", "async-receipt", "checkpoints", "private")]
        original = "## 1 main（summary）\n" + "".join(f"|{arm}|0|1.23|4.56|a|\n" for arm in main)
        original += "## 2 write-pool（summary）\n" + "".join(f"|{arm}|9.87|b|\n" for arm in pool)
        summary = {"main": {arm: dict(wall_p99_us=1.231, with_write_p99_us=4.562) for arm in main},
                   "write-pool": {arm: dict(with_write_p99_us=9.869) for arm in pool}}
        self.assertEqual(_anchors(original, summary), 13)
        with self.assertRaises(ValueError):
            _anchors(original.replace("9.87", "9.86", 1), summary)


if __name__ == "__main__":
    unittest.main()
