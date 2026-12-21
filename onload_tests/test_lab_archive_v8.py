import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from . import lab_archive_v8 as audit


class ArchiveV8Test(unittest.TestCase):
    def test_crlf_transcript_and_private_strings(self):
        body = "untrusted shell preamble\n" + "".join(f"=== ./{name} ===\n1,2\n\n" for name in audit._FILES)
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "input.log"
            path.write_bytes(body.replace("\n", "\r\n").encode())
            for name in audit._FILES:
                (root / name).write_text("1,2\n")
            self.assertEqual(audit.sections(path), audit.sections(root))
            for bad in (body + body, body.replace(audit._FILES[0], "other")):
                path.write_text(bad)
                with self.assertRaises(ValueError):
                    audit.sections(path)

    def test_rounds_are_paired(self):
        self.assertNotIn("ci95_us", audit._estimate([0, 1]))
        self.assertEqual(audit._estimate([-3] * 8), dict(delta_us=-3, faster=8, ci95_us=[-3, -3]))
        for bad in ("x,y\n1\n", "x,y\n1,2,3\n", "x,y\n1,2\n1,2\n"):
            with self.assertRaises(ValueError):
                audit._table(bad, 1)

    def test_cost_header_repair_and_pair_consistency(self):
        header = "baseline,candidate,metric_block,context,baseline_ns,candidate_ns,delta_ns,lo,hi,pairs,series"
        rows = [f"off,d256,active_pooled_p99,{key},timing=end_sync,12,10,-2,-3,4,8,"
                for key in ("onload", "wall", "with_write")]
        keys = [*audit._COST, *(f"other{i}" for i in range(58-len(audit._COST)))]
        for phase in ("active", "measured"):
            rows.extend(f"off,d256,{phase},{key},timing=end_sync,0,0,0,,,8,0;0;0;0;0;0;0;0" for key in keys)
        data = "\n".join([header, *rows])
        self.assertEqual(audit._cost(data)["active_pooled_p99"]["wall"]["reported_ci95_ns"], [-3, 4])
        for bad in (data.replace("12,10", "11,10"), data.replace("-3,4", "1,4"),
                    data.replace("8,0;0", "8,0;1"), data.replace("onload_ns,", "wall_ns,")):
            with self.assertRaises(ValueError):
                audit._cost(bad)

    def test_cpu_cohorts(self):
        requests = [[(i, i) for i in range(65)], [(0, 0), (64, 1)], [(0, 0)], []]
        small, large = (audit.coverage(requests, n) for n in (1, 2))
        self.assertEqual((small["cold"], small["mixed"], small["hot"], small["empty"]), (1, 1, 1, 1))
        self.assertEqual((large["cold"], large["mixed"], large["hot"], large["empty"]), (1, 0, 2, 1))
        self.assertEqual((small["cold_rows"], large["cold_rows"]), (66, 65))

    def test_evidence_scopes(self):
        data = (Path(__file__).resolve().parents[1] / "docs/compat/lab-archive-v8-stats.json").read_text()
        for marker in ("/root/", "@worker", '"tid"', "://", "DS_UB_DEV_NAME", "<id>"):
            self.assertNotIn(marker, data)
        s = json.loads(data)
        self.assertEqual(set(s["input_sha256"]), set(audit._FILES))
        self.assertEqual(s["rounds"]["csv_rows"], 490)
        base = s["rounds"]["groups"]["base"]["mean_of_round_metrics_us"]
        self.assertLess(base["hbm"]["onset_p99"], 1)
        self.assertGreater(base["hbm"]["wall_p99"], 300)
        self.assertEqual(s["row_cost"]["active_pooled_p99"]["onload"]["delta"], 30630)
        self.assertEqual(s["row_cost"]["active"]["direct_bytes"]["d256"], 103368)
        self.assertEqual(s["gc"]["gc-native"]["wall_gt_1ms"], 13)
        self.assertEqual(s["gc"]["gc-read"]["wall_verified_overlap"], 136)
        self.assertEqual(s["gc"]["gc-read"]["onload_slow_by_step_gc"], {"1": 1, "2": 2})
        self.assertEqual(s["diagnostics"]["sdk_probe_routes_verified"], 18)
