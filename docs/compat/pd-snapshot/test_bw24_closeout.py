import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import bw24_closeout as report


class Closeout(unittest.TestCase):
    def test_partial(self):
        with TemporaryDirectory() as tmp:
            result = report.closeout(Path(tmp))
        self.assertEqual(result["status"], "gap")
        self.assertEqual(len(result["missing"]), 8)
        self.assertEqual(result["results"]["probe"]["validated"], 0)

    def test_compare_inputs(self):
        doc = dict(builds={"rev": 12}, settings={"SQ_RING": 1, "rails": 1}, trace="abc", shape={"batch": 256})
        expected = report.signature(doc, "SQ_RING")
        doc["settings"]["SQ_RING"] = 0
        self.assertEqual(report.signature(doc, "SQ_RING"), expected)
        doc["settings"]["rails"] = 2
        self.assertNotEqual(report.signature(doc, "SQ_RING"), expected)

    def test_negative_performance_is_complete(self):
        with TemporaryDirectory() as tmp, patch.object(report, "replay", return_value={}), \
                patch.object(report.gate, "probe", return_value=dict(status="pass")), \
                patch.object(report, "flight", return_value=dict(signature="f")), \
                patch.object(report, "capture", return_value=dict(signature="a")) as capture, \
                patch.object(report, "pair", return_value=dict(retain={"256": False})):
            root = Path(tmp)
            self.assertEqual(report.closeout(root)["status"], "pass")
            capture.side_effect = [dict(signature="a"), dict(signature="b")]
            self.assertEqual(report.closeout(root)["missing"], ["sys unmatched"])

    def test_decision_cannot_be_edited(self):
        with TemporaryDirectory() as tmp, patch.object(report.gate, "sdk", return_value={"retain_all": False}):
            path = Path(tmp) / "final-131072"
            path.mkdir()
            (path / "decision.json").write_text(json.dumps(dict(profiles=["base", "native"], retain_all=True)))
            with self.assertRaisesRegex(RuntimeError, "decision differs"):
                report.pair(path.parent, 131072)
