import json
import unittest
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from bw20_runtime import cases
from bw21_compare import LEGS, audit, identity, settings


class CompareTests(unittest.TestCase):
    def test_settings_and_failed_reuse(self):
        for axis in ("stride", "slots", "plan"):
            a = fake_report(axis, "a1")
            b = fake_report(axis, "b1")
            self.assertEqual(identity(a, axis, "a1"), identity(b, axis, "b1"))
            with self.assertRaises(ValueError):
                identity(a, axis, "b2")
            b["settings"]["HISPARSE_VERIFY_MAPPED"] = "0"
            with self.assertRaises(ValueError):
                identity(b, axis, "b1")

    def test_reject_drift(self):
        with (
            TemporaryDirectory() as tmp,
            patch("bw21_compare.metrics", return_value={"native_route_batches_sum": 1}),
        ):
            root = Path(tmp)
            for i, leg in enumerate(LEGS):
                child = root / ("rt-" + leg)
                child.mkdir()
                for case in cases("smoke"):
                    doc = fake_report("plan", leg)
                    doc.update(group="smoke", case=asdict(case), start=i * 3, stop=i * 3 + 2)
                    path = child / (case.key() + ".json")
                    path.write_text(json.dumps(doc))
            audit("plan", "smoke", root, 0, "packed")
            self.assertEqual(len((root / "compare.csv").read_text().splitlines()), 21)
            doc["samples"][0]["misses_by_request"] = [2]
            path.write_text(json.dumps(doc))
            with self.assertRaises(ValueError):
                audit("plan", "smoke", root, 0, "packed")


def fake_report(axis, leg):
    return dict(
        settings=dict(settings(axis, leg), HISPARSE_VERIFY_MAPPED="1"),
        case={},
        builds={"ds": "rev"},
        trace="seed",
        torch="torch",
        device="gpu",
        runtime_sha="sha",
        budget={},
        samples=[{"misses_by_request": [1]}],
    )
