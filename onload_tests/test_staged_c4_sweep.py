import os
import unittest
from unittest.mock import patch

from . import staged_c4_sweep as sweep


class PairedSweep(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {k: v for k, v in os.environ.items() if not k.startswith("HISPARSE_")}, clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.options = dict(study="all", device="cpu", rounds=1, warmup=0, iterations=1, seed=917)

    def test_plan_has_independent_controls(self):
        cases = sweep.cases("all")
        self.assertEqual(len(cases), 46)
        self.assertEqual(len(sweep.cases("reuse")), 27)
        for policy in ("page", "exact"):
            widths = {(c.acquire, c.submit) for c in cases if c.scoped and not c.budget
                      and c.policy == policy and c.integrity == "standard"}
            self.assertEqual(widths, {(a, b) for a in (2, 4, 8, 14, 28) for b in (2, a)})

    def test_repeat_preserves_pairing_and_restores_environment(self):
        chosen = [sweep.Case("page"), sweep.Case("exact", budget=63072)]
        self.options.update(rounds=2, iterations=2)
        with patch.object(sweep, "cases", return_value=chosen):
            data = list(sweep.run(None, None, None, **self.options))
        self.assertEqual(data[0]["policy"], data[-1]["policy"])
        self.assertEqual(data[0]["output_sha256"], data[1]["output_sha256"])
        self.assertNotEqual(data[0]["workload_sha256"], data[2]["workload_sha256"])
        self.assertTrue(all(not item["packed_gpu_confirmed"] for item in data))
        self.assertNotIn("HISPARSE_STAGED_CACHE_BYTES", os.environ)

    def test_missing_placement_and_mismatched_evidence_are_rejected(self):
        with self.assertRaisesRegex(sweep.ProbeError, "placement"):
            list(sweep.run({}, "b", None, **self.options))
        with self.assertRaisesRegex(sweep.ProbeError, "configuration"):
            list(sweep.run(None, None, None, **dict(self.options, device="cuda")))
        real = sweep.probe

        def damaged(*args, **kwargs):
            result = real(*args, **kwargs)
            result["sdk"]["materialized_bytes"] += 1
            return result

        with patch.object(sweep, "cases", return_value=[sweep.Case("exact")]), patch.object(
                sweep, "probe", side_effect=damaged):
            with self.assertRaisesRegex(sweep.ProbeError, "amplification"):
                list(sweep.run(None, None, None, **self.options))
