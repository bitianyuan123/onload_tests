"""CPU-only tests for path/strategy controls and archived matrix gates."""

import io
import json
from contextlib import redirect_stdout
from pathlib import Path
import tempfile
import unittest

from . import residency_matched as matched
from . import residency_matrix as matrix
from .test_residency_breakdown import _capture


class MatchedTests(unittest.TestCase):
    def test_default_uses_common_tail_and_matrix_flags(self):
        p = matched.plan()
        self.assertEqual(tuple(p["arms"]), matched.PAIR)
        self.assertEqual(p["rounds"], 3)
        self.assertEqual(p["policies"]["staged"], p["policies"]["required"])
        self.assertEqual(p["policies"]["staged"]["env"], {matched.TAIL: 4 * 4 * 4096})
        for arm in p["arms"]:
            self.assertIn("--decode-writeback", matrix.flags(p, "r1", arm))
        with redirect_stdout(io.StringIO()) as stream:
            self.assertEqual(matched.main(["plan", "--five"]), 0)
        five = json.loads(stream.getvalue())
        self.assertEqual(tuple(five["arms"]), matrix.ARMS)
        self.assertEqual(five["policies"]["ds-local"], p["policies"]["staged"])
        self.assertEqual(five["workload"], p["workload"])

    def test_tail_scales_with_active_requests_layout_and_history(self):
        p = matched.plan("capacity", workload=dict(requests=1))
        self.assertEqual(p["policies"]["staged"]["env"][matched.TAIL], 40 << 20)
        p = matched.plan(workload=dict(layout="padded", requests=2, layers=3))
        self.assertEqual(p["policies"]["required"]["env"][matched.TAIL], 2 * 3 * 16 * (256 + 64))
        p = matched.plan("split", workload=dict(page_rows=1))
        self.assertNotIn(matched.TAIL, p["policies"]["staged"]["env"])
        with self.assertRaisesRegex(ValueError, "aligned"):
            matched.plan(workload=dict(context_rows=513))
        with self.assertRaisesRegex(ValueError, "private tails"):
            matched.plan(shared_policy={"env": {matched.TAIL: 4096}})

    def test_shared_write_policy_and_route_specific_optimization(self):
        shared = dict(env={"HISPARSE_PRIVATE_DATA_RECEIPT": 1})
        p = matched.plan(shared_policy=shared)
        self.assertEqual(p["policies"]["staged"], p["policies"]["required"])
        self.assertIn(matched.TAIL, p["policies"]["required"]["env"])
        self.assertNotIn(matched.TAIL, shared["env"])
        overrides = dict(staged={"env": {matched.TAIL: 0}})
        with self.assertRaisesRegex(ValueError, "strategy"):
            matched.plan(policies=overrides)
        strategy = matched.plan(group="strategy", policies=overrides)
        self.assertEqual(strategy["policies"]["staged"]["env"][matched.TAIL], 0)
        self.assertGreater(strategy["policies"]["required"]["env"][matched.TAIL], 0)
        with self.assertRaisesRegex(ValueError, "strategy"):
            matched.plan(shared_policy={"host_cache_bytes": 1 << 20})

    def test_direct_async_seal_reserves_live_and_pending_pages(self):
        env = dict(HISPARSE_ASYNC_SEAL_DEPTH=4)
        opts = {"required": dict(env=env)}
        with self.assertRaisesRegex(ValueError, "eligible"):
            matched.plan(group="strategy", policies=opts)
        env["HISPARSE_DIRECT_ASYNC_SEAL"] = 1
        with self.assertRaisesRegex(ValueError, "pending direct"):
            matched.plan(group="strategy", policies=opts)
        env[matched.TAIL] = (16 + 4) * 4096
        matched.plan(group="strategy", policies=opts)

    def test_mixed_workload_unreliable_p99_and_write_mismatch(self):
        p = matched.plan()
        row = dict(samples=1000, steady_batch_samples=1000, steady_itl_samples=4000, decode_commits=25,
                   onload_p99_ms=2, steady_itl_p99_ms=3, tokens_per_s=100, steady_batch_tokens_per_s=125)
        result = {"trials": {arm: [dict(row) for _ in range(3)] for arm in matched.PAIR}}
        reasons, _ = matched._assess(p, result, "path", 5)
        self.assertFalse(reasons)
        candidate = result["trials"]["required"][0]
        candidate["steady_batch_samples"] = 999
        candidate["tokens_per_s"] = 80
        reasons, _ = matched._assess(p, result, "path", 5)
        self.assertEqual(reasons, {"insufficient_distinct_batch_intervals", "unstable_trials"})
        candidate["decode_commits"] = 400
        with self.assertRaisesRegex(ValueError, "write protocol"):
            matched._assess(p, result, "path", 5)
        candidate["decode_unsealed_bytes"] = 256
        reasons, _ = matched._assess(p, result, "strategy", 5)
        self.assertIn("inconsistent_unsealed_end_state", reasons)

    def test_compare_real_matrix_schema_and_reject_config_drift(self):
        p = dict(matched.plan("smoke", workload=dict(decode_writeback=False, requests=1, layers=1,
                      steps=4, max_active=1, batch_size=1, topk=1, pattern="controlled", miss_count=1),
                      rounds=1), trial_id="a" * 32)
        with tempfile.TemporaryDirectory() as d:
            out = Path(d)
            (out / "plan.json").write_text(json.dumps(p))
            for phase, arm in p["jobs"]:
                row, _ = _capture(p, phase, arm)
                row.update(layer_trace_enabled=False)
                row["provenance"]["client_id"] = "1" * 64
                row["data"]["cache_phases"]["later"]["read_rh2d_pages"] = 3 if arm == "required" else 0
                (out / f"{phase}-{arm}.json").write_text(json.dumps(row))
            result = matched.review(out)
            self.assertEqual(result["status"], "EXPLORATORY_ONLY")
            self.assertIn("insufficient_distinct_batch_intervals", result["exclusions"])
            self.assertNotIn("no_confirmed_steady_direct_read", result["exclusions"])
            self.assertNotIn("/private/", json.dumps(result))
            for phase in ("check", "r1"):
                path = out / f"{phase}-required.json"
                row = json.loads(path.read_bytes())
                row["provenance"]["client_id"] = "2" * 64
                path.write_text(json.dumps(row))
            with self.assertRaisesRegex(ValueError, "client config"):
                matched.review(out)
            row["decode_writeback"] = True
            path.write_text(json.dumps(row))
            with self.assertRaisesRegex(ValueError, "writeback mode"):
                matched.review(out)


if __name__ == "__main__":
    unittest.main()
