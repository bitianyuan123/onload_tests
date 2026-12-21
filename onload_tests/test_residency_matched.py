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

    def test_exact_all_hot_evidence_is_distinct_from_steady_cold_reads(self):
        from .field_archive import run_summary

        policy = dict(env=dict(HISPARSE_READ_POLICY=3, HISPARSE_INTEGRITY_MODE=1,
                               HISPARSE_PACKED_INTERVALS=1, HISPARSE_REQUIRE_OWNER_LEASES=1))
        p = dict(matched.plan("smoke", group="strategy", diagnostic=True, policies={"required": policy},
                             workload=dict(decode_writeback=False, requests=1, layers=1, steps=4, max_active=1,
                                           batch_size=1, topk=1, pattern="controlled", miss_count=1),
                             rounds=1), trial_id="a" * 32)
        sample, _ = _capture(p, "r1", "required")
        data = sample["data"]
        data["transfer"].update(read_owner_batches=4, read_owner_batch_pages=4, read_rh2d_selected_bytes=1024)
        later = data["cache_phases"]["later"]
        later.update(owner_lease_batches=3, owner_lease_full_hit_batches=3, owner_lease_hits=3,
                     owner_lease_hit_bytes=768, device_gather_calls=3, device_gather_objects=3, read_rh2d_pages=3)
        rail = dict(device_gather_calls=4, device_gather_objects=4, owner_logical_bytes=16384,
                    owner_resolve_keys=4, owner_local_metadata_hits=4, owner_cached_pages=3, owner_cached_bytes=12288,
                    owner_lease_batches=4, owner_lease_full_hit_batches=3, owner_lease_hits=3, owner_lease_hit_bytes=768,
                    owner_raw_cold_bytes=256, owner_planned_bytes=256, owner_read_groups=1, owner_materialized_bytes=256,
                    owner_native_calls=1, owner_native_keys=1, owner_sparse_policy_pages=1, owner_sparse_pages=1,
                    owner_sparse_capable_pages=1, owner_sparse_bytes=256, owner_sparse_saved_bytes=3840,
                    owner_exact_bytes=256, owner_sparse_ranges=1)
        data.update(device_gather_limit=8, rail_profile=dict(rail_0=rail))
        row = matrix.validate(sample, p, "r1", "required")
        self.assertEqual(row["steady_all_hot"], 1)
        self.assertEqual(row["steady_owner_lease_full_hit_batches"], 3)
        self.assertEqual(row["owner_native_calls"], 1)
        self.assertEqual(run_summary(sample)["phases"]["later"]["owner_lease_hits"], 3)
        reasons, _ = matched._assess(p, {"trials": {"required": [row]}}, "strategy", 5)
        self.assertIn("all_hot_no_steady_cold_evidence", reasons)
        self.assertNotIn("no_verified_packed_read", reasons)
        later["owner_native_calls"] = 1
        with self.assertRaisesRegex(ValueError, "steady cold"):
            matrix.validate(sample, p, "r1", "required")
        later.pop("owner_native_calls")
        later["owner_lease_batches"] = 2
        with self.assertRaisesRegex(ValueError, "steady"):
            matrix.validate(sample, p, "r1", "required")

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
            output = io.StringIO()
            with redirect_stdout(output):
                self.assertEqual(matched.main(["compare", "--out", d, "--trial-rows"]), 0)
            rows = [json.loads(line) for line in output.getvalue().splitlines()]
            self.assertEqual([r["arm"] for r in rows], list(matched.PAIR))
            self.assertTrue(all(r["plan_id"] == result["plan_id"] and r["phase"] == "r1" for r in rows))
            self.assertEqual(rows[0]["metrics"]["tokens_per_s"], result["medians"]["staged"]["tokens_per_s"])
            self.assertNotIn("tail", rows[0])
            self.assertNotIn("/private/", output.getvalue())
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
