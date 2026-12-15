import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from onload_tests import host_cache_matrix as matrix, replay
from onload_tests.test_replay_kv import PlacementKV
from onload_tests.replay_kv import KVShape, ReplayKV
from onload_tests.fixture import fixture_store
from onload_tests.replay_workload import ReplaySpec, run_replay


class TestCacheMatrix(unittest.TestCase):
    def settings(self):
        return matrix.parser().parse_args([
            "plan", "--routes", "staged", "--page-rows", "4", "--heads", "1", "--head-dim", "2",
            "--warmup-steps", "2", "--cache-bytes", "512", "--admission-hits", "1",
            "--context-rows", "64", "--locality-rows", "12", "--hotspot-fraction", "1", "--hot-rows", "4",
            "--topk", "4", "--steps", "12", "--requests", "2", "--layers", "2", "--max-active", "2", "--batch-size", "2"])

    def fixture(self, spec, policy, phase):
        flags = matrix.replay_flags(spec, "staged." + policy, phase)
        del flags[flags.index("--mode"):flags.index("--mode") + 2]
        flags.extend(["--backend", "fixture", "--device", "cpu"])
        with patch.dict("os.environ", {"HISPARSE_PROFILE": "1"}):
            return replay.execute(replay.parser(flags).parse_args(flags))

    def test_parallel_dualreg_requires_ownership_and_same_admission_policy(self):
        args = self.settings()
        args.compare_fill = "demand"
        args.fill_workers = 4
        with self.assertRaises(ValueError):
            matrix.plan(args)
        args.fill_cq_mode = "exclusive"
        args.reuse_window_bytes = 512
        with self.assertRaises(ValueError):
            matrix.plan(args)
        args.admission_hits = 2
        spec = matrix.plan(args)
        for variant in spec["variants"]:
            flags = matrix.replay_flags(spec, variant, "check")
            self.assertEqual(flags[flags.index("--reuse-window-bytes") + 1], "512")
            self.assertEqual("--fill-workers" in flags, variant.startswith("dualreg."))
            self.assertEqual("--fill-cq-mode" in flags, variant.startswith("dualreg."))

    def test_one_trace_cold_steady_and_local_hits_are_counted(self):
        spec = matrix.plan(self.settings())
        self.assertEqual(len(spec["jobs"]), 16)
        trace_ids, materialized = set(), {}
        for policy in matrix.POLICIES:
            run = self.fixture(spec, policy, "check")
            obs = matrix.metrics(run)
            trace_ids.add(run["replay"]["trace_id"])
            materialized[policy] = obs["sdk_materialized_bytes"]
            self.assertEqual(run["data"]["verified_attention_outputs"], 2 * 12 * 2)
            self.assertGreater(obs["hbm_miss_shards"], 0)
            self.assertEqual(obs["host_ready_hits"], sum(p["ready_hits"] for p in obs["phases"].values()))
            self.assertEqual(obs["miss_batch_p99_ms"], None)
            self.assertEqual(obs["tpot_p99_ms"], None)
            if policy != "off":
                self.assertGreater(obs["phases"]["later"]["ready_hit_rate"], 0)
                self.assertLessEqual(obs["peak_cached_bytes"], 512)
                self.assertEqual(run["data"]["host_cache"]["active_leases"], 0)
        self.assertEqual(len(trace_ids), 1)
        self.assertLess(materialized["demand"], materialized["off"])

    def test_cow_tail_replacement_preserves_history_hits(self):
        from onload_tests import host_cache_tail_probe as tail
        for updates in ("fixed", "append"):
            result = tail.probe(tail.parser().parse_args(["--updates", updates]))
            counts = result["counts"]
            self.assertEqual(result["window_bytes_at_end"], 0)
            self.assertEqual((counts["history_ready_hits"], counts["final_verified_tail_rows"]), (11, 12))
            self.assertEqual(counts["tail_ready_hits"], 9 if updates == "fixed" else 0)
            self.assertEqual(counts.get("retired_versions", 0), 9 if updates == "append" else 0)

    def test_placement_diagnostic_samples_at_each_demand(self):
        class WorkerKV(PlacementKV):
            def get_object_locations(self, keys):
                self.queries = getattr(self, "queries", 0) + 1
                return super().get_object_locations(keys)

        store = fixture_store(8192, client=WorkerKV())
        data = ReplayKV(KVShape(2, 1, 2), context_rows=8, layers=2, hot_rows=2, store=store, warmup_steps=1,
                        sample_placement=True, owner_id="b", consumer_id="a")
        try:
            run_replay(ReplaySpec(requests=1, steps=3, layers=2, context_rows=8, hot_rows=2, topk=2),
                       data, max_active=1, batch_size=1)
            phases = data.stats()["cache_phases"]
            for phase in ("initial", "later"):
                self.assertEqual(phases[phase]["sampled_demand_objects"], phases[phase]["shard_demands"])
                self.assertEqual(phases[phase].get("already_on_a_objects", 0), 0)
        finally:
            data.close()

    def test_scope_receipts_and_mode_coverage(self):
        spec = matrix.plan(self.settings())
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            plan = out / "plan.json"
            plan.write_text(json.dumps(spec))
            (out / "campaign.json").write_text(json.dumps({"plan_sha256": matrix.digest(plan)}))
            data = {policy: self.fixture(spec, policy, "check") for policy in matrix.POLICIES}
            for j, (phase, variant) in enumerate(spec["jobs"]):
                r = data[variant.split(".")[1]]
                r.update(device="cuda", backend="datasystem", mode="staged", verify=phase == "check", run_id=str(j),
                         provenance=dict(evidence_gaps=[], common_config_id="base", software_id="artifact",
                                         placement_id="fixed", route_config_id="staged"))
                # Only the synthetic field receipt uses CUDA route labels.
                transfer = r["data"]["transfer"]
                transfer["read_staging_pages"] = transfer.get("read_host_pages", 0)
                r["data"]["verified_attention_outputs"] = 48 if r["verify"] else 0
                r["capacity"].update(owner_only_pages_at_admission=r["data"]["created_objects"], post_read_checked_pages=2)
                wrapper = dict(run=r, returncode=0, worker_count=1, cgroup_inode=j + 1234, capture_id=str(j), arm="pool-low",
                               environment_id="test", before=dict(limit_bytes=2048, high_bytes=None),
                               after=dict(lifetime_peak_bytes=1024))
                path = out / f"{phase}-{variant}.json"
                path.write_text(json.dumps(wrapper))
                path.with_suffix(".scope-ok").write_text(matrix.digest(path))
            with patch.object(matrix.replay_pressure, "capture_gaps", return_value=[]):
                report = matrix.compare(out)
                self.assertEqual(report["status"], "MATCHED_CACHE_REPLAY")
                self.assertEqual(len(report["rounds"]), 16)
                self.assertTrue(report["comparisons"])
                wrapper["run"]["replay"]["batch_schedule_id"] = "different"
                path.write_text(json.dumps(wrapper))
                with self.assertRaisesRegex(ValueError, "receipt"):
                    matrix.compare(out)
                path.with_suffix(".scope-ok").write_text(matrix.digest(path))
                with self.assertRaisesRegex(ValueError, "schedule"):
                    matrix.compare(out)
