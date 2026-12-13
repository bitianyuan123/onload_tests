import sys
import tempfile
import unittest
from pathlib import Path

from onload_tests.replay_pressure import ARMS, capture, compare, plan, snapshot


def memory_snapshot(limit):
    return dict(limit_bytes=limit, high_bytes=None, swap_limit_bytes=0, swap_bytes=0, hugetlb_bytes={},
                current_bytes=12, lifetime_peak_bytes=16, events={"oom": 0, "oom_kill": 0})


class TestReplayPressure(unittest.TestCase):
    def records(self):
        result = {}
        for i, arm in enumerate(ARMS):
            active = 4 if arm == "pool-high" else 2
            cap = dict(trace_id="abc", observed_peak_active=active, completed_requests=8, generated_tokens=64,
                       initial_kv_bytes_per_request=10, owner_checked_pages=256, owner_only_pages_at_admission=256,
                       post_read_checked_pages=16, consumer_replica_pages_after_read=2)
            replay = dict(decode_active_tokens_per_s=23, tokens_per_s=20, requests_per_s=2.5, **{k: {"p99": 5} for k in
                          ("queue_ms", "ttft_proxy_ms", "tpot_ms", "itl_ms")})
            run = dict(status="OK", capture_id=arm, run_id=f"run-{arm}",
                       backend="local" if arm == "local-low" else "datasystem",
                       mode="staged", device="cuda", gpu="test-gpu", torch="test-torch",
                       shape={"layout": "linear"}, workload={"requests": 8, "steps": 8}, batch_size=2, io_workers=1,
                       request_kv_bytes=10, verify=False, window_bytes=1, max_active=active, capacity=cap,
                       replay=replay, data=dict(created_object_bytes=80, max_live_requests=active,
                                                created_objects=256, selected_onload_bytes=256))
            if arm != "local-low":
                run["data"].update(issued_shards=256, sdk_current_window_bytes=0,
                                   sdk=dict(commits=256, materializations=256, materialized_bytes=256),
                                   transfer=dict(read_pages=256, read_selected_bytes=256, read_staging_pages=256))
                run["provenance"] = dict(software_id="software", common_config_id="options",
                                         route_config_id="staged", placement_id="topology")
            result[arm] = dict(arm=arm, returncode=0, worker_count=1, environment_id="same-build", capture_id=arm,
                               cgroup_inode=10+i, before=memory_snapshot(30), after=memory_snapshot(30),
                               event_deltas={"oom": 0, "oom_kill": 0}, evidence_gaps=[], run=run)
        return result

    def test_plan_applies_owner_reader_and_local_limits(self):
        ready = plan(30, 8, 10, 40, 5, 4)
        self.assertEqual(ready["admission"], {"local-low": 2, "pool-low": 2, "pool-high": 4})
        self.assertEqual(ready["status"], "READY")
        for args in ((30, 8, 10, 39, 5, 4), (30, 8, 10, 40, 23, 4), (60, 8, 10, 40, 5, 4)):
            self.assertEqual(plan(*args)["status"], "INFEASIBLE")

    def test_hard_limit_comparison_allows_and_reports_charged_consumer_replicas(self):
        result = compare(self.records())
        self.assertEqual(result["status"], "BOUNDED_HOST_REPLAY")
        self.assertEqual(result["peak_active_full_local_kv_lower_bound_bytes"], 40)
        self.assertEqual(result["arms"]["pool-high"]["capacity"]["consumer_replica_pages_after_read"], 2)

    def test_rejects_mismatched_trace_work_verify_and_limits(self):
        for kind in ("trace", "shape", "truncated", "verify", "oom_exit", "limit", "slo", "unmaterialized"):
            recs = self.records()
            arm = recs["pool-high"]
            run = arm["run"]
            if kind == "unmaterialized":
                run["data"]["created_object_bytes"] -= 1
            if kind == "trace":
                run["capacity"]["trace_id"] = "different"
            if kind == "shape":
                run["shape"]["layout"] = "padded"
            if kind == "truncated":
                run["capacity"]["generated_tokens"] -= 1
            if kind == "verify":
                run["verify"] = True
            if kind == "oom_exit":
                arm["returncode"] = -9
            if kind == "slo":
                run["replay"]["slo"] = {"ttft_proxy_limit_ms": 99, "tpot_limit_ms": 9}
            if kind == "limit":
                arm["before"]["limit_bytes"] = 200
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                compare(recs)

    def test_logical_budgets_cannot_qualify_without_physical_pressure(self):
        for kind in ("capacity", "placement", "oom", "underload", "fixture"):
            recs = self.records()
            if kind == "capacity":
                for r in recs.values():
                    r["before"]["limit_bytes"] = 41
            elif kind == "placement":
                recs["pool-high"]["run"]["capacity"]["post_read_checked_pages"] = 0
            elif kind == "oom":
                recs["local-low"]["evidence_gaps"].append("OOM during the replay")
            elif kind == "underload":
                recs["pool-high"]["run"]["capacity"]["observed_peak_active"] = 2
                recs["pool-high"]["run"]["data"]["max_live_requests"] = 2
            else:
                for arm in ARMS[1:]:
                    recs[arm]["run"]["backend"] = "fixture"
            with self.subTest(kind=kind):
                self.assertEqual(compare(recs)["status"], "FUNCTIONAL_ONLY")

    def test_capture_new_process_reports_missing_physical_evidence_and_failed_child(self):
        command = [sys.executable, "-c", "import json; print(json.dumps({'x': 3}))"]
        report = capture(None, [], command, None, "pool-high")
        self.assertEqual(report["run"], {"x": 3})
        self.assertTrue(report["evidence_gaps"])
        self.assertEqual(report["returncode"], 0)
        command[-1] = "import json, os; print(json.dumps({'capture_id': os.environ['HISPARSE_CAPTURE_ID']}))"
        echoed = capture(None, [], command, None, "pool-high")
        self.assertEqual(echoed["run"]["capture_id"], echoed["capture_id"])
        self.assertNotIn("child did not acknowledge this capture", echoed["evidence_gaps"])
        command[-1] = "raise SystemExit(7)"
        failed = capture(None, [], command, None, "pool-high")
        self.assertEqual(failed["returncode"], 7)

    def test_deployment_comparison_preserves_pool_worker_requirement(self):
        recs = self.records()
        self.assertEqual(compare(recs)["comparison_kind"], "path_matched")
        recs["local-low"].update(local_client_only=True, worker_count=0)
        report = compare(recs)
        self.assertEqual(report["comparison_kind"], "deployment_level")
        self.assertEqual(report["status"], "BOUNDED_HOST_REPLAY")
        recs["pool-high"]["worker_count"] = 0
        with self.assertRaises(ValueError):
            compare(recs)
        recs["pool-low"]["worker_count"] = 0
        self.assertEqual(compare(recs)["status"], "FUNCTIONAL_ONLY")
        with self.assertRaises(ValueError):
            capture(None, [], [], None, "pool-high", local_client_only=True)
        with self.assertRaises(ValueError):
            capture(None, [101], [], None, "local-low", local_client_only=True)

    def test_next_full_history_proof_requires_reaching_the_local_cap(self):
        recs = self.records()
        # A third 10-byte history alone exactly fits 30 bytes; runtime overhead is uncertain.
        result = compare(recs)["local_admission"]
        self.assertTrue(result["reached_configured"])
        self.assertEqual(result["scope"], "selected_concurrency_only")
        self.assertFalse(result["next_exceeds_hard_limit"])
        for r in recs.values():
            r["before"]["limit_bytes"] = 28
            r["after"]["limit_bytes"] = 28
        result = compare(recs)["local_admission"]
        self.assertTrue(result["next_exceeds_hard_limit"])
        self.assertEqual(result["scope"], "maximum_full_history_concurrency")
        recs["local-low"]["run"]["capacity"]["observed_peak_active"] = 1
        recs["local-low"]["run"]["data"]["max_live_requests"] = 1
        result = compare(recs)["local_admission"]
        self.assertFalse(result["reached_configured"])
        self.assertEqual(result["scope"], "selected_concurrency_only")

    def test_capacity_fails_closed_on_missing_or_changed_evidence(self):
        for kind in ("legacy", "swap", "reused-scope", "missing-scope", "diagnostic", "route", "oom", "no-ack"):
            recs = self.records()
            record = recs["pool-high"]
            run = record["run"]
            if kind == "legacy":
                del run["provenance"]
            elif kind == "swap":
                record["after"]["swap_bytes"] = 10
            elif kind == "reused-scope":
                record["cgroup_inode"] = recs["local-low"]["cgroup_inode"]
            elif kind == "missing-scope":
                del record["cgroup_inode"]
            elif kind == "diagnostic":
                run["layer_trace_enabled"] = True
            elif kind == "route":
                run["data"]["transfer"]["read_rh2d_pages"] = 5
            elif kind == "oom":
                record["event_deltas"]["oom"] = record["after"]["events"]["oom"] = 1
            else:
                del run["capture_id"]
            with self.subTest(kind=kind):
                result = compare(recs)
                self.assertEqual(result["status"], "FUNCTIONAL_ONLY")
                self.assertEqual(result["arms"]["pool-high"]["metrics"]["tokens_per_s"], 20)
        for key in ("software_id", "common_config_id", "placement_id", "route_config_id"):
            recs = self.records()
            recs["pool-high"]["run"]["provenance"][key] = "different"
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, key):
                compare(recs)
        recs = self.records()
        recs["pool-high"]["run"]["capture_id"] = "old"
        with self.assertRaisesRegex(ValueError, "different capture"):
            compare(recs)

    def test_snapshot_distinguishes_unlimited_and_hierarchical_events(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            files = {"memory.stat": "anon 8\nshmem 3\n", "memory.max": "max", "memory.high": "max", "memory.current": "12",
                     "memory.swap.max": "0", "memory.swap.current": "0", "memory.events": "high 3\noom 0\n",
                     "hugetlb.2MB.current": "2", "hugetlb.2MB.rsvd.current": "4"}
            for file, value in files.items():
                (root / file).write_text(value)
            state = snapshot(root)
            self.assertIsNone(state["limit_bytes"])
            self.assertIsNone(state["lifetime_peak_bytes"])
            self.assertEqual(state["events"]["high"], 3)
            self.assertEqual(state["hugetlb_bytes"], {"hugetlb.2MB.current": 2})


if __name__ == "__main__":
    unittest.main()
