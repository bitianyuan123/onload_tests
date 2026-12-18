import io
import json
from contextlib import redirect_stdout
from pathlib import Path
import tempfile
import unittest

from . import field_archive, residency_audit, residency_matrix as matrix, residency_r4_audit as audit
from .test_residency_breakdown import _capture


class R4AuditTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = root = Path(tmp.name)
        folder = root / "matrix"
        folder.mkdir()
        p = dict(matrix.plan("smoke", arms=["staged"], diagnostic=True, rounds=1, workload=dict(
            requests=1, layers=1, steps=4, max_active=1, batch_size=1, topk=1, pattern="controlled",
            miss_count=1)), trial_id="c" * 32)
        (folder / "plan.json").write_text(json.dumps(p))
        for phase, arm in p["jobs"]:
            run, events = _capture(p, phase, arm)
            run["data"].update(attention_batches=4, attention_ns=80, onload_ns=320, publish_ns=500000)
            run["replay"].update(decode_active_s=.003, decode_active_tokens_per_s=4/.003, tokens_per_s=4/.0045)
            stem = folder / f"{phase}-{arm}"
            stem.with_suffix(".json").write_text(json.dumps(run))
            stem.with_suffix(".jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
        plan = root / "r4-final-archive-plan.json"
        field_archive.make_plan(plan, ["matrix"])
        review = root / "review"
        manifest = field_archive.build(plan, review)
        (root / "final").mkdir()
        self.plan = plan.rename(root / "final" / plan.name)
        sha = field_archive.digest((review / "manifest.json").read_bytes())
        self.receipt = root / "final" / "archive-verify.json"
        self.receipt.write_text(json.dumps(dict(manifest_sha256=sha, mode="verify", status="LOCAL_REVIEW"))
                                + '\n{"plan":"/private/path","out":"ignored","note":"ignored"}\n')
        self.assertEqual(manifest["runs"], 2)

    def test_annotated_receipt_and_reformatted_plan(self):
        self.plan.write_text("  " + self.plan.read_text().replace("\n", "\r\n  "))
        with self.assertRaises(json.JSONDecodeError):
            residency_audit.audit(self.root)
        with redirect_stdout(io.StringIO()) as out:
            self.assertEqual(audit.main([str(self.root), "--runs", "2"]), 0)
        self.assertNotIn("private", out.getvalue())
        report = json.loads(out.getvalue())
        self.assertTrue(report["plan_matched"] and report["receipt_matched"])
        self.assertEqual(report["checks"], 1)
        trial, = report["trials"]
        self.assertEqual(trial["run"], 2)
        self.assertEqual(trial["metrics"]["distinct_intervals"], 2)
        self.assertNotIn("steady_itl_p99_ms", trial["metrics"])
        self.assertIn("diagnosis", trial)

    def test_reject_false_provenance(self):
        with self.assertRaises(ValueError):
            audit.audit(self.root, compare=[(1, 2)])
        self.plan.write_text(self.plan.read_text().replace("staged", "required"))
        with self.assertRaisesRegex(ValueError, "plan digest"):
            audit.audit(self.root)
        self.receipt.write_text(self.receipt.read_text() + '{}\n')
        with self.assertRaisesRegex(ValueError, "trailer"):
            audit.audit(self.root)

    def test_compare_flags_mismatched_trajectory_tail_and_workload(self):
        a = dict(run=2, runtime=dict(decode_writeback=True), ids=dict(trace_id="1"), matrix=1,
                 plan_id="a", tuning={"env": {"HISPARSE_PRIVATE_TAIL_BYTES": 4096}})
        b = dict(a, run=4, runtime={}, ids=dict(trace_id="2"), tuning={})
        diff = audit._compare(a, b)
        self.assertEqual(set(diff["differing_fields"]), {"decode_writeback", "trace_id", "tuning"})

    def test_cold_payload_excludes_hot_private_tail_and_base_rereads(self):
        tx = dict(read_pages=5, read_selected_bytes=1024, read_object_bytes=5 * 4096,
                  read_tail_pages=1, read_host_cache_pages=2, read_staging_pages=2,
                  host_cache_miss_selected_bytes=256, write_base_read_bytes=4096)
        row = dict(transfer=tx, arm="staged", sdk=dict(materialized_bytes=3 * 4096),
                   rails=dict(device={}), counters=dict(selected_onload_bytes=1024))
        result = audit._read(row)
        self.assertEqual(result["sdk_over_selected"], 12)
        self.assertEqual(result["onload_over_selected"], 8)
        self.assertEqual(result["onload_over_cold"], 32)
        row["sdk"]["materialized_bytes"] += 4096
        self.assertNotIn("onload_over_cold", audit._read(row))

    def test_rail_completion_and_missing_data(self):
        rail = dict(posted_bytes=1024, completed_bytes=1024, posted_wrs=4, completed_wrs=4, cq_errors=0)
        row = dict(arm="required", rails=dict(device={"rail_0": rail}), sdk={},
                   counters=dict(selected_onload_bytes=1024, configured_rail_count=1),
                   transfer=dict(read_selected_bytes=1024, read_ns=8_000_000,
                                 read_rh2d_pages=2, read_rh2d_selected_bytes=1024))
        result = audit._read(row)
        self.assertEqual(result["read_ms_per_direct_page"], 4)
        self.assertEqual(result["bytes_per_direct_page"], 512)
        self.assertNotIn("sdk_over_selected", result)
        self.assertEqual(result["rail_s"], {})
        rail["completed_wrs"] -= 1
        with self.assertRaisesRegex(ValueError, "completion"):
            audit._read(row)

    def test_zero_variance_has_no_correlation(self):
        self.assertIsNone(audit._correlation([1, 1], [42, 43]))
        self.assertAlmostEqual(audit._correlation([1, 2, 3], [4, 2, 0]), -1)

    def test_projection_matches_trace_and_excludes_incomplete_tail(self):
        work = dict(requests=1, steps=5, layers=1, context_rows=8, topk=4,
                    hot_rows=4, pattern="window", locality_rows=4)
        spec = audit.ReplaySpec(**work)
        trace = audit._ObjectTrace(spec, 2)
        result = audit.run_replay(spec, trace, max_active=1, batch_size=1)
        row = dict(workload=work, shape=dict(layout="linear", page_rows=2),
                   runtime=dict(request_kv_bytes=128, window_bytes=64, decode_writeback=True,
                                max_active=1, batch_size=1), policy={}, tuning=dict(env={}), ids=result,
                   arm="required", transfer=dict(read_rh2d_pages=4, read_tail_pages=2, read_rh2d_selected_bytes=96))
        projection = audit._project(row)
        self.assertEqual(projection["batches_by_limit"][8], 3)
        self.assertEqual(projection["aligned_source_bytes_by_chunk_rows"], {1: 96, 2: 128})
        row["transfer"]["read_tail_pages"] = 0
        with self.assertRaisesRegex(ValueError, "different direct"):
            audit._project(row)
        row["ids"]["trace_id"] = "invalid"
        with self.assertRaisesRegex(ValueError, "different trace"):
            audit._project(row)


if __name__ == "__main__":
    unittest.main()
