import json
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from . import field_archive as archive
from .test_replay_diagnose import timeline


def report():
    run, events = timeline()
    run.update(device="cuda", backend="datasystem", mode="staged", verify=False, residency_arm="staged",
               shape=dict(layout="linear", dtype="float32", heads=1, head_dim=128, page_rows=64),
               data=dict(residency_timings=dict(samples=4, onload_ns=dict(p50=1, p95=2, p99=3))),
               provenance=dict(software_id="a" * 64, evidence_gaps=["private-site"]),
               private="/private-site/key.txt")
    run["workload"].update(requests=2, steps=2, pattern="hotspot")
    run["replay"].update(completed_requests=2, generated_tokens=4, trace_id="b" * 64, batch_schedule_id="c" * 64)
    return run, events


def lines(path):
    return [json.loads(row) for row in path.read_bytes().splitlines()]


class ArchiveTests(unittest.TestCase):
    def test_site_auth_variables_are_private(self):
        for name in ("HS_DUALREG_TOKEN", "SITE_TOKEN", "rpc-token", "accessToken"):
            self.assertRegex(name + "=example", archive.UNSAFE)
        self.assertNotRegex("cpu_ms_per_token=1", archive.UNSAFE)

    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.base = Path(work.name)
        self.plan, self.out = self.base / "select.json", self.base / "review"
        self.matrix = self.base / "private-site"
        self.matrix.mkdir()
        self.run_path, self.layers = self.matrix / "r1-staged.json", self.matrix / "r1-staged.jsonl"
        self.run, self.events = report()
        self.run_path.write_text(json.dumps(self.run))
        self.layers.write_text("".join(archive.encode(event) + "\n" for event in self.events))
        self.assertEqual(archive.make_plan(self.plan, ["private-site"]), 20)
        self.selected = json.loads(self.plan.read_bytes())

    def build(self):
        self.plan.write_text(json.dumps(self.selected))
        return archive.build(self.plan, self.out)

    def test_native_pinned_path_and_runtime_fingerprint(self):
        entry = self.selected["runs"][8]
        entry["arm"] = "pinned"
        self.run.update(residency_arm="pinned", backend="local", mode="local",
                        local_memory="pinned", local_copy="vllm")
        self.run["provenance"]["residency_environment_id"] = "f" * 64
        self.run["data"].update(local_copy="vllm", local_backing="pinned")
        self.run_path.write_text(json.dumps(self.run))
        self.build()
        report = lines(self.out / "runs.jsonl")[8]
        self.assertEqual(report["runtime"]["local_copy"], "vllm")
        self.assertEqual(report["ids"]["residency_environment_id"], "f" * 64)

    def test_owner_handle_counters_preserve_only_aggregate_sizes(self):
        values = dict(owner_handle_batches=2, owner_handle_objects=8, owner_handle_bytes=64,
                      owner_identity_bytes=2136)
        raw = dict(values, owner_handles=[1234], owner_object_keys=["private-object"])
        self.run["data"].update(cache_phases=dict(later=raw), rail_profile=dict(rail_0=raw))
        summary = archive.run_summary(self.run)
        self.assertEqual(summary["phases"]["later"], values)
        self.assertEqual(summary["rails"]["device"]["rail_0"], values)

    def test_falsely_labelled_route_rejected(self):
        self.run["mode"] = "required"
        self.run_path.write_text(json.dumps(self.run))
        with self.assertRaisesRegex(ValueError, "route differ"):
            self.build()

    def test_matrix_plan_preserves_rounds_and_rejects_capture_reuse(self):
        from .residency_matrix import _hash, plan

        control = dict(plan(arms=["staged"], diagnostic=True, rounds=5), trial_id="a" * 32)
        (self.matrix / "plan.json").write_text(json.dumps(control))
        self.plan = self.base / "real-plan.json"
        self.assertEqual(archive.make_plan(self.plan, ["private-site"]), 6)
        self.selected = json.loads(self.plan.read_bytes())
        self.run.update(capture_id="b" * 64, layer_trace_enabled=True)
        self.run_path.write_text(json.dumps(self.run))
        with self.assertRaisesRegex(ValueError, "foreign capture"):
            self.build()
        self.run["capture_id"] = _hash([control, "r1-staged"])
        self.run_path.write_text(json.dumps(self.run))
        self.build()
        report = lines(self.out / "runs.jsonl")
        self.assertEqual(report[1]["plan_id"], _hash(control))
        self.assertTrue(report[1]["diagnostic"])
        self.assertEqual(report[-1]["round"], "r5")
        self.selected["runs"].pop()
        self.plan.write_text(json.dumps(self.selected))
        with self.assertRaisesRegex(ValueError, "coverage"):
            archive.verify(self.out, self.plan)

    def test_matched_source_across_layers_tokens_and_profiles(self):
        trace = self.base / "profile.jsonl"
        trace.write_text('{"event":"l1d-refill","symbol":"UrmaPollJfc","offset":232,"count":134}\n')
        self.selected["profiles"] = [dict(tool="spe", run=9, role="a-worker", path=trace.name, population=1,
                                          lost=0, score="count", clock="aggregate", raw_sha256="f" * 64)]
        patch_text = self.base / "manual.patch"
        patch_text.write_text("--- a/pkg/module.py\n+++ b/pkg/module.py\n@@ -1 +1 @@\n-x = 1\n+x = 2\n"
                              "--- /dev/null\n+++ b/pkg/new.py\n@@ -0,0 +1 @@\n+x = 2\n"
                              "--- a/pkg/old.py\n+++ /dev/null\n@@ -1 +0,0 @@\n-x = 1\n")
        self.selected["reviewed"] = [dict(kind="patch", path=patch_text.name, sha256=archive.digest(patch_text.read_bytes()))]
        manifest = self.build()
        self.assertEqual(archive.verify(self.out, self.plan), manifest)
        self.assertEqual((self.out / "review-01-patch.patch").read_bytes(), patch_text.read_bytes())
        self.assertEqual((manifest["samples"], len(manifest["files"])), (7, 4))
        self.assertNotIn("private-site", "".join(p.read_text() for p in self.out.iterdir()))
        summaries = lines(self.out / "runs.jsonl")
        self.assertEqual(sum(row["status"] == "MISSING" for row in summaries), 19)
        self.assertNotIn("p99", summaries[8]["stage"]["onload_ns"])
        self.assertEqual(summaries[8]["request"]["itl_ms"], {"p50": 6.5, "p95": 6.95, "samples": 2})
        rows = lines(self.out / "samples-01.jsonl")
        self.assertEqual(rows[2]["requests"], [[0, 0, 2]])
        self.assertEqual(rows[2]["line"], 2)
        self.assertEqual(rows[-1]["offset"], 232)
        self.assertEqual(rows[-1]["symbol"], "UrmaPollJfc")
        trace.write_text(trace.read_text().replace("134", "133"))
        with self.assertRaises(ValueError):
            archive.verify(self.out, self.plan)
        self.assertEqual(archive.verify(self.out), manifest)
        (self.out / "samples-01.jsonl").write_text("{}\n")
        with self.assertRaises(ValueError):
            archive.verify(self.out)

    def test_quota_redistribution_and_tail_protection(self):
        self.assertEqual(archive.quotas([3, 30, 10], 18), [3, 8, 7])
        info = dict(source=1, population=100)
        selected = []
        sampler = archive.Sampler(info, 12, lambda _, pos, why, v: selected.append((pos, why, v)))
        for i in range(100):
            score = i if i < 90 else 100 - i
            sampler.pick(score, i)
        sampler.finish()
        self.assertEqual((info["tail"], info["systematic"]), (3, 9))
        self.assertTrue({87, 88, 89} <= {r[2] for r in selected})
        self.assertEqual(len({r[0] for r in selected}), 12)
        self.assertTrue(all(row == i - 1 for i, _, row in selected))

    def test_file_limit_and_loss_accounting_for_overflow(self):
        profile = self.base / "samples.jsonl"
        profile.write_text('{"event":"cycles","count":1}\n' * 5020)
        self.selected["profiles"] = [dict(tool="perf", run=9, role="a-client", path=profile.name, population=5020,
                                          lost=None, score="count", clock="aggregate")]
        with patch.object(archive, "MAX_FILES", 4):
            self.assertEqual(self.build()["samples"], 5000)
            archive.verify(self.out, self.plan)
            self.assertEqual(len(list(self.out.iterdir())), 4)
        rec = lines(self.out / "sources.jsonl")[-1]
        self.assertEqual((rec["population"], rec["kept"], rec["lost"]), (5020, 4994, None))
        self.assertEqual(len(lines(self.out / "samples-01.jsonl")), 5000)

    def test_b_side_projection_requires_no_copied_a_report(self):
        path = self.base / "b.jsonl"
        path.write_text('{"event":"posted","count":3}\n')
        self.selected = dict(schema=1, max_files=4, runs=[
            dict(matrix=1, arm="required", round="r1", status="PROFILE_ONLY")],
            profiles=[dict(tool="rail", run=1, role="b-owner", path=path.name, population=1,
                           lost=0, score="count", clock="aggregate")])
        for maximum in (3, 51):
            self.selected["max_files"] = maximum
            with self.assertRaises(ValueError):
                self.build()
        self.selected["max_files"] = 4
        self.assertEqual(self.build()["samples"], 1)
        self.assertEqual(archive.verify(self.out, self.plan)["max_files"], 4)

    def test_unsanitized_and_binary_review_never_published(self):
        change = self.base / "change.patch"
        for line in ("--- /dev/null/other", "+++ /dev/null unsafe", "+++ /private-site/path",
                     "+save('/dev/null')", "GIT binary patch", "Binary files a/x and b/x differ"):
            change.write_text("--- /dev/null\n" + line + "\n")
            with self.subTest(line=line), self.assertRaises(ValueError):
                archive.inventory(change)
        path = self.base / "handwritten.md"
        for text in (b"--- /dev/null\n", b"token\x00key\n", b"\xff\n", b"192.0.2.1\n", b"0x1234567890\n", b"api_key=x\n",
                     b"GIT binary patch\n", b"/private-site/work\n", b"user@site\n", b"sample\n" * 5001,
                     b"x" * archive.MAX_LINE_BYTES + b"\n", b"incomplete"):
            path.write_bytes(text)
            self.selected["reviewed"] = [dict(kind="method", path=path.name, sha256=archive.digest(text))]
            with self.subTest(size=len(text)), self.assertRaises(ValueError):
                self.build()
            self.assertFalse(self.out.exists())
        path.write_text("reviewed\n")
        with self.assertRaises(ValueError):
            self.build()
        self.selected["reviewed"] = self.selected["reviewed"] * 47
        with self.assertRaisesRegex(ValueError, "too many"):
            self.build()

    def test_wrong_phase_duplicate_run_and_bad_trace_rejected(self):
        self.selected["runs"][8]["round"] = "check"
        with self.assertRaisesRegex(ValueError, "timing"):
            self.build()
        self.selected["runs"][8]["round"] = "r1"
        self.selected["runs"].append(self.selected["runs"][8])
        with self.assertRaisesRegex(ValueError, "duplicate"):
            self.build()
        self.selected["runs"].pop()
        self.layers.write_text(self.layers.read_text().replace('"test"', '"wrong"'))
        with self.assertRaisesRegex(ValueError, "different replay"):
            self.build()
        self.assertFalse(self.out.exists())

    def test_profile_coordinates_and_malformed_inputs(self):
        for bad in (dict(event="A", count=1, addr=123), dict(event="/raw-path", count=3),
                    dict(event="test", count=1, offset=2**45), dict(event="test", count=float("inf"))):
            with self.assertRaises(ValueError):
                archive.profile_row(bad, "count")
        for path in ("/etc/passwd", "../a"):
            with self.assertRaises(ValueError):
                archive.source(self.base, path)
        self.run_path.unlink()
        self.run_path.symlink_to(self.layers)
        with self.assertRaises(ValueError):
            self.build()

    def test_verify_rejects_extra_artifact_or_existing_destination(self):
        self.build()
        with self.assertRaises(ValueError):
            self.build()
        (self.out / "extra").mkdir()
        with self.assertRaises(ValueError):
            archive.verify(self.out)


if __name__ == "__main__":
    unittest.main()
