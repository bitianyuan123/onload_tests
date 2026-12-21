"""Test safe admission boundaries and verify shortened runs preserve the field checks."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from . import field_budget as budget, r9_aggregation_sweep as sweep, r9_lease_matrix
from . import residency_matched as matched, residency_matrix as matrix, staged_c4_sweep as staged
from .test_r9_aggregation_sweep import _Site, _small
from .test_residency_breakdown import _capture


class FieldBudgetTests(TestCase):
    def test_shared_deadline_and_observed_job_cost_gate_only_new_work(self):
        with patch.object(budget.time, "monotonic", side_effect=(0, 0, 6, 7, 8, 12, 12)), \
                patch.object(budget.time, "time", return_value=100), redirect_stderr(StringIO()):
            gate = budget.Budget(30, 110)
            with gate.job("staged"):
                pass
            with self.assertRaises(budget.Deferred) as exc, gate.job("staged"):
                self.fail("a second slow job should be deferred")
            self.assertEqual(exc.exception.args[0]["remaining_s"], 3)
            with gate.job("required"):
                pass
            with self.assertRaises(budget.Deferred), gate.job("different"):
                self.fail("shared deadline expired")
            self.assertEqual(gate.completed, 2)
        for kw in (dict(budget_seconds=0), dict(budget_seconds=True), dict(deadline_unix=-1)):
            with self.assertRaises(ValueError):
                budget.Budget(**kw)

    def test_expired_budget_will_not_open_a_provider_or_launch_replay(self):
        stream = StringIO()
        with self.assertRaises(budget.Deferred):
            sweep.run(_small(), self.fail, stream, deadline_unix=1)
        self.assertEqual(json.loads(stream.getvalue())["status"], "DEFERRED_BUDGET")
        with self.assertRaises(ValueError):
            list(sweep.summary(_small(), stream.getvalue().splitlines()))
        with TemporaryDirectory() as tmp, redirect_stderr(StringIO()), patch.object(matrix.subprocess, "run") as launch:
            out = Path(tmp) / "test"
            code = matched.main(["run", "--case", "screen", "--config", "private", "--consumer-id", "a",
                                 "--owner-id", "b", "--deployment-manifest", "site", "--evidence-key-file", "key",
                                 "--deadline-unix", "1", "--out", str(out)])
            self.assertEqual(code, 75)
            launch.assert_not_called()
            self.assertEqual(budget.inspect(out)["completed"], 0)

    def test_resume_accepts_only_intact_checks_from_same_trial_and_site(self):
        clock, launched = [0], []

        def replay(cmd, env, stdout):
            path = Path(cmd[cmd.index("--output") + 1])
            phase, arm = path.stem.split("-")
            launched.append(path.stem)
            p = json.loads((path.parent / "plan.json").read_bytes())
            row, _ = _capture(p, phase, arm)
            row["layer_trace_enabled"] = False
            row["provenance"]["client_id"] = "b" * 64
            self.assertEqual(row["capture_id"], env["HISPARSE_CAPTURE_ID"])
            path.write_text(json.dumps(row))
            clock[0] += 334 if arm == "staged" else 255
            return SimpleNamespace(returncode=0)

        with TemporaryDirectory() as tmp, redirect_stdout(StringIO()) as stdout, redirect_stderr(StringIO()) as stderr, \
                patch.object(budget.time, "monotonic", side_effect=lambda: clock[0]), \
                patch.object(matrix.subprocess, "run", side_effect=replay):
            root = Path(tmp)
            out = root / "trial"
            marker = out / ".resume.json"
            (root / "opts").write_text('{"credential": "private"}')
            (root / "config").write_text(json.dumps(dict(client_options_file=str(root / "opts"))))
            (root / "site").write_text("{}")
            (root / "key").write_bytes(b"k" * 32)
            (root / "work").write_text(json.dumps(dict(requests=1, layers=1, steps=4,
                max_active=1, batch_size=1, cache_warmup_steps=1, decode_writeback=False)))
            args = ["run", "--case", "screen", "--rounds", "1", "--workload", str(root / "work"),
                    "--config", str(root / "config"), "--consumer-id", "a", "--owner-id", "b",
                    "--deployment-manifest", str(root / "site"), "--evidence-key-file", str(root / "key"),
                    "--out", str(out)]
            self.assertEqual(matched.main([*args, "--budget-seconds", "600"]), 75, stderr.getvalue())
            self.assertTrue(json.loads(stderr.getvalue().splitlines()[-1])["resumable"])
            self.assertNotIn("private", marker.read_text())
            plan = (out / "plan.json").read_bytes()
            resume = [*args, "--resume", "--budget-seconds", "3600"]
            self.assertEqual(matched.main([*resume, "--rounds", "3"]), 1)
            for path in (root / "site", root / "opts", root / "key", out / "check-staged.json"):
                with self.subTest(path=path):
                    original = path.read_bytes()
                    path.write_bytes(b'{"changed":true}' if path.name == "opts" else original + b" ")
                    self.assertEqual(matched.main(resume), 1)
                    path.write_bytes(original)
            with patch.dict(os.environ, CUDA_VISIBLE_DEVICES="different"):
                self.assertEqual(matched.main(resume), 1)
            unexpected = out / "r1-required.json"
            unexpected.write_text("{}")
            self.assertEqual(matched.main(resume), 1)
            unexpected.unlink()
            self.assertEqual(matched.main([*resume, "--budget-seconds", "300"]), 75)
            self.assertEqual(launched, ["check-staged", "check-required"])
            self.assertEqual(matched.main(resume), 0, stderr.getvalue())
            self.assertEqual(json.loads(stdout.getvalue())["status"], "EXPLORATORY_ONLY")
            self.assertEqual((out / "plan.json").read_bytes(), plan)
            self.assertFalse(marker.exists())
            self.assertEqual(matched.main(resume), 1)
            self.assertEqual(launched, ["check-staged", "check-required", "r1-staged", "r1-required"])

            # A break between timed arms would invalidate their pairing.
            out = root / "partial"
            self.assertEqual(matched.main([*args[:-1], str(out), "--budget-seconds", "950"]), 75)
            self.assertFalse((out / ".resume.json").exists())
            self.assertTrue((out / "r1-staged.json").is_file())

    def test_shortened_plan_and_exploratory_comparison(self):
        screen = matched.plan("screen", rounds=1)
        self.assertEqual(len(screen["jobs"]), 4)
        self.assertEqual(screen["workload"]["steps"], 20)
        self.assertEqual(screen["workload"]["context_rows"], 512)
        self.assertIn("--decode-writeback", matrix.flags(screen, "r1", "staged"))
        self.assertEqual(screen["policies"]["required"]["env"][matched.TAIL], 65536)
        self.assertEqual(screen, matrix.plan("screen", arms=matched.PAIR, rounds=1))
        p = dict(matched.plan("screen", workload=dict(requests=1, layers=1, steps=4,
                     max_active=1, batch_size=1, cache_warmup_steps=1, decode_writeback=False),
                     rounds=1), trial_id="d" * 32)
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "plan.json").write_text(json.dumps(p))
            (root / "check-required.json").write_text("{")
            for phase, arm in p["jobs"]:
                row, _ = _capture(p, phase, arm)
                row["layer_trace_enabled"] = False
                row["provenance"]["client_id"] = "b" * 64
                path = root / f"{phase}-{arm}.json"
                if (phase, arm) == ("check", "staged"):
                    data = dict(row["data"], onload_ns=1000000, verification_ns=125000,
                                decode_written_bytes=256, decode_committed_bytes=4096)
                    path.write_text(json.dumps(dict(row, data=data)))
                    report = budget.inspect(root)
                    self.assertEqual(report["unpriced_jobs"], {"required": 2})
                    self.assertEqual(report["completed"], 1)
                    self.assertEqual(report["captures"][0]["onload_s"], .001)
                    self.assertEqual(report["captures"][0]["verification_s"], .000125)
                    self.assertEqual(report["captures"][0]["verified_attention_outputs"], 4)
                    self.assertEqual(report["captures"][0]["committed_over_new_kv"], 16)
                path.write_text(json.dumps(row))
            report = matched.review(root)
            self.assertIn("screening_only", report["exclusions"])
            self.assertEqual(report["status"], "EXPLORATORY_ONLY")
            self.assertIn("onload_p50_ms", report["paired_changes"]["staged->required"])
            self.assertNotIn("p99", json.dumps(report["medians"]))
            self.assertEqual(budget.inspect(root)["pending_jobs"], {})

    def test_single_arm_or_paired_settings_without_extra_replays(self):
        for selector, expected in ((["--pair"], matched.PAIR), (["--only", "staged"], ("staged",))):
            with TemporaryDirectory() as tmp:
                out = Path(tmp) / "settings"
                with patch.object(sys, "argv", ["settings", "exact-batch", "--out", str(out),
                                                "--tail", "65536", *selector]):
                    r9_lease_matrix.main()
                policies = json.loads((out / "policies.json").read_bytes())
                self.assertEqual(set(policies), set(expected))
                self.assertTrue(json.loads((out / "workload.json").read_bytes())["decode_writeback"])
                matrix.plan("screen", arms=expected, policies=policies, rounds=1)

    def test_fast_aggregation_and_staged_probes_do_not_rank_p99(self):
        spec = _small(lists=(1, 4), sges=(1, 4))
        stream = StringIO()
        sweep.run(spec, _Site, stream)
        items = list(sweep.summary(spec, stream.getvalue().splitlines()))
        self.assertTrue(all("p50_ns" in r and "p99_ns" not in r and r["exploratory"] for r in items))
        self.assertNotIn("p99_ratio_median", json.dumps(items))
        with TemporaryDirectory() as tmp, redirect_stderr(StringIO()), redirect_stdout(StringIO()):
            file = Path(tmp) / "results"
            code = staged.main(["--study", "screen", "--warmup", "1", "--iterations", "2",
                                "--budget-seconds", "20", "--output", str(file)])
            self.assertEqual(code, 0)
            reports = [json.loads(line) for line in file.read_text().splitlines()]
            self.assertEqual({(r["acquire_pages"], r["submit_pages"]) for r in reports},
                             {(2, 2), (28, 2), (28, 28)})
            self.assertTrue(all(r["exploratory"] and "p99" not in r["wall_ns"] for r in reports))
            self.assertEqual(len({r["output_sha256"] for r in reports}), 1)
