import contextlib
from hashlib import sha256
import io
import json
from pathlib import Path
import tempfile
import unittest

from . import lab_campaign, lab_review, lab_staged, lab_v3_audit as audit
from .lab_worker import _WORKER


def _save(file, data):
    file.write_text(json.dumps(data, allow_nan=False) + "\n")


def _run(path, name, run):
    path.mkdir(parents=True)
    rows = []
    for i in range(128):
        step = i+1
        wall = 20_000_000 if i == 0 else 840_000
        add = 0
        if step % 4 == 0:
            add = 8_000 if name == "hbm" else 860_000
            if step == 4:
                add = 10_000_000
        start = (run * 1000 + i + 1) * 100_000_000
        rows.append(dict(step=step, ordinal=i, warmup=False, start_ns=start, end_ns=start+wall,
                         write_begin_ns=start-add, wall_ns=wall, thread_cpu_ns=500, incremental_write_ns=add,
                         resolve_submit_ns=100, plan_export_ns=100, onload_ns=500, attention_and_drain_ns=wall-700,
                         output_sha256=f"{i:064x}", misses=1, newest=0, pages=1, metrics={}))
    worker = dict(worker_revision=_WORKER, registered=False, model_loaded=False, active_layers=1,
                  full_calls=256 if name == "hbm" else 128, hot_calls=0 if name == "hbm" else 128,
                  attention="torch_reference", resolver="reference_plan",
                  decode_sha256="29134bb907d90c94473f1c5ab0ffa1477b70169a993c99787256b83abc67ca01",
                  worker_manifest_sha256="995c1eacf78d13e38483b88f70153710f7046f3abc1969984842f1dd9f086f0f")
    summary = dict(lab_staged._summarize(rows), worker=worker, status="VERIFIED", arm=name, device="cpu",
                   sequence="decode", warmup=0, quantile="nearest_rank", timing="end_sync", route="memory",
                   diagnostic=False, inputs={"private": "SENSITIVE"}, lab=audit.LAB_HEAD, vllm=audit.VLLM_HEAD,
                   native_libraries={}, resolver="reference_plan", attention="torch_reference", placement=None,
                   client=None, export=None, env={}, pack_reuse_bytes=0, history_ns=123, release_ns=111,
                   pipeline="sync", tile_pages=8, tail_mode="commit", seal_every=0,
                   critical_path_ns=sum(r["wall_ns"] + r["incremental_write_ns"] for r in rows),
                   later_steps=lab_staged._summarize(rows[1:]))
    _save(path / "summary.json", summary)
    (path / "steps.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))


class V3AuditTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        names = ["hbm", "pinned"]
        orders = lab_campaign.plan(names, 2)
        config = dict(orders=orders, fixture=True, driver_sha256="0"*64, sequence="decode", steps=128,
                      tile_pages=8, diagnose=False, fence=False, ablate=None, policy="exact",
                      flags={name: lab_campaign.cases()[name] for name in names},
                      variants={name: [name, {}] for name in names})
        _save(self.root / "schedule.json", config)
        for i, order in enumerate(orders):
            subdir = self.root / f"r{i:03d}"
            for name in order:
                _run(subdir / name, name, i)
            _save(subdir / "comparison.json", lab_review.compare([subdir / name for name in order]))
        self.report = lab_campaign.report(self.root, orders)
        _save(self.root / "paired.json", self.report)

    def test_with_write_is_a_per_step_sum_and_claim_is_arm_specific(self):
        source = sha256((self.root / "paired.json").read_bytes()).hexdigest()
        result = audit.audit(self.root, case="pinned", reported_us=848, paired_sha256=source)
        self.assertTrue(result["archive_digest_checked"])
        self.assertEqual((result["active_samples_per_case"], result["nearest_rank"]), (254, 252))
        self.assertEqual(result["cases"]["pinned"]["pooled_p99_ns"],
                         dict(onload=500, wall=840000, with_write=1700000))
        self.assertEqual(result["cases"]["pinned"]["per_round_p99_ns"]["with_write"], [1700000]*2)
        self.assertEqual(result["cases"]["pinned"]["with_write_example"]["incremental_write_ns"], 860000)
        self.assertEqual(result["claim"]["matching_cases"], ["hbm"])
        self.assertFalse(result["claim"]["agrees_within_half_us"])
        self.assertNotIn("SENSITIVE", json.dumps(result))
        self.assertNotIn(str(self.root), json.dumps(result))

    def test_csv_rounds_are_checked_independently(self):
        csv = self.root / "rounds.csv"
        columns = audit.archive._METRICS
        lines = ["# ns", "group,arm,round," + ",".join(columns)]
        for name, case in self.report["cases"].items():
            for i, row in enumerate(case["rounds"]):
                lines.append(f"final,{name},{i}," + ",".join(str(int(row[k[:-3]])) for k in columns))
        csv.write_text("\n".join(lines))
        self.assertIn("rounds_csv_sha256", audit.audit(self.root, rounds_csv=csv))
        csv.write_text(csv.read_text().replace("1700000", "1700001"))
        with self.assertRaisesRegex(audit.AuditError, "CSV timing"):
            audit.audit(self.root, rounds_csv=csv)

    def test_truncation_duplicate_and_wrong_arm_are_rejected(self):
        path = self.root / "r001" / "hbm"
        first = self.root / "r000" / "hbm"
        steps = path / "steps.jsonl"
        source = steps.read_bytes()
        steps.write_bytes(source.splitlines(keepends=True)[0])
        with self.assertRaisesRegex(audit.AuditError, "decode steps"):
            audit.audit(self.root)
        steps.write_bytes((first / "steps.jsonl").read_bytes())
        with self.assertRaisesRegex(audit.AuditError, "identical step files"):
            audit.audit(self.root)
        steps.write_bytes(source)
        (path / "summary.json").write_bytes((path.parent / "pinned" / "summary.json").read_bytes())
        with self.assertRaisesRegex(audit.AuditError, "scheduled Worker"):
            audit.audit(self.root)

    def test_wrong_driver_workload_or_paired_p99_is_rejected(self):
        with self.assertRaisesRegex(audit.AuditError, "digest"):
            audit.audit(self.root, paired_sha256="1"*64)
        with self.assertRaisesRegex(audit.AuditError, "driver"):
            audit.audit(self.root, driver_sha256="1"*64)
        _save(self.root / "paired.json", dict(self.report, workload="0"*64))
        with self.assertRaisesRegex(audit.AuditError, "fingerprint"):
            audit.audit(self.root)
        self.report["candidate_minus_baseline"]["pinned"]["pooled_p99"]["with_write"]["candidate_ns"] = 848000
        _save(self.root / "paired.json", self.report)
        with self.assertRaisesRegex(audit.AuditError, "pooled p99"):
            audit.audit(self.root)

    def test_missing_worker_run_rejected_without_leaking_paths(self):
        (self.root / "r001" / "pinned" / "steps.jsonl").unlink()
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(audit.main(["--root", str(self.root)]), 2)
        self.assertEqual(json.loads(output.getvalue())["status"], "REJECTED")
        self.assertNotIn(str(self.root), output.getvalue())
