import json
from pathlib import Path
import tempfile
import unittest

from . import field_archive, residency_audit as audit, residency_matrix as matrix
from .test_residency_breakdown import _capture


class AuditTests(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name)
        for diagnostic, name in ((False, "plain"), (True, "trace")):
            folder = self.root / name
            folder.mkdir()
            p = dict(matrix.plan("smoke", arms=["staged"], diagnostic=diagnostic, rounds=1, workload=dict(
                requests=1, layers=1, steps=4, max_active=1, batch_size=1, topk=1, pattern="controlled",
                miss_count=1)), trial_id=("d" if diagnostic else "e") * 32)
            (folder / "plan.json").write_text(json.dumps(p))
            for phase, arm in p["jobs"]:
                row, events = _capture(p, phase, arm)
                row["layer_trace_enabled"] = diagnostic
                row["run_id"] += name
                row["data"].update(attention_batches=4, attention_ns=80, onload_ns=320, publish_ns=500000,
                                   release_pool_ns=1000000)
                row["replay"].update(decode_active_s=.003, decode_active_tokens_per_s=4/.003,
                                     tokens_per_s=4/.0045)
                stem = folder / f"{phase}-{arm}"
                stem.with_suffix(".json").write_text(json.dumps(row))
                if diagnostic:
                    with stem.with_suffix(".jsonl").open("w") as f:
                        for event in events:
                            f.write(json.dumps(dict(event, run_id=row["run_id"])) + "\n")
        plan = self.root / "selection.json"
        self.review = self.root / "review"
        field_archive.make_plan(plan, ["plain", "trace"])
        field_archive.build(plan, self.review)
        self.receipt = self.root / "final" / "archive-verify.json"
        self.receipt.parent.mkdir()
        sha = field_archive.digest((self.review / "manifest.json").read_bytes())
        self.receipt.write_text(json.dumps(dict(manifest_sha256=sha, mode="verify", status="LOCAL_REVIEW")))

    def test_separate_wall_active_steady_and_traced(self):
        for path in self.review.glob("*"):
            path.write_bytes(path.read_bytes().replace(b"\n", b"\r\n"))
        info = audit.audit(self.root, detail=True)
        self.assertTrue(info["receipt_matched"])
        self.assertEqual(list(info["timing"]), [2])
        m = info["summaries"][0]["median"]
        self.assertAlmostEqual(m["active_tps"], 4/.003)
        self.assertAlmostEqual(m["whole_tps"], 4/.0045)
        self.assertAlmostEqual(m["sync_publish_release_pct"], 100/3)
        self.assertEqual(m["steady_batch_tps"], 800)
        tail = info["diagnostics"][4]["longest"]
        self.assertAlmostEqual(tail["ms"], 1.5)
        self.assertEqual(tail["first_line"], 8)
        self.assertNotIn("/private/", json.dumps(info))

    def test_reject_file_and_receipt_drift(self):
        p = self.review / "samples-01.jsonl"
        p.write_bytes(p.read_bytes() + b"\n")
        with self.assertRaisesRegex(ValueError, "content mismatch"):
            audit.audit(self.root)
        self.receipt.write_text('{"manifest_sha256":"bad"}')
        with self.assertRaisesRegex(ValueError, "receipt"):
            audit.audit(self.root)

    def test_reject_tail_sampling_even_without_receipt(self):
        self.receipt.unlink()
        p = self.review / "sources.jsonl"
        rows = list(map(json.loads, p.read_text().splitlines()))
        rows[0]["population"] += 1
        p.write_text("".join(json.dumps(r) + "\n" for r in rows))
        manifest = self.review / "manifest.json"
        m = json.loads(manifest.read_bytes())
        m["files"][p.name] = field_archive.inventory(p)
        manifest.write_text(json.dumps(m))
        with self.assertRaisesRegex(ValueError, "subsampled"):
            audit.audit(self.root)

    def test_reject_missing_chunk_or_changed_quantile(self):
        chunks = [dict(request_id=0, first_step=0, arrival_ms=0, previous_ms=0, token_ms=[1, 2]),
                  dict(request_id=0, first_step=3, arrival_ms=0, previous_ms=2, token_ms=[3, 4])]
        run = json.loads((self.review / "runs.jsonl").read_text().splitlines()[1])
        with self.assertRaisesRegex(ValueError, "discontinuous"):
            audit._tokens(chunks, run)
        chunks[1]["first_step"] = 2
        with self.assertRaisesRegex(ValueError, "quantile"):
            audit._tokens(chunks, run)

    def test_incremental_archive_reconciles_writeback_duration_rows_and_quantiles(self):
        stem = self.root / "trace" / "r1-staged"
        raw = json.loads(stem.with_suffix(".json").read_text())
        raw["decode_writeback"] = True
        raw["data"].update(decode_written_rows=4, decode_writeback_ns=48)
        raw["data"]["residency_timings"]["writeback_ns"] = dict(p50=13, p95=14.8, p99=14.96)
        run = field_archive.run_summary(raw)
        trace = stem.with_suffix(".jsonl")
        rows = list(map(json.loads, trace.read_text().splitlines()))
        for i, event in enumerate(rows[1::2]):
            event["writeback_ns"] = 9 + 2 * i
        trace.write_text("".join(json.dumps(r) + "\n" for r in rows))
        layers = []
        field_archive.layer_rows(trace, {}, raw, lambda score, sample: layers.append(sample))
        intervals = {(0, 3): (3, 4.5)}
        tail = audit._diagnostics(run, layers, intervals)["longest"]
        self.assertAlmostEqual(tail["writeback_ms"], 15 / 1e6)
        self.assertAlmostEqual(tail["other_ms"], 1.5 - (10 + 80 + 20 + 15) / 1e6)
        run["runtime"]["decode_writeback"] = False
        with self.assertRaisesRegex(ValueError, "evidence mismatch"):
            audit._diagnostics(run, layers, intervals)
        run["runtime"]["decode_writeback"] = True
        run["counters"]["decode_written_rows"] += 1
        with self.assertRaisesRegex(ValueError, "totals"):
            audit._diagnostics(run, layers, intervals)
        run["counters"]["decode_written_rows"] -= 1
        layers[0]["writeback_ns"] += 1
        with self.assertRaisesRegex(ValueError, "totals"):
            audit._diagnostics(run, layers, intervals)
        layers[-1]["writeback_ns"] -= 1
        with self.assertRaisesRegex(ValueError, "quantile"):
            audit._diagnostics(run, layers, intervals)
        del layers[-1]["writeback_ns"]
        with self.assertRaisesRegex(ValueError, "evidence mismatch"):
            audit._diagnostics(run, layers, intervals)

    def test_multiple_slow_layers_count_once_per_burst(self):
        ts = (11, 23, 40, 286)
        durations = (11, 11, 1, 11)
        rows = [dict(requests=[[0, i, 1]], attention_ns=d*10**6, layer=0, start_ns=(t-d)*10**6,
                     end_ns=t*10**6, onload_ns=0, verification_ns=0, planning_ns=0,
                     selected_onload_bytes=0, line=2*(i+1)) for i, (t, d) in enumerate(zip(ts, durations))]
        run = dict(counters=dict(attention_batches=4, onload_ns=0, attention_ns=34*10**6, selected_onload_bytes=0),
                   workload=dict(layers=1), policy=dict(warmup_steps=1),
                   stage=dict(samples=3, attention_ns=dict(p50=11_000_000), onload_ns=dict(p50=0)))
        stats = audit._diagnostics(run, rows, {(0, 3): (40, 286)})
        self.assertEqual(stats["bursts"], 2)
        self.assertEqual(stats["slow_layers"], 3)
        self.assertEqual(stats["median_gap_ms"], 275)


if __name__ == "__main__":
    unittest.main()
