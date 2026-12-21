import io
import json
from pathlib import Path
import sys
import tempfile
from unittest import TestCase
from unittest.mock import patch

from . import r9_seal_archive as archive


def _probes(group, workers, receipt, scale):
    for n in range(1, 8):
        r = dict(iteration=n, pages=16, page_bytes=4096, commits=16, verified=16, group=group,
                 workers=workers, data_receipt=receipt, multi_publish=False, write_data_set_keys=16,
                 write_intent_set_keys=16, write_intent_set_calls=16, write_data_set_calls=16,
                 write_intent_verify_calls=16 // group, process_cpu_ns=100, wall_ns=n * scale * 10**6,
                 write_metadata_ns=1000, write_owner_ns=100, site="SECRET")
        if receipt:
            r.update(write_data_receipts=16)
        else:
            r.update(write_receipt_set_keys=16, write_receipt_set_calls=16, write_receipt_verify_calls=16)
        yield r


def _data():
    sections = {f"seals/{name}.jsonl": list(_probes(*args, 1)) for name, args in archive.PROBES.items()}
    sections[archive.AA] = [r for i in (1, 2, 3) for r in _probes(16, 4, True, i)]
    sections[archive.REJECT] = [
        dict(step="multi_attempt", rejected=True, msg_head="SECRET"),
        dict(step="post_reject_counters", commits=0, committed_bytes=0),
        dict(step="readback", ok=True, commits_after_single=4), dict(step="window_drained", window_used=0),
        dict(step="done", namespace="SECRET")]
    selection = sections[archive.SELECTION] = []
    for case in archive.CASES:
        for arm in archive.ARMS:
            speed = 10 if case == "sync" else 12
            selection.append(dict(case=case, arm=arm, kind="medians", tokens_per_s=speed, cpu_ms_per_token=4,
                                  steady_batch_tokens_per_s=14, steady_active_batch_p50_ms=11,
                                  steady_active_batch_p95_ms=12, steady_active_batch_p99_ms=13))
            for i in (1, 2, 3):
                tps = speed + i - 2
                selection.append(dict(case=case, arm=arm, kind="round", file=f"r{i}-{arm}.json",
                                      tokens_per_s=tps, session_wall_ns=5120 * 10**9 // tps + 1))
    for name, (blocks, rounds) in archive.TAILS.items():
        rows = sections[f"replay/{name}-tails.ndjson"] = []
        total, count, top = (1136, 80, 12) if rounds == 3 else (15, 1, 1)
        for block in range(blocks):
            for index, arm in enumerate(archive.ARMS * rounds, 1):
                rows.append(dict(input_index=index, arm=arm, run_index=1, seed=2026, batch_size=4,
                                 page_rows=16, diagnostic=name == "boundary-diag",
                                 intervals=dict(samples=total, p50_ms=2, p99_ms=20),
                                 ordinary=dict(samples=total - count, p50_ms=2, p99_ms=20),
                                 boundary=dict(samples=count, p50_ms=1 + index + block),
                                 slowest_one_percent=dict(samples=top, boundary_min=0, boundary_max=top),
                                 slowest_boundary_count=dict(samples=count, boundary_min=0, boundary_max=count)))
    return sections


def _render(data):
    lines = ["=== ./env/secret ===", "SECRET"]
    for path, records in data.items():
        lines.extend([f"=== ./{path} ===", *map(json.dumps, records), ""])
    return "\r\n".join(lines + ["[SECRET]#"])


class SealArchiveTests(TestCase):
    def test_recomputes_and_redacts(self):
        result = archive.analyze(io.StringIO(_render(_data())))
        self.assertNotIn("SECRET", json.dumps(result))
        self.assertEqual([v["timed_sdk_calls_per_round"] for v in result["probes"].values()], [80, 48, 36, 36, 33])
        self.assertEqual(result["nx16_aa"]["median_wall_ms_by_group"], [4, 8, 12])
        self.assertEqual(result["nx16_aa"]["sample_cv_pct"], 50)
        self.assertEqual(result["selection"]["g4d1"]["staged"]["vs_sync_pct"]["median_tokens_per_s"], 20)
        tails = result["tails"]["seal-final-c"]
        self.assertFalse(tails["case_labels_available"])
        self.assertNotIn("g4d1", json.dumps(tails))
        self.assertEqual([b["staged"]["median_delta_ms"] for b in tails["blocks"]], [2, 3])
        self.assertEqual(tails["blocks"][0]["staged"]["slowest_one_percent"],
                         dict(samples=36, boundary_min=0, boundary_max=36))

    def test_rejects_bad_rounds_and_conflicting_summaries(self):
        for path, index, changes in [
            (archive.AA, 7, {"iteration": 2}), ("seals/original.jsonl", 1, {"write_receipt_verify_calls": 15}),
            ("seals/nx4.jsonl", 1, {"write_confirm_calls": 1}), ("seals/nx4.jsonl", 0, {"page_bytes": 123}),
            (archive.REJECT, 3, {"window_used": 1}), (archive.SELECTION, 1, {"file": "r2-staged.json"}),
            (archive.SELECTION, 1, {"session_wall_ns": 120}), (archive.SELECTION, 0, {"tokens_per_s": 12}),
            (archive.SELECTION, 0, {"cpu_ms_per_token": float("nan")}),
            ("replay/seal-final-c-tails.ndjson", 0, {"arm": "required"}),
            ("replay/seal-final-c-tails.ndjson", 2, {"batch_size": True}),
            ("replay/seal-final-c-tails.ndjson", 4, {"boundary": {"samples": 79, "p50_ms": 2}}),
        ]:
            with self.subTest(path=path, index=index, changes=changes), self.assertRaises(ValueError):
                data = _data()
                data[path][index].update(changes)
                archive.analyze(io.StringIO(_render(data)))

    def test_rejects_duplicate_or_missing_data(self):
        data = _data()
        text = _render(data)
        data[archive.AA].pop()
        for bad in (_render(data), text + "\n" + text, text.replace('"pages":', '"pages": 1, "pages":', 1)):
            with self.assertRaises(ValueError):
                archive.analyze(io.StringIO(bad))

    def test_cli_errors_do_not_echo_source(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "SECRET"
            path.write_text("=== ./seals/nx16.jsonl ===\nSECRET")
            with patch.object(sys, "argv", ["tool", str(path)]), patch.object(sys, "stdout", io.StringIO()) as out:
                self.assertEqual(archive.main(), 1)
                self.assertIn("error", json.loads(out.getvalue()))
                self.assertNotIn("SECRET", out.getvalue())
