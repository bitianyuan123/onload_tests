import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import numpy as np

from onload_tests.replay import execute, parser


def run(*argv):
    return execute(parser(argv).parse_args(argv))


class TestReplayCommand(unittest.TestCase):
    def test_echoes_capture_identity_in_actual_replay(self):
        with patch.dict("os.environ", HISPARSE_CAPTURE_ID="test-capture"):
            result = run("--backend", "local", "--requests", "1", "--steps", "1", "--layers", "1")
        self.assertEqual(result["capture_id"], "test-capture")
        self.assertNotEqual(result["capture_id"], result["run_id"])

    def test_capacity_plan_never_opens_workers(self):
        result = run("--case", "capacity-10g", "--backend", "datasystem", "--describe")
        self.assertEqual(result["status"], "PLAN")
        self.assertEqual(result["request_kv_bytes"], 10 * 1024 ** 3)

    def test_replay_same_recording_under_both_backends(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            rows = np.zeros((3, 3, 2, 4), dtype=np.int32)
            rows[..., :] = [1, 3, 3, 0]
            rows[:, 1, :, :] = [6, 1, 1, 4]
            np.save(path / "rows.npy", rows)
            (path / "arrivals.json").write_text(json.dumps([0, 0, 0]))
            args = ("--requests", "3", "--steps", "3", "--pattern", "recorded",
                    "--row-trace", str(path / "rows.npy"), "--arrival-offsets", str(path / "arrivals.json"),
                    "--ttft-slo-ms", "1e6", "--tpot-slo-ms", "1e6", "--io-workers", "2")
            local = run("--backend", "local", "--max-active", "1", *args)
            pooled = run("--backend", "fixture", "--max-active", "3", *args)
        self.assertEqual(local["capacity"]["trace_id"], pooled["capacity"]["trace_id"])
        for result in (local, pooled):
            self.assertEqual(result["data"]["miss_rows"], 30)
            self.assertEqual(result["data"]["verified_attention_outputs"], 18)
            self.assertEqual(result["replay"]["slo"]["met_requests"], 3)
        self.assertEqual(local["data"]["peak_local_source_bytes"], local["request_kv_bytes"])
        self.assertEqual(pooled["data"]["peak_local_source_bytes"], 0)
        self.assertEqual(pooled["data"]["peak_pool_source_bytes"], 3 * pooled["request_kv_bytes"])

    def test_single_token_has_no_tpot_slo(self):
        with self.assertRaisesRegex(ValueError, "two steps"):
            run("--steps", "1", "--ttft-slo-ms", "100", "--tpot-slo-ms", "50")
