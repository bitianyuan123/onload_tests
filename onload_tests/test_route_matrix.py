from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from onload_tests import replay, route_matrix as matrix
from onload_tests.test_route_compare import capture


def observed(cell, phase, mode):
    expected = matrix.specification(cell)
    work = expected["workload"]
    record = capture(mode, rep="check" if phase == "check" else int(phase[1:]), verified=phase == "check")
    run = record["run"]
    run["provenance"]["evidence_gaps"] = []
    for field in ("shape", "workload", "request_kv_bytes", *matrix.SCHEDULER_FIELDS):
        run[field] = expected[field]
    run["data"]["created_object_bytes"] = work["requests"] * run["request_kv_bytes"]
    tokens = work["requests"] * work["steps"]
    batches = tokens // run["batch_size"]
    misses = work["requests"] * work["layers"] * (work["topk"] + (work["steps"] - 1) * work["miss_count"])
    selected = misses * expected["selected_row_bytes"]
    run["data"].update(miss_rows=misses, selected_onload_bytes=selected, max_live_requests=run["max_active"],
                       attention_batches=batches * work["layers"],
                       verified_attention_outputs=tokens * work["layers"] if phase == "check" else 0)
    run["data"]["transfer"]["read_selected_bytes"] = selected
    if mode == "staged":
        run["data"]["sdk"]["materialized_bytes"] = selected * 4
    count = work["requests"] * work["layers"]
    run["replay"]["miss_histogram_by_step"] = [{str(work["topk"]): count}] + [
        {str(work["miss_count"]): count} for _ in range(work["steps"] - 1)]
    run["replay"]["batches_by_size"] = {str(run["batch_size"]): batches}
    for row in run["replay"]["per_request"]:
        row["token_ms"] = list(range(1, work["steps"] + 1))
    run["capacity"].update(observed_peak_active=run["max_active"], generated_tokens=tokens)
    return record


class TestRouteMatrix(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.out = Path(temp.name) / "port 0"

    def run_args(self, phase="check", mode="staged", cell="split", action="run"):
        phase_args = ["--phase", phase] if action == "run" else []
        return [action, "--out", str(self.out), "--cell", cell, *phase_args, "--mode", mode,
                "--config", "A config.json", "--owner-id", "B", "--consumer-id", "A", "--environment-id", "b089",
                "--cgroup", "/sys/fs/cgroup/field-test", "--a-worker-pid", "7",
                "--deployment-manifest", "deployment.json", "--evidence-key-file", "key"]

    def cli(self, args):
        output, error = StringIO(), StringIO()
        with redirect_stdout(output), redirect_stderr(error):
            rc = matrix.main(args)
        return rc, output.getvalue(), error.getvalue()

    def test_plan_without_third_party_packages(self):
        answer = subprocess.check_output([sys.executable, "-S", "-m", "onload_tests.route_matrix", "plan"])
        plan = json.loads(answer)
        self.assertEqual(plan["captures_per_cell"], 8)
        self.assertEqual(plan["order"][4:6], [{"phase": "r2", "mode": "required"}, {"phase": "r2", "mode": "staged"}])
        self.assertEqual({c["shape"]["layout"] for c in plan["cells"]},
                         {"split-kv", "linear", "padded", "plane-major", "head-major"})
        self.assertEqual(len(plan["cells"]), len(matrix.CELLS))

    def test_generated_commands_agree_with_real_replay_describe(self):
        for cell in matrix.CELLS:
            with self.subTest(cell=cell):
                rc, out, _ = self.cli([*self.run_args("r2", "required", cell), "--ttft-slo-ms", "30",
                                       "--tpot-slo-ms", "5", "--print-command"])
                self.assertEqual(rc, 0)
                flags = shlex.split(out)
                start = flags.index("onload_tests.replay") + 1
                cli_args = [*flags[start:], "--describe"]
                args = replay.parser(cli_args).parse_args(cli_args)
                self.assertEqual((args.mode, args.verify, args.ttft_slo_ms, args.tpot_slo_ms),
                                 ("required", False, 30., 5.))
                actual = replay.execute(args)
                expected = matrix.specification(cell)
                for name in ("shape", "workload", "request_kv_bytes", *matrix.SCHEDULER_FIELDS):
                    self.assertEqual(actual[name], expected[name])
                from onload_tests.replay_kv import KVShape
                self.assertEqual(KVShape(**actual["shape"]).max_object_bytes, expected["source_object_bytes"])
        self.assertFalse(self.out.exists())
        self.assertEqual(self.cli([*self.run_args(), "--ttft-slo-ms", "1", "--print-command"])[0], 2)

    def test_wide_cells_deliver_the_same_payload_with_different_source_granularity(self):
        a, b = (matrix.specification(c) for c in ("wide-cold", "wide-one-page"))
        self.assertEqual(a["workload"], b["workload"])
        self.assertEqual({**a["shape"], "page_rows": 256}, b["shape"])
        self.assertEqual((a["source_object_bytes"], b["source_object_bytes"]), (256 << 10, 1 << 20))
        for case in (a, b):
            self.assertEqual((case["request_kv_bytes"], case["initial_selected_bytes_per_request_layer"]),
                             (2 << 20, 256 << 10))
        cell = "wide-one-page"
        target = matrix.capture_path(self.out, cell, "r1", "staged")
        target.parent.mkdir(parents=True)
        record = observed(cell, "r1", "staged")
        target.write_text(json.dumps(record))
        with self.assertRaisesRegex(ValueError, "one source lease"):
            matrix.read_capture(self.out, cell, "r1", "staged")

    def test_capture_once_preserves_existing_and_failed_runs(self):
        record = observed("split", "check", "staged")
        with patch.object(matrix.replay_pressure, "capture", return_value=record) as fake:
            rc, output, _ = self.cli(self.run_args())
            self.assertEqual((rc, json.loads(output)["status"]), (0, "CAPTURED"))
            first = matrix.capture_path(self.out, "split", "check", "staged").read_bytes()
            self.assertEqual(self.cli(self.run_args())[0], 2)
            self.assertEqual(first, matrix.capture_path(self.out, "split", "check", "staged").read_bytes())
            fake.assert_called_once()
        record["evidence_gaps"].append("A worker not counted")
        with patch.object(matrix.replay_pressure, "capture", return_value=record):
            rc, output, _ = self.cli(self.run_args(cell="head-major"))
            self.assertEqual(rc, 2)  # mislabeled workload
        with patch.object(matrix.replay_pressure, "capture", return_value={"returncode": 1, "evidence_gaps": []}):
            rc, _, error = self.cli(self.run_args(mode="required"))
            self.assertEqual((rc, json.loads(error)["status"]), (1, "FAILED"))
            self.assertTrue(matrix.capture_path(self.out, "split", "check", "required").exists())

    def test_diagnose_forwards_selected_cell_and_keeps_separate_traces(self):
        cell = "diagnostic-fixture"
        overrides = dict(requests=2, steps=3, layers=1, context_rows=16, hot_rows=4,
                         page_rows=4, heads=1, head_dim=4, topk=2, miss_count=1,
                         batch_size=1, max_active=2, io_workers=1)

        def cpu_capture(group, workers, command, environment, arm, *, local_client_only):
            self.assertEqual((group, workers, environment, arm, local_client_only),
                             (Path("/sys/fs/cgroup/field-test"), [7], "b089", "pool-low", False))
            self.assertEqual(command[:3], [sys.executable, "-m", "onload_tests.replay"])
            flags = command[3:]
            args = replay.parser(flags).parse_args(flags)
            self.assertEqual((args.backend, args.device, args.mode, args.config, args.owner_id, args.consumer_id,
                              args.verify, args.ttft_slo_ms, args.tpot_slo_ms),
                             ("datasystem", "cuda", "required", Path("A config.json"), "B", "A", False, 25, 4))
            for name, value in matrix.parameters(cell).items():
                self.assertEqual(getattr(args, name), value)
            self.assertEqual(args.layer_trace.name, "layers.jsonl")
            self.assertEqual(args.layer_trace.parent.parent, self.out / "diagnostics")
            args.backend, args.device, args.mode = "fixture", "cpu", None
            args.owner_id = args.consumer_id = args.config = None
            args.deployment_manifest = args.evidence_key_file = None
            record = capture("required", rep=1, requests=2)
            record["run"] = replay.execute(args)
            record["run"]["capture_id"] = record["capture_id"]
            record["evidence_gaps"] = ["CPU fixture"]
            return record

        args = self.run_args(mode="required", cell=cell, action="diagnose")
        args += ["--ttft-slo-ms", "25", "--tpot-slo-ms", "4"]
        timing = matrix.capture_path(self.out, cell, "r1", "required")
        timing.parent.mkdir(parents=True)
        timing.write_bytes(b"independent timing capture")
        traces = {}
        with (patch.dict(matrix.CELLS, {cell: ("test", overrides)}),
              patch.object(matrix.replay_pressure, "capture", side_effect=cpu_capture)):
            for _ in range(2):
                rc, stdout, stderr = self.cli(args)
                self.assertEqual(rc, 0, stderr)
                result = json.loads(stdout)
                self.assertEqual(result["status"], "DIAGNOSTIC")
                self.assertIn("CPU fixture", result["evidence_gaps"])
                directory = Path(result["directory"])
                self.assertNotIn(directory, traces)
                raw = json.loads((directory / "capture.json").read_text())["run"]
                self.assertTrue(raw["layer_trace_enabled"])
                trace = (directory / "layers.jsonl").read_bytes()
                self.assertEqual({json.loads(row)["run_id"] for row in trace.splitlines()}, {raw["run_id"]})
                traces[directory] = trace
                for metric in ("itl", "ttft"):
                    tails = json.loads((directory / f"{metric}.json").read_text())
                    self.assertEqual((tails["metric"], tails["completed_layers"]), (metric, 6))
                    self.assertTrue(tails["tails"])
        for directory, original in traces.items():
            self.assertEqual((directory / "layers.jsonl").read_bytes(), original)
        self.assertEqual(timing.read_bytes(), b"independent timing capture")

    def test_diagnose_keeps_failed_capture_without_writing_tail_reports(self):
        args = self.run_args(action="diagnose")
        with (patch.object(matrix.replay_pressure, "capture", return_value={"returncode": 1}),
              patch.object(matrix.replay_diagnose, "diagnose") as attribute):
            rc, stdout, _ = self.cli(args)
        result = json.loads(stdout)
        self.assertEqual((rc, result["status"]), (1, "FAILED"))
        dest = Path(result["capture"])
        self.assertEqual(json.loads(dest.read_text()), {"returncode": 1})
        self.assertFalse((dest.parent / "itl.json").exists())
        self.assertFalse((dest.parent / "ttft.json").exists())
        attribute.assert_not_called()

    def test_comparison_requires_the_planned_cell_and_all_eight_captures(self):
        cell = "split"
        dest = self.out / cell
        dest.mkdir(parents=True)
        args = ["summarize", "--out", str(self.out), "--cell", cell]
        self.assertEqual(self.cli(args)[0], 2)
        for phase in matrix.PHASES:
            for mode in matrix.MODES:
                matrix.capture_path(self.out, cell, phase, mode).write_text(json.dumps(observed(cell, phase, mode)))
        rc, output, _ = self.cli(args)
        self.assertEqual((rc, json.loads(output)["status"]), (0, "MATCHED_ROUTE_REPLAY"))
        target = matrix.capture_path(self.out, cell, "r3", "staged")
        original = observed(cell, "r3", "staged")
        original["evidence_gaps"].append("missing scope evidence")
        target.write_text(json.dumps(original))
        rc, output, _ = self.cli(args)
        self.assertEqual((rc, json.loads(output)["status"]), (77, "FUNCTIONAL_ONLY"))
        hist = original["run"]["replay"]["miss_histogram_by_step"]
        hist[0], hist[1] = hist[1], hist[0]
        target.write_text(json.dumps(original))
        self.assertIn("controlled miss", self.cli(args)[2])
        dest.rename(self.out / "cold")
        self.assertIn("differs from the planned cell", self.cli([*args[:-1], "cold"])[2])


if __name__ == "__main__":
    unittest.main()
