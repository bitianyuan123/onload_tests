from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from . import onload_pair_screen as pair


def capture(mode):
    done = mode == "required"
    latency = 75 if done else 100
    metrics = {group: {k: dict(n=n, p50=latency, p99=300) for k in ("call_ns", "wall_ns", "thread_cpu_ns")}
               for group, n in (("all", 5), ("hot", 3), ("cold", 2))}
    return dict(status="verified", cleanup="purged", all_hit_unchanged=True, group_refs=True,
                capabilities=dict(route=mode, backend="datasystem", device="cuda",
                                  intervals="owner" if done else "packed"),
                trace=dict(steps=5, pattern="mixed"), steps=metrics, output_sha256="0" * 64,
                unique_source_bytes=5 * 9216, selected_bytes=5 * 13824, cold_group_bytes=123,
                planned_source_bytes=123, measured_source_bytes=123,
                publication_ns=1000, admission_ns=2000, release_ns=500, purge_ns=500)


class OnloadPairScreenTest(TestCase):
    def test_refuses_incomplete_unmatched_and_fallback(self):
        rows = {mode: capture(mode) for mode in ("staged", "required")}
        with self.assertRaises(ValueError):
            pair.review({"required": rows["required"]})
        for key, value in (("output_sha256", "1" * 64), ("cleanup", "held"), ("selected_bytes", 1),
                           ("capabilities", rows["staged"]["capabilities"]), ("all_hit_unchanged", False)):
            with patch.dict(rows["required"], {key: value}), self.assertRaises(ValueError):
                pair.review(rows)
        for key, value in (("n", 3), ("p50", 0), ("p50", float("nan"))):
            with patch.dict(rows["staged"]["steps"]["cold"]["wall_ns"], {key: value}), self.assertRaises(ValueError):
                pair.review(rows)

    def test_two_processes_same_trace_reverse_order_and_expired_budget(self):
        def fake(command, stdout):
            mode = command[command.index("--mode") + 1]
            self.assertEqual(command[command.index("--config") + 1], mode + ".json")
            self.assertEqual(command[command.index("--steps") + 1], "5")
            stdout.write(json.dumps(capture(mode)).encode())
            return SimpleNamespace(returncode=0)

        with TemporaryDirectory() as tmp, patch.object(pair.subprocess, "run", side_effect=fake) as run, \
                redirect_stderr(StringIO()), redirect_stdout(StringIO()):
            opts = ["--staged", "staged.json", "--required", "required.json", "--steps", "5", "--reverse"]
            root = Path(tmp)
            self.assertEqual(pair.main(opts + ["--out", str(root / "late"), "--deadline-unix", "1"]), 75)
            run.assert_not_called()
            self.assertEqual(pair.main(opts + ["--out", str(root / "ok")]), 0)
            self.assertEqual(run.call_count, 2)
            report = json.loads((root / "ok" / "summary.json").read_bytes())
            self.assertEqual(report["order"], ["required", "staged"])
            self.assertEqual(report["required_over_staged_p50"]["cold"], .75)
            self.assertFalse(report["physical_transport_verified"])
            self.assertNotIn("p99", json.dumps(report))
            run.side_effect = None
            run.return_value = SimpleNamespace(returncode=77)
            self.assertEqual(pair.main(opts + ["--out", str(root / "missing")]), 77)
            self.assertFalse((root / "missing" / "summary.json").exists())
