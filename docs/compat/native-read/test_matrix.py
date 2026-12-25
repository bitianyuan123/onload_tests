"""Controller tests. Endpoint, GPU and timing evidence must come from the field."""

import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import run_matrix


class Matrix(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        cfg = root / "base.json"
        cfg.write_text(json.dumps(dict(namespace="test", integrity_mode="standard", secret="not-a-result")))
        self.args = SimpleNamespace(lab=root, config=cfg, phase="paired", writeback="append",
                                    framework="sglang", device="cuda:0", requests=4,
                                    output=root / "results", native_only=False, trusted_client=True, capture_steps=False)
        environment = patch.dict(os.environ, dict(HS_NATIVE_FRAMEWORK_ROOT="f", HS_NATIVE_SDK_ROOT="s",
                                                  HS_NATIVE_ONLOAD_ROOT="o"), clear=True)
        environment.start()
        self.addCleanup(environment.stop)

    def test_isolated_configs_and_pairs(self):
        self.args.capture_steps = True
        unique = set()
        comparisons = []
        private = []

        def command(argv, **kwargs):
            if "--baseline" in argv:
                comparisons.append(argv)
                return
            path = Path(argv[argv.index("--config") + 1])
            self.assertIn("--capture-steps", argv)
            private.append(path)
            job = json.loads(path.read_text())
            unique.add(job["namespace"])
            self.assertEqual(job["native_read_trusted"], argv[argv.index("--mode") + 1] == "client")
            Path(argv[argv.index("--output") + 1]).write_text('{"status": "pass"}')

        with patch.object(run_matrix.subprocess, "run", command):
            run_matrix.run(self.args)
        self.assertEqual(len(unique), 9)
        self.assertEqual(len(comparisons), 3)
        self.assertFalse(private[0].exists())
        order = json.loads((self.args.output / "order.json").read_text())
        self.assertEqual(order[::3], ["off-1.json", "worker-2.json", "client-3.json"])
        for f in self.args.output.iterdir():
            self.assertNotIn("not-a-result", f.read_text())
        with self.assertRaises(FileExistsError):
            run_matrix.run(self.args)

    def test_no_trust_by_default_or_after_failure(self):
        self.args.phase = "probe"
        self.args.trusted_client = False
        with patch.object(run_matrix.subprocess, "run", side_effect=OSError("probe")) as call:
            with self.assertRaises(OSError):
                run_matrix.run(self.args)
        args = call.call_args.args[0]
        self.assertNotIn("client", args)
        self.assertFalse(Path(args[args.index("--config") + 1]).exists())

    def test_mapping_needs_explicit_comparison(self):
        with patch.dict(os.environ, HISPARSE_DS_MAP_REQUIRED="1"), self.assertRaises(ValueError):
            run_matrix.run(self.args)


if __name__ == "__main__":
    unittest.main()
