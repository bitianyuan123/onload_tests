import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from run_cold import run


class Pairs(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.args = SimpleNamespace(
            config=Path(tmp.name) / "base.json",
            output=Path(tmp.name) / "paired",
            steps=64,
            rounds=2,
            trusted_client=True,
        )
        self.bad = False

    def invoke(self, cmd, *, check):
        self.assertTrue(check)

        def arg(flag):
            return cmd[cmd.index(flag) + 1]

        client = arg("--mode") == "client"
        self.assertEqual(client, "--trusted-client" in cmd)
        bind = "--commit-bind" in cmd
        self.assertFalse(bind and not client)
        rows = [
            {
                "step": i,
                "wrs": 1,
                "completed": 1,
                "seal": i == 64,
                "bytes": (2 + int(i == 64)) * 584,
                "commit_wall_ns": 1 if i == 64 else 0,
                "lease_release_ns": 2,
                "read_wall_ns": 5 if bind else 10,
            }
            for i in range(1, 65)
        ]
        doc = {
            "mode": arg("--mode"),
            "policy": arg("--policy"),
            "commit_bind": bind,
            "index_format": arg("--format"),
            "index_bytes": 100,
            "publish_ns": 4,
            "claim_ns": 3,
            "adopt_ns": 5,
            "prepare_ns": 2,
            "ack_ns": 1,
            "close_ns": 6,
            "prepared": 0,
            "digest": "bad" if self.bad and bind else "ok",
            "steps": 64,
            "status": "pass",
            "after": {},
            "released": {},
            "samples": rows,
        }
        Path(arg("--output")).write_text(json.dumps(doc))

    def test_pairs_and_reverse_order(self):
        for on, n in [(True, 7), (False, 2)]:
            self.args.trusted_client = on
            self.args.output = self.args.output.with_name(str(on))
            with patch("run_cold.subprocess.run", self.invoke):
                run(self.args)
                with self.assertRaises(FileExistsError):
                    run(self.args)
            records = [
                json.loads(s)
                for s in (self.args.output / "summary.jsonl").read_text().splitlines()
            ]
            self.assertEqual(len(records), 2 * n)
            order = [r["variant"] for r in records]
            self.assertEqual(order[:n], list(reversed(order[n:])))
            for row in records:
                expected = -5 if "-bind-" in row["variant"] else 0
                self.assertEqual(row["delta_read_p99_ns"], expected)
                self.assertEqual(row["delta_accounted_ns"], 64 * expected)

    def test_digest_mismatch_drops_incomplete_pair(self):
        self.bad = True
        with (
            patch("run_cold.subprocess.run", self.invoke),
            self.assertRaises(ValueError),
        ):
            run(self.args)
        self.assertEqual((self.args.output / "summary.jsonl").read_text(), "")


if __name__ == "__main__":
    unittest.main()
