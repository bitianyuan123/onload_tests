"""The SDK holdout must change actual row addresses, not just run labels."""

import hashlib
import json
import unittest
from dataclasses import asdict, replace
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

import bw12_ds
import bw20_linear
import bw20_review
import bw20_sdk
import indexed_bandwidth as indexed
from compare_bandwidth import replay_input
from row_decode import trace


def shape(name, held=True):
    requests, rows, pages = bw12_ds.SHAPES[name]
    return SimpleNamespace(
        seed=3037 if held else 2026,
        seeded_scatter=held,
        requests=requests,
        rows=rows,
        pages=pages,
        burst=1,
        submitters=1,
        schedule="batches",
        plan_rows=8192,
        layout="interleaved",
        verify_compact=True,
        pattern="scatter",
        gap=0,
        extra_pct=0,
        cycle_windows=1,
        windows=1,
        evidence_version=2,
    )


class Holdout(unittest.TestCase):
    def test_policy_is_specific_to_holdout(self):
        for group in bw20_sdk.GRIDS:
            held = group == "holdout"
            for test in bw20_sdk.matrix(group, "full", 512 if held else 128):
                argv = test.cmd("run", "unused", 65536)
                self.assertEqual(argv[argv.index("--seed") + 1], "3037" if held else "2026")
                self.assertEqual("--seeded-scatter" in argv, held)

    def test_rotations_match_scalar_oracle_and_have_disjoint_windows(self):
        for name in bw20_sdk.GRIDS["holdout"]:
            cfg = shape(name)
            for step in range(64):
                page, row = indexed.scatter_rotation(cfg, step)
                self.assertTrue(np.all((page - row) % 2))
            digest = hashlib.sha256()
            digest.update(b"cycle=1,windows=1")
            [[task]] = indexed.plans(cfg, 0, digest)
            self.assertEqual(task.spec["unique_rows"], cfg.requests * cfg.rows)
            row = int(task.rows[0, 1])
            self.assertEqual((row // 64 - row % 64) % 2, 1)
            data = dict(
                config=vars(cfg),
                trace_sha256=digest.hexdigest(),
                samples=[dict(oracle=indexed.oracle([task]))],
            )
            replay_input(data)
            cfg.seed += 1
            with self.assertRaises(RuntimeError):
                replay_input(data)
            cfg.seeded_scatter = False
            with self.assertRaises(RuntimeError):
                replay_input(data)

    def test_unseeded_scatter_unchanged(self):
        cfg = shape("small", held=False)
        del cfg.seeded_scatter
        rows, payload = trace(cfg.pages, cfg.requests, cfg.rows, 19)
        expected = hashlib.sha256()
        expected.update(rows)
        expected.update(payload)
        cfg.seed = 3037
        for vectorized in (False, True):
            captured = hashlib.sha256()
            indexed.plans(cfg, 19, captured, vectorized=vectorized)
            self.assertEqual(expected.hexdigest(), captured.hexdigest())

    def test_linear_rejects_false_holdout(self):
        initial = bw20_linear.Shape(4, 16384, 2027, 128, 8192)
        with TemporaryDirectory() as tmp, patch.object(bw20_review, "BATCHES", (4,)):
            root = Path(tmp)
            for prefix, seed in (("linear-", 2027), ("linear-holdout-", 3037)):
                run = replace(initial, seed=seed)
                signature, _ = bw20_linear.window_signatures(run)
                for i, leg in enumerate(("a1", "b1", "b2", "a2")):
                    path = root / (prefix + leg) / "b4.json"
                    path.parent.mkdir()
                    doc = dict(
                        shape=asdict(run),
                        trace=signature,
                        pid=i + 1,
                        settings=dict(bw20_sdk.ARMS["base" if leg.startswith("a") else "full"]),
                        samples=[dict(calls=[dict(ns=1)]) for _ in range(128)],
                    )
                    path.write_text(json.dumps(doc))
            self.assertEqual(len(bw20_review.linear(root, "full")), 1)
            rows = bw20_review.linear(root, "full", require_holdout=True)
            self.assertEqual([r["seed"] for r in rows], [2027, 3037])
            for path in root.glob("linear-holdout-*/b4.json"):
                doc = json.loads(path.read_text())
                doc["trace"] = bw20_linear.window_signatures(initial)[0]
                path.write_text(json.dumps(doc))
            with self.assertRaisesRegex(ValueError, "trace"):
                bw20_review.linear(root, "full", require_holdout=True)


if __name__ == "__main__":
    unittest.main()
