import json
import unittest
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np

import bw26_closeout as closeout
import bw26_shape as shape
from test_bw20 import fixture


class RuntimeShape(unittest.TestCase):
    def setUp(self):
        workspace = TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name)
        self.path = self.root / "logical.npz"
        self.case = shape.Case("remote", 1, 16384, 1024, 1024, "reuse90", 2027, 0)
        shape.make(self.case, self.path)
        self.manifest = shape.inspect(self.path, self.case)

    def test_windows_and_ranges(self):
        for n in (1, 2, 4, 8):
            self.assertEqual(shape.lengths(n * 4096), [4096] * n)
        self.assertEqual(shape.lengths(4097), [2080, 2017])
        self.assertEqual(shape.lengths(6528), [3264] * 2)
        self.assertEqual(self.manifest["step_rows"], [1024] + [102] * 127)
        self.assertEqual(self.manifest["first_max_ranges_per_extent"], 267)
        self.assertEqual(self.manifest["windows_over_256"], 1)
        self.assertEqual(self.manifest["differing_steps"], 0)
        samples = [[i + 64, i] for i in (4095, 4096, 4097, 1, 1, 3, 16512)]
        self.assertEqual(shape.max_ranges(np.array(samples), 16384), 3)
        # 16K B4 scatter reproduces the old 256-interval decline.
        c = shape.Case("remote", 4, 16384, 1024, 1024, "scatter", 2027, 0)
        hot = next(shape.trace(c))
        _, pairs = shape.logical_step(hot, None, c.context)
        self.assertEqual(shape.max_ranges(pairs, c.context), 266)

    def test_capture_requires_original_report_and_actual_pairs(self):
        with self.assertRaisesRegex(RuntimeError, "interchanged"):
            shape.inspect(self.path, self.case, {})
        with np.load(self.path, allow_pickle=False) as z:
            arrays = {name: z[name] for name in z if name != "logical"}
        path = self.root / "case.npz"
        arrays["rows"][:, 1] += 1
        arrays["capacity"] += 64
        np.savez(path, **arrays)
        report = fixture(self.case)
        report["observed"] = True
        for s, n in zip(report["samples"], self.manifest["step_rows"], strict=True):
            s.update(misses_by_request=[n], misses=n)
        report["info"].update(
            pairs_digest=sha256(path.read_bytes()).hexdigest(),
            local_requests=0,
            remote_requests=1,
            retire_ns=10,
            cached_bytes=0,
            native={"wrs": 1, "completed": 1, "bytes": self.manifest["bytes"]},
            remote_tx={"read_index_batches": 128},
        )
        doc = shape.inspect(path, self.case, report)
        self.assertEqual(doc["origin"], "runtime")
        self.assertNotEqual(doc["digest"], self.manifest["digest"])
        (self.root / "runtime").mkdir()
        (self.root / "replay").mkdir()
        path = path.rename(self.root / "pairs.npz")
        (self.root / "runtime" / "capture.json").write_text(json.dumps(report))
        (self.root / "replay" / "input.json").write_text(json.dumps(self.manifest))
        with self.assertRaisesRegex(RuntimeError, "wrong Runtime workload"):
            closeout.captured(self.root, "scatter")
        with self.assertRaisesRegex(RuntimeError, "Runtime trace changed"):
            closeout.captured(self.root, "reuse90", 1)
        report["info"]["pairs_digest"] = "b" * 64
        with self.assertRaisesRegex(RuntimeError, "provenance"):
            shape.inspect(path, self.case, report)
        with self.assertRaisesRegex(RuntimeError, "interchanged"):
            shape.inspect(path, self.case)

    def test_audit_rejects_partial_or_pseudo_transport(self):
        m = self.manifest
        (self.root / "input.json").write_text(json.dumps(m))
        profiles = ("bw23", "compact+wide+scope+shared+native+balance+defer+tail")
        keys = ("sparse_tail", "compact_chunks", "batch_scope", "shared_snapshot", "wide_directory")
        for i, active in enumerate((0, 1, 1, 0)):
            doc = {
                "profile": profiles[active],
                "origin": m["origin"],
                "digest": m["digest"],
                "samples": [
                    {
                        "rows": n,
                        "calls": 1,
                        "ns": 20,
                        "release_ns": 4,
                        "cpu_ns": 31,
                        "release_cpu_ns": 5,
                        "executor": "direct",
                        "peak": 1,
                        "refill": False,
                    }
                    for n in m["step_rows"]
                ],
                "sdk": {
                    "table": dict.fromkeys(keys, active) | {"client_ranges": 1},
                    "executor": {"workers": 4, "threads": 4 * active, "threshold": 4, "refill": False},
                    "read_index_batches": 128,
                    "read_index_bytes": m["bytes"],
                },
                "native": {},
                "transport": "SHM",
            }
            (self.root / f"{i}.json").write_text(json.dumps(doc))
        self.assertEqual(shape.audit(self.root)["ratios"]["mean_us"], 1.0)
        doc["sdk"]["executor"]["workers"] = 2
        (self.root / "3.json").write_text(json.dumps(doc))
        with self.assertRaisesRegex(RuntimeError, "mismatched reader controls"):
            shape.audit(self.root)
        doc["sdk"]["executor"]["workers"] = 4
        doc["samples"][1]["peak"] = 2
        (self.root / "3.json").write_text(json.dumps(doc))
        with self.assertRaisesRegex(RuntimeError, "executor"):
            shape.audit(self.root)
        doc["transport"] = "URMA"
        (self.root / "3.json").write_text(json.dumps(doc))
        with self.assertRaisesRegex(RuntimeError, "incompatible"):
            shape.audit(self.root)
