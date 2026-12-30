import json
import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from hisparse_onload.resident import ResidentSource

from bw20_runtime import cases
from bw23_review import inspect_runtime, phase
from bw23_windows import mark, waves
from test_bw20 import fixture


class Diagnostics(unittest.TestCase):
    def test_marker_is_monotonic(self):
        with (
            tempfile.TemporaryDirectory() as base,
            patch.dict(os.environ, BW23_WINDOW_DIR=base, BW23_PAUSE_SECONDS="0"),
        ):
            stamp = mark()
            path = Path(base) / f"{os.getpid()}.json"
            self.assertEqual(json.loads(path.read_text())["end_ns"], 0)
            mark(stamp)
            self.assertGreater(json.loads(path.read_text())["end_ns"], stamp)

    def test_score_and_boundaries(self):
        hbm = cases("focus")[0]
        doc = fixture(hbm)
        row, phases = inspect_runtime(doc, True)
        self.assertEqual(row["wall_ns"], 512)
        self.assertEqual(
            [phases[k]["n"] for k in ("cold", "new", "seal", "after_new", "append")], [1, 1, 2, 2, 122]
        )
        self.assertEqual(phase(64), "new")
        doc["observed"] = True
        with self.assertRaises((RuntimeError, ValueError)):
            inspect_runtime(doc, True)

    def test_wave_release_on_verify_failure(self):
        for fail in ("issue", "verify", "ok"):
            acquired, released = [], []

            def read(rows, *a):
                if fail == "issue" and rows[0] == 2:
                    raise ValueError("bad")
                acquired.append(rows[0])
                return SimpleNamespace(release=lambda: released.append(rows[0]))

            def check(*a):
                if fail == "verify":
                    raise ValueError("bad")

            with ThreadPoolExecutor(2) as pool:
                with self.assertRaises(ValueError) if fail != "ok" else nullcontext():
                    calls, times = waves(
                        SimpleNamespace(acquire_indexed_rows=read),
                        [],
                        [],
                        [],
                        4,
                        list(range(5)),
                        list(range(5)),
                        2,
                        pool,
                        2,
                        check,
                    )
                    self.assertEqual([w["count"] for w in times], [2, 1])
                    self.assertEqual([c["rows"] for c in calls], [2, 2, 1])
            self.assertTrue(released)
            self.assertCountEqual(released, acquired)

    def test_resident_drain_precedes_unbind(self):
        class Guard:
            def check(self):
                pass

            def __enter__(self):
                pass

            def __exit__(self, *args):
                pass

        layer = SimpleNamespace(guard=Guard(), num_pages=5, row_bytes=656, page_rows=64)
        source = ResidentSource(layer)
        source.shm[1] = 66
        seen = []
        source._pending.append(SimpleNamespace(wait=lambda: seen.append(source.shm[1])))
        source.close()
        self.assertEqual(seen, [66])
        self.assertFalse(source._pending)
        self.assertEqual(source.shm[1], 0)
