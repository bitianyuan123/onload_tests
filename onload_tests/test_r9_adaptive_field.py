import os
import sys
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload.testing import load_test_sdk
from . import portable_onload_probe as probe
from .r9_row_diagnose import summarize
from .r9_seal_grid import grid
from .staged_c4_probe import _PackedKV
from .test_row_cache import zeros


class FieldTests(TestCase):
    def test_phase_moves_slots_and_uses_real_policy(self):
        outputs = []
        for policy in (None, dict(scratch_slots=32)):
            kv = _PackedKV()
            kv.init = Mock()
            modules = {"yr.datasystem.hisparse": load_test_sdk(),
                       "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: kv)}
            config = dict(local=dict(host="local", port=1), window_bytes=1 << 20, packed_intervals=True,
                          row_cache=dict(capacity_bytes=65536, slot_bytes=584, slot_segments=[576, 8],
                                         adaptive=policy))
            steps = []
            with (patch.dict(sys.modules, modules), patch.dict(os.environ, HISPARSE_READ_POLICY="3",
                    HISPARSE_INTEGRITY_MODE="1", HISPARSE_SPARSE_CHUNK_BYTES="0"),
                  patch("hisparse_onload.row_cache.allocate_slab", side_effect=zeros)):
                out = probe.run(config, mode="staged", steps=128, warmup=4, objects=8, ranges=4, pattern="phase",
                                row_bytes=584, fanout=1, layout="c4", seed=917, step_records=steps)
            self.assertEqual(out["cleanup"], "purged")
            outputs.append(out["output_sha256"])
            report = summarize(steps)
            self.assertEqual(sum(report["schedule"].values()), 128)
            self.assertIsNone(report["by_cold_rows"]["all"]["p99_ns"])
            if policy:
                self.assertGreater(out["row_cache"]["decisions"]["stream"], 0)
                self.assertIn("hot/hot", report["schedule"])
                self.assertIn("stream/serial", report["schedule"])
            self.assertFalse(kv.objects)
            with self.assertRaises(ValueError):
                summarize(steps[1:])
        self.assertEqual(*outputs)

    def test_one_hot_row_with_moving_destinations(self):
        previous = None
        for step in range(-2, 66):
            label, items, _ = probe._plan(step, 917, 8, 4, "onehot", 64, 584, 4)
            current = {(m.page, src) for m in items for src, _ in m.pairs}
            self.assertEqual(label, "onehot")
            self.assertEqual(len(current), 32)
            if previous:
                self.assertEqual(previous & current, {(0, 917 % 64)})
            previous = current

    def test_seal_grid_same_capacity_and_direction(self):
        shared = {"env": {"HISPARSE_READ_POLICY": 2, "HISPARSE_SPARSE_CHUNK_BYTES": 256}}
        for case in ("screen", "origin", "split"):
            policies = grid(case, {}, shared)
            self.assertEqual(len(policies), 5)
            for name, pair in policies.items():
                for arm, options in pair.items():
                    env = options["env"]
                    self.assertEqual(env["HISPARSE_PRIVATE_TAIL_BYTES"], 131072)
                    self.assertEqual(env["HISPARSE_READ_POLICY"], 2)
                    self.assertEqual(env.get("HISPARSE_DIRECT_ASYNC_SEAL", 0),
                                     int(arm == "required" and name != "sync"))
        with self.assertRaises(ValueError):
            grid("origin", {"steps": 12}, {})
        with self.assertRaises(ValueError):
            grid("origin", {}, {"env": {"HISPARSE_ASYNC_SEAL_WORKERS": 2}})
