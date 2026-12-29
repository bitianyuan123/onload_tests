import json
import unittest
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import bw22_final as final
from bw20_runtime import cases


def record(case, group, tick):
    phase = dict.fromkeys(
        ("wall_ns", "process_cpu_ns", "onload_ns", "gpu_onload_ns", "finish_ns", "write_ns"), 10
    )
    phase["misses_by_request"] = [int(case.mode != "hbm")] * case.batch
    return dict(
        group=group,
        case=asdict(case),
        trace=str((case.seed, case.batch, case.context, case.topk, case.pattern)),
        samples=[phase] * 128,
        start=tick,
        stop=tick + 1,
        drain_ns=100,
        device=0,
        torch="test",
        runtime_sha="1" * 64,
        builds={"onload_ops_sha256": "a" * 64},
        budget={"local_mib": 32768},
        settings=dict(
            HISPARSE_CPU_PLANS="1",
            HISPARSE_PACK_SLOTS="1",
            HISPARSE_VERIFY_MAPPED="1",
            HISPARSE_DS_MAP_STRIDE_BYTES="65536",
        ),
    )


class ReleaseTests(unittest.TestCase):
    def test_coverage(self):
        self.assertEqual(sum(len(g) for _, _, g in final.schedule(32768, "packed")), 252)
        k = cases("fixedhot")
        self.assertEqual({x.hot_rows for x in k}, {4096})
        self.assertEqual({x.topk for x in k}, {512, 1024, 4096})
        self.assertEqual({x.context for x in cases("working")}, {16384, 65536, 131072, 262144})
        self.assertEqual({x.verify_rows for x in cases("observer")}, {0, 32})
        self.assertTrue(
            all(c.footprint()["hbm"] <= 18000 << 20 for _, _, g in final.schedule(32768, "packed") for c in g)
        )
        self.assertGreater(cases("long256")[0].footprint()["hbm"], 18000 << 20)

    def test_pair(self):
        left, right = cases("batch")[2:4]
        a, b = record(left, "batch", 1), record(right, "batch", 4)
        b["samples"][0]["wall_ns"] = 14
        score = final.pair("remote_over_local", a, b)
        self.assertAlmostEqual(score["wall_paired_p50_us"], 0.004)
        self.assertLess(score["throughput_ratio"], 1)
        b["samples"][0]["misses_by_request"][0] = 3
        with self.assertRaisesRegex(ValueError, "misses"):
            final.pair("remote_over_local", a, b)

    def test_synthetic_audit(self):
        with TemporaryDirectory() as temp, patch.object(final, "metrics", return_value={"metric": 1}):
            root = Path(temp)
            with self.assertRaisesRegex(ValueError, "incomplete"):
                final.audit(root, 32768, "packed")
            tick = 1
            for group, name, grid in final.schedule(32768, "packed"):
                folder = root / ("rt-" + name)
                folder.mkdir()
                for c in grid:
                    path = folder / (c.key() + ".json")
                    doc = record(c, group, tick)
                    path.write_text(json.dumps(doc))
                    tick += 3
            final.audit(root, 32768, "packed")
            status = json.loads((root / "coverage.json").read_text())
            self.assertTrue(status["verified"])
            self.assertGreater(status["contrasts"], 100)
            doc["builds"]["onload_ops_sha256"] = "b" * 64
            path.write_text(json.dumps(doc))
            with self.assertRaisesRegex(ValueError, "freeze"):
                final.audit(root, 32768, "packed")
            self.assertFalse(json.loads((root / "coverage.json").read_text())["verified"])
            path.with_suffix(".private").touch()
            with self.assertRaisesRegex(ValueError, "incomplete"):
                final.audit(root, 32768, "packed")
