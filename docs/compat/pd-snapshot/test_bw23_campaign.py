import os
import subprocess
import unittest
from copy import deepcopy
from pathlib import Path

from bw20_runtime import cases
from bw23_attribution import compare
from test_bw20 import fixture


class Campaign(unittest.TestCase):
    def test_mapping(self):
        root = Path(__file__).resolve().parent
        script = """
        set -eu
        source ./bw23-env.sh
        bw23_profile "$PWD" candidate
        test "$DS_NATIVE_READ_CONCURRENCY.$BW23_WAVE.$HISPARSE_INDEX_STAGES.$HISPARSE_INDEX_READERS" = 2.2.2.2
        test "$HISPARSE_TAIL_BOUNDARIES.$HISPARSE_SEAL_BATCH.$DS_NATIVE_READ_FUSED_ACQUIRE" = 1.32.1
        BW23_DISABLE=fused,parallel bw23_profile "$PWD" candidate
        test "$DS_NATIVE_READ_CONCURRENCY.$HISPARSE_INDEX_READERS.$DS_NATIVE_READ_PAIR_SNAPSHOT.$DS_NATIVE_READ_FUSED_ACQUIRE" = 1.0.1.0
        bw23_profile "$PWD" base
        test "$HISPARSE_TAIL_BOUNDARIES.$HISPARSE_ASYNC_SEAL_DEPTH.$HISPARSE_PACK_MISSES" = 0.32.0
        """
        env = {k: v for k, v in os.environ.items() if not k.startswith(("BW23_", "BW20_"))}
        subprocess.run(["bash", "-c", script], cwd=root, env=env, check=True)

    def test_constant_history(self):
        from hashlib import sha256

        import numpy as np

        from indexed_bandwidth import plans
        from test_bw22_seeds import shape

        parents = []
        for name in ("first128", "first512", "first2048", "scatter"):
            cfg = shape("capacity80", held=False)
            cfg.pattern = name
            a, b = sha256(), sha256()
            actual = plans(cfg, 37, a)[0][0]
            expected = plans(cfg, 37, b, vectorized=False)[0][0]
            self.assertEqual(a.digest(), b.digest())
            np.testing.assert_array_equal(actual.expected_spans, expected.expected_spans)
            self.assertEqual(actual.spec["unique_bytes"], 5120 * 584)
            parents.append(actual.spec["parent_keys"])
        self.assertTrue(all(a < b for a, b in zip(parents, parents[1:])))

    def test_reconcile(self):
        a = fixture(cases("batch")[1])
        b = deepcopy(a)
        b["case"]["mode"] = "local"
        for i, t in enumerate(b["samples"]):
            t.update(onload_ns=5, finish_ns=0, wall_ns=7, acquire_ns=10)
            if i % 64 == 63:
                t["write_ns"] += 1000
                t["wall_ns"] += 1000
        b["drain_ns"] += 50
        d = {s["phase"]: s for s in compare(a, b)}
        self.assertEqual(d["all"]["with_drain_delta_ns"], 2434)
        self.assertEqual(d["all"]["acquire_nested_delta_ns"], 1280)
        self.assertEqual(d["seal"]["write_delta_ns"], 2000)
        self.assertEqual(d["append"]["finish_delta_ns"], -122)
        b["samples"][0]["misses_by_request"][0] = 7
        with self.assertRaises((RuntimeError, ValueError)):
            list(compare(a, b))
