"""Validate both H2H endpoints and the native mock completion counts for 950DT controls."""
import itertools
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from bw5_native import signature
from bw10_caps import check_plan
from bw12_cases import cases, ROWS, STEPS
from test_bw10_matrix import raw


class ControlCases(unittest.TestCase):
    def test_pair_plans(self):
        for n in (1, 2, 4):
            catalog = list(cases(n))
            self.assertEqual(len(catalog), len(dict(catalog)))
            for name, (profile, *flags) in catalog:
                with self.subTest(n=n, case=name):
                    a, _ = raw(flags, n=n)
                    b, _ = raw(flags, side="B", n=n)
                    self.assertEqual(profile, "stock")
                    self.assertEqual(signature(a), signature(b))
                    self.assertEqual(a.rows * n, ROWS)
                    self.assertEqual(a.op, "read")
                    if a.stream:
                        self.assertEqual(a.steps * a.rows * a.burst * n * a.bytes,
                                         STEPS[a.bytes] * ROWS * 2 * a.bytes)
                    else:
                        self.assertEqual((a.steps, a.burst), (1024, 1))
                    if a.plan_banks > 1:
                        self.assertEqual(a.rows * a.burst * a.plan_banks, a.source_slots)
                    if a.schedule == "aiv":
                        self.assertEqual(a.jettys, 2 * a.issuers)
                        self.assertEqual(a.depth, 2 * a.jettys * a.chain * (a.cqe_group or a.order_group))
                        self.assertEqual(a.rows % (a.jettys * a.chain * (a.cqe_group or a.order_group)), 0)
                    if name.endswith("-stock"):
                        self.assertEqual((a.jettys*n, a.issuers*n, a.depth*n, a.source_slots*n, a.source_reg_mib*n),
                                         (4, 4, 2048, 16384, 2048))
        with self.assertRaises(ValueError):
            list(cases(3))

    def test_paired_controls(self):
        for n in (1, 2, 4):
            catalog = dict(cases(n))
            for name, (_, *flags) in catalog.items():
                if name.endswith("-each"):
                    tail = catalog[name.replace("-each", "-tail")][1:]
                    self.assertEqual(["--cqe-group" if v == "--order-group" else v for v in flags], tail)
                if name.endswith("-repeat"):
                    rotate = catalog[name.replace("-repeat", "-rotate")][1:]
                    self.assertEqual(flags, rotate + ["--repeat-bank"])
            self.assertNotIn("batch-26624-stride128", catalog)
            self.assertNotIn("batch-26624-large-rotate", catalog)

    def test_cli(self):
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = dict(paths={f"u{i}":[f"udma{i//2}", i%2] for i in range(4)},
                       path_cpus={f"u{i}":list(range(8*i,8*i+8)) for i in range(4)})
            config = base / "paths.json"
            config.write_text(json.dumps(cfg))
            config.chmod(0o600)
            env = os.environ | dict(PROBE="/bin/true", PORT="10310", CONFIG="", CFG_RAW=str(config),
                                    RAW=str(base / "raw"), PRIORITY="0")
            for n, name in ((1,"batch-26624-aiv-c1-tail"), (1,"stream-584-rotate"),
                            (2,"stream-656-aiv-c2-each"), (4,"stream-584-stock"),
                            (4,"stream-26624-large-rotate")):
                aliases = ",".join(f"u{i}" for i in range(n))
                cmd = [sys.executable, "-B", str(Path(__file__).with_name("bw12_cases.py")),
                       "plan", aliases, name, "71001"]
                hashes = set()
                for side in ("A", "B"):
                    plan = json.loads(subprocess.check_output(cmd, env=env | dict(SIDE=side)))
                    evidence = check_plan(plan, cfg, base)
                    hashes.add(evidence["shape_sha256"])
                    self.assertEqual(plan["global_shape"]["rows"], ROWS)
                    self.assertEqual(len(evidence["endpoints"]), n)
                self.assertEqual(len(hashes), 1)
            self.assertFalse((base / "raw").exists())

    @unittest.skipUnless(os.getenv("HS_BW11_TEST_BIN"), "compiled CPU mock required")
    def test_native_credits(self):
        shapes = ("aiv-c1-i512-tail", "aiv-c1-tail", "aiv-c2-each", "aiv-c2-tail", "aiv-c4-tail",
                  "pull-tail", "stock", "rotate")
        samples = [(1, f"{mode}-656-{shape}") for mode, shape in itertools.product(("stream", "batch"), shapes)]
        samples.extend([(1, "batch-656-aiv-c1-i8192-tail"), (1, "stream-584-ordered256"),
                        (1, "batch-584-linear"), (1, "batch-584-post1"), (1, "batch-584-q8-t1"),
                        (1, "stream-1968-stock"), (2, "batch-4096-stock"), (4, "batch-16384-stock"),
                        (4, "batch-26624-stock")])
        for n, name in samples:
            flags = dict(cases(n))[name][1:] + ["--steps", "4"]
            # The RAM transport has a 32 MiB remote window. For large rows run one 1024-row slice.
            if name in ("batch-16384-stock", "batch-26624-stock"):
                flags += ["--source-slots", "1024"]
            a, streams = raw(flags, n=n)
            env = {k:v for k,v in os.environ.items() if not k.startswith("HS_")}
            env.update(streams[0][1], HS_CHAIN=str(a.chain))
            for key in ("HS_PLACE_CPU", "HS_CPUS", "HS_NUMA_NODE"):
                env.pop(key, None)
            result = subprocess.check_output([os.environ["HS_BW11_TEST_BIN"], "read", "ok"],
                                             text=True, env=env, timeout=30)
            report, = [json.loads(line.split(" ", 1)[1]) for line in result.splitlines()
                       if line.startswith("SPARSE_RESULT ")]
            self.assertEqual(report["backend"], "cpu_mock")
            self.assertTrue(report["final_verified"])
            rows = a.rows * a.steps * a.burst
            self.assertEqual((report["wrs"], report["bytes"]), (rows, rows * a.bytes))
            self.assertEqual(report["posts"], rows // a.chain)
            self.assertEqual(report["cqes"], rows // (a.cqe_group * a.chain if a.cqe_group else 1))


if __name__ == "__main__":
    unittest.main()
