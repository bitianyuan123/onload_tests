"""Offline JFC topology, cross-SQ completion and measured-window accounting tests."""
import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import bw5_native as native
from bw10_caps import check_plan
from bw13_cases import cases
from test_bw10_matrix import raw


class Plans(unittest.TestCase):
    def test_private_and_shared(self):
        for n in (1, 2, 4):
            plans = list(cases(n))
            self.assertEqual(len(plans), len(dict(plans)))
            self.assertTrue(plans)
            for name, (_, *flags) in plans:
                shared = name.endswith("-shared")
                if shared:
                    self.assertEqual(dict(plans)[name[:-6]+"private"][1:], flags[:-1])
                left, a = raw(flags, n=n)
                right, b = raw(flags, side="B", n=n)
                self.assertEqual(native.signature(left), native.signature(right))
                self.assertEqual(native.signature(left).get("shared_jfc", False), shared)
                self.assertEqual(len(a), n)
                self.assertLess(left.issuers, left.jettys)
                for _, env in a+b:
                    self.assertEqual(env.get("HS_SHARED_JFC", "0"), str(int(shared)))

    def test_shell_preview(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = dict(paths={f"u{i}": [f"udma{i//2}", i % 2] for i in range(4)},
                       path_cpus={f"u{i}": list(range(8*i, 8*i+8)) for i in range(4)})
            path = root/"paths.json"
            path.write_text(json.dumps(cfg))
            path.chmod(0o600)
            env = os.environ | dict(PROBE="/bin/true", CFG_RAW=str(path), PORT="29190",
                                    RAW=str(root/"raw"), PRIORITY="0")
            for aliases, name in (("u0", "stream-584-aiv-c2-each-shared"),
                                  ("u0", "stream-584-aiv-c2-tail-rotate-private"),
                                  ("u0,u2", "scale-584-aiv-t2-each-shared"),
                                  ("u0,u1,u2,u3", "scale-batch-656-pull-t2-tail-shared")):
                args = [sys.executable, "-B", str(Path(__file__).with_name("bw13_cases.py")),
                        "plan", aliases, name, "91001", "--steps", "32"]
                hashes = set()
                for side in ("A", "B"):
                    preview = json.loads(subprocess.check_output(args, env=env | dict(SIDE=side)))
                    plan = check_plan(preview, cfg, root)
                    hashes.add(plan["shape_sha256"])
                    self.assertEqual(len(plan["endpoints"]), len(aliases.split(",")))
                    for ep in plan["endpoints"]:
                        self.assertEqual(ep["active_send_jfc"], 2 if name.endswith("shared") else 4)
                        self.assertEqual(ep["budget_per_send_jfc"]*ep["active_send_jfc"], 2048)
                self.assertEqual(len(hashes), 1)
            self.assertFalse((root/"raw").exists())

    def test_reject_unusable_shape(self):
        flags = dict(cases())["stream-584-aiv-c2-each-shared"][1:]
        for extra in ("--route iodie", "--schedule base", "--op write", "--threads 4",
                      "--jfs 768 --jfc 768", "--wqe-replay"):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                raw(flags + extra.split())


@unittest.skipUnless(os.getenv("HS_BW13_TEST_BIN"), "SPARSE_FAKE probe required")
class Mock(unittest.TestCase):
    def probe(self, args, fault, failure=None, peer=False):
        env = {k: v for k, v in os.environ.items() if not k.startswith("HS_")}
        env.update(args)
        binary = os.environ["HS_BW13_PEER_BIN" if peer else "HS_BW13_TEST_BIN"]
        run = subprocess.run([binary, "read", fault], env=env, text=True, capture_output=True, timeout=12)
        if failure:
            self.assertNotEqual(run.returncode, 0)
            self.assertIn("stage="+failure+" ", run.stderr)
            self.assertNotIn("SPARSE_RESULT ", run.stdout)
            return
        self.assertEqual(run.returncode, 0, run.stderr)
        def records(label):
            return [json.loads(line.partition(" ")[2]) for line in run.stdout.splitlines()
                    if line.startswith(label+" ")]
        result, = records("SPARSE_RESULT")
        self.assertEqual(result["backend"], "cpu_mock")
        self.assertTrue(result["final_verified"])
        if peer:
            receipt, = records("SPARSE_RECEIVER")
            self.assertEqual(result["send_jfc_owner"], receipt["send_jfc_owner"])
        return result, records("SPARSE_STREAM" if result["stream"] else "SPARSE_WINDOW")

    def fixture(self, name, *extra):
        args, streams = raw(dict(cases())[name][1:] + ["--trace", "--queue-stats", "--steps", "4", *extra])
        _, env = streams[0]
        env = {k: v for k, v in env.items() if k not in ("HS_CPUS", "HS_PLACE_CPU", "HS_NUMA_NODE")}
        env["HS_CHAIN"] = str(args.chain)
        return args, env

    def test_coalescing_and_accounting(self):
        for mode in ("stream", "batch"):
            for sched in ("aiv-c1", "aiv-c2", "aiv-c4", "pull"):
                for policy in ("each", "tail"):
                    for topology in ("private", "shared"):
                        name = "-".join((mode, "584", sched, policy, topology))
                        with self.subTest(name=name):
                            a, env = self.fixture(name)
                            fault = "shared_skew" if a.shared_jfc and a.cqe_group else "slow"
                            r, windows = self.probe(env, fault)
                            native.verification(r, a)
                            rows = [i*a.rows//a.jettys for i in range(a.jettys+1)]
                            cuts = [x//a.chain for x in rows]
                            native.group_accounting(a, r, windows, cuts)
                            native.validate_queues(a, r, cuts)
                            self.assertEqual(len(windows), 1 if a.stream else a.steps)
                            for w in windows:
                                native.validate_lanes(w, a, rows)
                                if a.stream:
                                    self.assertEqual(w["issuer_cpu_ns"], sum(w["issuer_cpu_ns_list"]))
                                    self.assertEqual(r["issuer_cpu_ns_list"], w["issuer_cpu_ns_list"])
                                    self.assertEqual(sum(w["lane_turns"]), w["polls"])
                                    self.assertEqual(sum(bool(t) for t in w["lane_turns"]),
                                                     a.issuers if a.shared_jfc else a.jettys)
                            r["send_jfc_owner"][0] = 1
                            with self.assertRaises(ValueError):
                                native.verification(r, a)

    def test_invalid_completions(self):
        _, env = self.fixture("stream-584-aiv-c2-tail-shared")
        for fault, failure in dict(old="shared_order", stream_future="shared_order", non_tail="shared_order",
                                   duplicate="shared_order", partial="partial", poll="poll", foreign="shared_owner",
                                   cross="shared_owner", prefix_error="status", receive="shared_owner",
                                   out_of_order="shared_order").items():
            with self.subTest(fault=fault):
                self.probe(env, fault, failure)

    @unittest.skipUnless(os.getenv("HS_BW13_PEER_BIN"), "peer probe required")
    def test_peer_and_mismatch(self):
        _, env = self.fixture("stream-584-aiv-c1-i1024-tail-shared")
        env["HS_PLAN_BANKS"] = "2"
        self.probe(env, "ok", peer=True)
        self.probe(env, "jfc_mismatch", "sync", peer=True)


if __name__ == "__main__":
    unittest.main()
