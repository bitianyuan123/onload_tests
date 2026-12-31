import os
from pathlib import Path
import subprocess
import unittest

from bw20_linear import Shape, check_inline, check_producer
from bw23_review import unobserved
from bw27_evidence import timeline
from bw31_review import ratios

ROOT = Path(__file__).parent


class TestCoverage(unittest.TestCase):
    def test_parent_group_coverage(self):
        shape = Shape(4, 16384, 2027, 128, 4096)
        cfg = dict(PD_EXTENTS=4, PD_HASH_WORKERS=2, window_bytes=8 << 20)
        values = dict(pd_extent_groups=8, pd_extent_parents=16, pd_parallel_hash_parents=12,
                      pd_extent_borrowed_bytes=16*4096*656)
        check_producer(values, shape, cfg)
        for k in values:
            with self.assertRaises(RuntimeError):
                check_producer(dict(values, **{k: 0}), shape, cfg)

    def test_sq_coverage(self):
        native = dict(caller_sq_batches=4, caller_sq_lanes=8, caller_sq_shared=3)
        check_inline(native, dict(CALLER_SQS=2), 4)
        for k in ("issuer_team_busy", "issuer_team_batches", "issuer_team_dedicated", "caller_sq_fallbacks",
                  "caller_sq_batches", "caller_sq_lanes"):
            with self.assertRaises(RuntimeError):
                check_inline(dict(native, **{k: 1}), dict(CALLER_SQS=2), 4)
        with self.assertRaises(RuntimeError):
            check_inline(native, {}, 4)

    def test_sdk_stages(self):
        group = dict(group=1, pages=2, bytes=2*64*656, submitted_ns=1, worker_start_ns=2,
                     worker_end_ns=15, worker_tid=12, worker_cpu_ns=5, result_start_ns=4,
                     result_end_ns=16, installed_ns=19, result_cpu_ns=1, install_cpu_ns=2,
                     reason="drain", sdk=dict(begin=3, hashed=4, encoded=5, intents=7, data=11,
                     verified=12, done=14, paired=True, pairs=2, data_service_ns=10, receipt_service_ns=1))
        t = dict(groups=[group], waits=[], pending_pages=0, dropped=0)
        self.assertEqual(timeline(t, 2, 656)["groups"][0]["sdk"]["pairs"], 4)
        group["sdk"]["done"] = 18
        with self.assertRaises(ValueError):
            timeline(t, 2, 656)

    def test_pair_order(self):
        rows = [dict(n=v) for v in (10, 8, 11, 11)]
        self.assertAlmostEqual(ratios(rows, "ABBA", ["n"])["n"], 0.9)
        self.assertAlmostEqual(ratios(rows, "BAAB", ["n"])["n"], 1.125)

    def test_profile_reset(self):
        cmds = """
        set -eu
        source ./bw25-env.sh
        bw25_profile "$PWD" inline4
        test "$DS_NATIVE_READ_CALLER_SQS" = 4
        bw25_profile "$PWD" pairs
        test "$DS_NATIVE_READ_CALLER_SQS:$DS_NATIVE_SEAL_PAIRS" = 0:1
        bw25_profile "$PWD" runs
        test "$DS_NATIVE_SEAL_PAIRS:$HISPARSE_DS_MAP_RUNS" = 0:1
        bw25_profile "$PWD" bw23
        test "$HISPARSE_DS_MAP_RUNS" = 0
        ! bw24_profile "$PWD" compact+inline4+ring
        """
        subprocess.run(["bash", "-c", cmds], cwd=ROOT, env=dict(os.environ, DS_NATIVE_READ_JETTIES="4",
                       DS_NATIVE_READ_SQ_PIPELINE="1", BW12_ROUTES="1", DS_NATIVE_READ_SERIAL_MAX_PIECES="0"),
                       check=True, capture_output=True)

    def test_score_excludes_probes(self):
        for key in ("HISPARSE_WRITE_PROFILE", "DS_NATIVE_PD_PROFILE", "DS_NATIVE_READ_FLIGHT_EDGES", "FLIGHT_EDGES"):
            with self.assertRaises(RuntimeError):
                unobserved({"settings": {key: 1}})
