import io
import json
import mmap
import os
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

import torch

from . import lab_direct_loopback as loopback


class LoopbackTest(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        config = Path(tmp.name) / "config.json"
        config.write_text(json.dumps(dict(local=dict(host="127.0.0.1", port=1),
                                          owner=dict(host="127.0.0.1", port=2))))
        self.flags = ["--config", str(config), "--owner-id", "B", "--consumer-id", "A",
                      "--lab-root", ".", "--vllm-root", ".", "--worker", "--site-shape"]

    def cases(self, *args):
        with (patch.dict(os.environ, HISPARSE_UMDK_INCLUDE_DIR="mock", HISPARSE_LAB_HYBRID="0"),
              patch.object(loopback, "setup_mock", return_value={}),
              patch.object(loopback, "replay", return_value={"digest": "same"}) as replay,
              redirect_stdout(io.StringIO())):
            loopback.main([*self.flags, *args])
        return [call.args[2] for call in replay.call_args_list]

    def test_site_baseline_and_pool_flags(self):
        cases = self.cases()
        self.assertEqual([(c.arm, c.direct_policy) for c in cases],
                         [(arm, policy) for policy in ("exact", "adaptive") for arm in ("urma-read", "urma-write")])
        self.assertEqual(len(self.cases("--exact-only")), 2)
        case, = self.cases("--source", "pool", "--pool-bytes", str(64 * mmap.PAGESIZE),
                           "--pool-chunk-bytes", str(mmap.PAGESIZE), "--pipeline", "tiled", "--tile-pages", "4",
                           "--row-cache-bytes", "262144", "--row-cache-policy", "lru", "--admission-hits", "2",
                           "--mapped", "--row-cache-direct-fill")
        self.assertTrue(case.worker and case.mapped and case.row_cache_direct_fill)
        self.assertEqual((case.arm, case.direct_policy, case.pipeline, case.tile_pages),
                         ("urma-read", "exact", "tiled", 4))
        self.assertEqual((case.row_cache_bytes, case.row_cache_policy, case.admission_hits), (262144, "lru", 2))

    def test_split_bindings_reach_provider_only_for_valid_pool(self):
        flags = ["--source", "pool", "--pool-bytes", str(8 << 20), "--pool-split-bindings"]
        with (patch.dict(os.environ, HISPARSE_UMDK_INCLUDE_DIR="mock", HISPARSE_LAB_HYBRID="0"),
              patch.object(loopback, "setup_mock", return_value={}) as setup,
              patch.object(loopback, "replay", return_value={"digest": "same"}) as replay,
              redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO())):
            for invalid in (flags, ["--pool-split-bindings"], flags + ["--pool-chunk-bytes", "1"]):
                with self.assertRaises(SystemExit):
                    loopback.main([*self.flags, *invalid])
            setup.assert_not_called()
            loopback.main([*self.flags, *flags, "--pool-chunk-bytes", str(256 << 10), "--exact-only"])
            replay.assert_called_once()
            config, _, case = replay.call_args.args
            self.assertEqual(case.arm, "urma-read")
            self.assertIs(config["pool_split_bindings"], True)

    def test_joined_worker_simulation_uses_real_case_options(self):
        with patch.dict(os.environ, HISPARSE_LAB_JOIN_NEWEST="1"), redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                self.cases()
            case = self.cases("--exact-only", "--tail", "private")[0]
            opts = loopback.lab._options(case, mock_direct=True)
            self.assertEqual(opts["HISPARSE_PRIVATE_TAIL_BYTES"], "37440")
            self.assertEqual(opts["HISPARSE_PACKED_INTERVALS"], "0")
            self.assertEqual(opts["HISPARSE_STAGED_ACQUIRE_PAGES"], "0")
            with self.assertRaises(loopback.lab.ProbeError):
                loopback.lab._options(case)

    def test_guardrails_before_provider_creation(self):
        with redirect_stderr(io.StringIO()), patch.object(loopback, "setup_mock") as setup:
            for flags in (("--row-cache-bytes", "32"), ("--row-cache-bytes", "1048576"),
                          ("--row-cache-direct-fill", "--mapped"), ("--row-cache-policy", "lru"),
                          ("--row-cache-bytes", "4096", "--row-cache-direct-fill"),
                          ("--tile-pages", "0"), ("--admission-hits", "2")):
                with self.subTest(flags=flags), self.assertRaises(SystemExit):
                    loopback.main([*self.flags, *flags])
            with patch.dict(os.environ, HISPARSE_LAB_HYBRID="1"), self.assertRaises(SystemExit):
                loopback.main(self.flags)
            setup.assert_not_called()

    def test_lifetime_check_and_counters(self):
        closed = dict(rows=0, pages=0, held_rows=0, inserted=3, evicted=1, invalidated=2)
        state = dict(row_cache_after_close=closed, row_cache=dict(capacity_rows=2, peak_rows=2))
        loopback._check_cache(state, 2 * 584)
        for bad in (dict(held_rows=1), dict(invalidated=1)):
            with self.assertRaises(RuntimeError):
                loopback._check_cache(dict(state, row_cache_after_close={**closed, **bad}), 2 * 584)
        counts = dict(row_cache_hits=1, direct_completion_batches=3, read_direct_planned_bytes=0)
        report = loopback._metrics(counts)
        self.assertEqual({k: report[k] for k in counts}, counts)
        self.assertEqual(report["direct_transfers"], 0)

    def test_host_consumer_uses_absolute_mapped_offsets(self):
        consumer = loopback._HostReplay(torch.device("cpu"), True)
        self.assertTrue(consumer.mapped)
        src = torch.arange(24, dtype=torch.uint8)
        dst = torch.zeros(5, dtype=torch.uint8)
        plan = SimpleNamespace(scatter=[(15, 0, 3), (5, 3, 2)])
        consumer.copy(src, dst, plan, None)
        self.assertEqual(dst.tolist(), [15, 16, 17, 5, 6])
