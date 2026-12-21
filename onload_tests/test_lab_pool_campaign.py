from contextlib import redirect_stdout
from io import StringIO
import json
import mmap
import os
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from . import lab_campaign as campaign
from .lab_review import _source_accounting
from .lab_staged import ProbeError, _check_direct, _check_direct_lifetime


class PoolCampaignTest(unittest.TestCase):
    def test_arena_comparison_keeps_policy_and_counts_per_owner(self):
        args = ["--ablate", "source", "--rounds", "8", "--dry-run", "--out", "unused", "--cases"]
        for name, regular, pool in (("read-tiles", "DIRECT_A", "DIRECT_POOL_A"),
                                    ("loop-read-private", "DIRECT_LOOP", "DIRECT_LOOP_POOL")):
            buf = StringIO()
            with redirect_stdout(buf):
                campaign.main([*args, name])
            schedule = json.loads(buf.getvalue())
            self.assertEqual(schedule["orders"][1], ["candidate", "control"])
            self.assertEqual(schedule["flags"]["control"], schedule["flags"]["candidate"])
            self.assertEqual(schedule["owner_sessions_by_config"], {regular: 8, pool: 8})
            self.assertEqual(schedule["variants"]["candidate"][0], name.replace("read", "pool-read"))
        for bad in ("pool-read", "write", "local", "loop-write", "hbm"):
            with self.assertRaises(ValueError):
                campaign.main([*args, bad])
        with self.assertRaises(ValueError):
            campaign.main(["--fixture", *args, "read"])

    def test_pool_chunk_pairing(self):
        args = ["--ablate", "pool-chunk", "--rounds", "8", "--dry-run", "--out", "unused", "--cases"]
        for case, base, candidate in (("pool-read-tiles", "DIRECT_POOL_A", "DIRECT_CHUNK_A"),
                                      ("loop-pool-read-private", "DIRECT_LOOP_POOL", "DIRECT_LOOP_CHUNK")):
            buf = StringIO()
            with redirect_stdout(buf):
                campaign.main([*args, case])
            schedule = json.loads(buf.getvalue())
            self.assertEqual(schedule["orders"][1], ["candidate", "control"])
            self.assertEqual(schedule["flags"]["control"], schedule["flags"]["candidate"])
            self.assertEqual(schedule["direct_configs"], {"control": base, "candidate": candidate})
            self.assertEqual(schedule["owner_sessions_by_config"], {base: 8, candidate: 8})
            whole = dict(arm="urma-read", direct_options=dict(source="pool", pool_chunk_bytes=0))
            partial = dict(arm="urma-read", direct_options=dict(source="pool", pool_chunk_bytes=mmap.PAGESIZE))
            campaign._confirm_source(case, whole, "pool-chunk", "control")
            campaign._confirm_source(case, partial, "pool-chunk", "candidate")
            with self.assertRaises(ValueError):
                campaign._confirm_source(case, whole, "pool-chunk", "candidate")
            with self.assertRaises(ValueError):
                campaign._confirm_source(case, partial, "pool-chunk", "control")
        for bad in ("read", "loop-read", "local", "loop-write", "hbm"):
            with self.assertRaises(ValueError):
                campaign.main([*args, bad])

    def test_chunk_comparison_only_changes_window(self):
        paths = ("pool-read", "pool-read")
        with TemporaryDirectory() as tmp:
            a, b = Path(tmp) / "full", Path(tmp) / "chunk"
            env = dict(DIRECT_POOL_A=a, DIRECT_CHUNK_A=b)
            base = dict(port=10001, source="pool", owner_id="B", host="test", pool_isolated=True,
                        pool_bytes=128 * mmap.PAGESIZE)
            window = dict(base, port=10002, pool_chunk_bytes=16 * mmap.PAGESIZE)
            a.write_text(json.dumps(base))
            b.write_text(json.dumps(window))
            campaign._check_source_configs(paths, env, chunk=True)
            for bad in (dict(pool_bytes=256 * mmap.PAGESIZE), dict(pool_chunk_bytes=0),
                        dict(pool_chunk_bytes=True), dict(pool_chunk_bytes=1),
                        dict(pool_chunk_bytes=-mmap.PAGESIZE), dict(pool_chunk_bytes=256 * mmap.PAGESIZE),
                        dict(depth=2), dict(source="arena"), dict(port=10001)):
                b.write_text(json.dumps(dict(window, **bad)))
                with self.assertRaises(ValueError):
                    campaign._check_source_configs(paths, env, chunk=True)

    def test_split_comparison_and_legacy_control(self):
        with TemporaryDirectory() as tmp:
            base, split = Path(tmp) / "full", Path(tmp) / "chunk"
            env = dict(DIRECT_POOL_A=base, DIRECT_CHUNK_A=split)
            whole = dict(source="pool", pool_isolated=True, pool_bytes=8 << 20, owner_id="B", port=10001)
            window = dict(whole, pool_chunk_bytes=256 << 10, pool_split_bindings=True, port=10002)
            base.write_text(json.dumps(whole))
            split.write_text(json.dumps(window))
            paths = ("pool-read", "pool-read")
            campaign._check_source_configs(paths, env, chunk=True)
            for bad in (dict(pool_split_bindings=1), dict(pool_chunk_bytes=0), dict(depth=11)):
                split.write_text(json.dumps(dict(window, **bad)))
                with self.assertRaises(ValueError):
                    campaign._check_source_configs(paths, env, chunk=True)
            run = dict(arm="urma-read", direct_options=dict(window, version=4))
            campaign._confirm_source("pool-read", run, "pool-chunk", "candidate")
            for bad in (dict(version=3), dict(pool_split_bindings=False), dict(pool_chunk_bytes=0)):
                with self.assertRaises(ValueError):
                    campaign._confirm_source("pool-read", dict(run, direct_options=dict(window, version=4) | bad),
                                             "pool-chunk", "candidate")

    def test_no_silent_fallback(self):
        run = dict(arm="urma-read", direct_options={"source": "arena"})
        campaign._confirm_source("read", run, "source")
        with self.assertRaises(ValueError):
            campaign._confirm_source("pool-read", run, None)
        run["direct_options"]["source"] = "pool"
        campaign._confirm_source("pool-read", run, "source")
        with self.assertRaises(ValueError):
            campaign._confirm_source("read", run, "source")

    def test_source_configs(self):
        paths = ("read", "pool-read")
        with TemporaryDirectory() as tmp:
            a = Path(tmp) / "arena"
            b = Path(tmp) / "pool"
            env = dict(DIRECT_A=a, DIRECT_POOL_A=b)
            base = dict(port=10001, source="arena", owner_id="B", host="test", depth=64)
            pool = dict(base, port=10002, source="pool", pool_isolated=True, pool_bytes=128 * mmap.PAGESIZE)
            a.write_text(json.dumps(base))
            b.write_text(json.dumps(pool))
            campaign._check_source_configs(paths, env)
            for bad in (dict(owner_id="A"), dict(port=10001), dict(source="borrow"),
                        dict(depth=128), dict(eid_index=3), dict(pool_isolated=False)):
                b.write_text(json.dumps(dict(pool, **bad)))
                with self.assertRaises((ValueError, PermissionError)):
                    campaign._check_source_configs(paths, env)

    def test_pool_evidence(self):
        pitch, budget = 37440, 8 << 20
        size = budget - 17

        def stats(prepared, live):
            return dict(direct_entries=live, direct_prepare_calls=1+prepared-64, direct_closed=int(live == 0),
                        direct_source_copy_bytes=0, direct_arena_capacity_bytes=0, direct_owner_registrations=2,
                        direct_registrations=1, direct_imports=2, direct_pool_hits=prepared-2,
                        direct_pool_registered_bytes=size, direct_pool_live_bytes=size if live else 0,
                        direct_pool_accounted_bytes=budget, direct_pool_resolve_ns=1,
                        direct_owner_lease_used_bytes=pitch*live, direct_pool_register_ns=1, direct_pool_import_ns=1,
                        direct_prepared_pages=prepared, direct_retire_calls=max(0, prepared-65))

        s = dict(arm="urma-read", sequence="decode", samples=128, tail_mode="commit",
                 direct_options=dict(source="pool", version=3, pool_bytes=budget, pool_isolated=True),
                 direct_initial=stats(64, 64), direct_final=stats(96, 65), direct_after_close=stats(96, 0))
        _check_direct_lifetime(s)
        self.assertEqual(_source_accounting(s)["pool_hits"], 94)
        self.assertEqual(_source_accounting(s)["pool_chunk_bytes"], 0)
        s["direct_options"]["pool_chunk_bytes"] = mmap.PAGESIZE
        _check_direct_lifetime(s)
        self.assertEqual(_source_accounting(s)["pool_chunk_bytes"], mmap.PAGESIZE)
        with self.assertRaises(ProbeError):
            _check_direct_lifetime(dict(s, direct_options=dict(s["direct_options"], pool_chunk_bytes=1)))
        for name, value in (("direct_imports", 3), ("direct_source_copy_bytes", 37440),
                            ("direct_pool_live_bytes", 1), ("direct_owner_lease_used_bytes", pitch),
                            ("direct_pool_registered_bytes", budget + 1), ("direct_pool_hits", 1),
                            ("direct_pool_accounted_bytes", size), ("direct_pool_accounted_bytes", budget * 2),
                            ("direct_arena_capacity_bytes", pitch), ("direct_prepared_pages", 65)):
            bad = dict(s["direct_after_close"], **{name: value})
            with self.assertRaises(ProbeError):
                _check_direct_lifetime(dict(s, direct_after_close=bad))
        private = dict(s, tail_mode="private", direct_final=stats(64, 64), direct_after_close=stats(64, 0))
        _check_direct_lifetime(private)
        with self.assertRaises(ProbeError):
            _check_direct_lifetime(dict(private, arm="urma-write"))

    def test_split_pool_lifetime(self):
        budget = 8 << 20
        opts = dict(source="pool", version=4, pool_isolated=True, pool_chunk_bytes=256 << 10,
                    pool_bytes=budget, pool_split_bindings=True)

        def stats(prepared, live):
            ready = prepared > 64
            return dict(direct_entries=live, direct_prepare_calls=1+prepared-64, direct_closed=int(live == 0),
                        direct_source_copy_bytes=0, direct_arena_capacity_bytes=0, direct_owner_registrations=2,
                        direct_registrations=1, direct_imports=2, direct_pool_hits=prepared-2,
                        direct_pool_registered_bytes=budget, direct_pool_live_bytes=budget if live else 0,
                        direct_pool_accounted_bytes=budget, direct_pool_resolve_ns=1,
                        direct_owner_lease_used_bytes=37440*live, direct_pool_register_ns=1, direct_pool_import_ns=1,
                        direct_prepared_pages=prepared, direct_retire_calls=max(0, prepared-65),
                        direct_pool_reused_bindings=prepared-64, direct_pool_split_pages=int(ready),
                        direct_pool_split_transfers=int(ready), direct_pool_split_ranges=int(ready),
                        direct_pool_plan_ns=int(ready), direct_pool_native_plans=int(ready),
                        direct_pool_native_plan_ns=int(ready), direct_validate_ns=int(ready), direct_transfers=int(ready))

        s = dict(arm="urma-read", sequence="decode", samples=128, tail_mode="commit", direct_options=opts,
                 direct_initial=stats(64, 64), direct_final=stats(96, 65), direct_after_close=stats(96, 0))
        _check_direct_lifetime(s)
        reported = _source_accounting(s)
        self.assertTrue(reported["pool_split_bindings"])
        self.assertEqual(reported["pool_split_ranges"], 1)
        self.assertEqual(reported["pool_reused_bindings"], 32)
        for bad in (dict(version=3), dict(pool_chunk_bytes=0), dict(pool_split_bindings=False)):
            with self.assertRaises(ProbeError):
                _check_direct_lifetime(dict(s, direct_options=opts | bad))
        for key, value in (("direct_pool_split_pages", 0), ("direct_pool_split_pages", 97),
                           ("direct_pool_split_transfers", 2), ("direct_pool_split_ranges", -1),
                           ("direct_pool_reused_bindings", 95), ("direct_pool_plan_ns", 2),
                           ("direct_pool_native_plans", 2), ("direct_pool_native_plan_ns", None),
                           ("direct_pool_split_ranges", 0)):
            with self.subTest(key=key, value=value), self.assertRaises(ProbeError):
                _check_direct_lifetime(dict(s, direct_after_close=s["direct_after_close"] | {key: value}))

    @unittest.skipUnless(os.getenv("HISPARSE_UMDK_INCLUDE_DIR") and shutil.which("openssl"), "UMDK headers + openssl")
    def test_probe_reads_replacement_across_two_registrations(self):
        from unittest.mock import patch
        from uuid import uuid4

        from hisparse_onload.testing import load_test_sdk
        from .lab_direct_probe import probe
        from .test_lab_direct import connected, setup_mock, store
        from .test_lab_pool import BUDGET, CHUNK, MappedKV, PITCH

        kv = MappedKV()
        self.addCleanup(kv.close)
        kv.maps.extend(MappedKV().maps)
        kv.slots = iter(((0, 71), (1, 501), (2, 71), (0, PITCH + 98)))
        ns = "lab-" + uuid4().hex
        with TemporaryDirectory() as tmp, patch.object(load_test_sdk().ReadLease, "shm_region",
                                                       lambda lease: kv.shm_region(lease.view), create=True):
            cfg = setup_mock(Path(tmp), os.environ["HISPARSE_UMDK_INCLUDE_DIR"])
            cfg.update(source="pool", pool_bytes=2*BUDGET, pool_isolated=True, pool_chunk_bytes=CHUNK,
                       pool_split_bindings=True)
            with connected(cfg, ns, lambda _: store(kv, ns), "read") as session:
                result = probe(store(kv, ns), session, "read", 1)
        self.assertEqual(result["version"], 4)
        self.assertTrue(result["pool_split_bindings"])
        self.assertEqual(result["direct_pool_split_ranges"], 1)
        self.assertEqual(result["direct_pool_native_plans"], 1)
        self.assertEqual(result["direct_pool_live_bytes"], 0)
        self.assertEqual(result["steady_control_calls"], 0)
        self.assertEqual(result["reclaimed"], 4)

    def test_steady_read_has_no_control_or_registration(self):
        counters = dict(direct_transfers=1, direct_wr_count=2, direct_cqe_count=2, direct_bytes=584,
                        read_direct_planned_bytes=584, read_submits=1, direct_metadata_hits=1)
        _check_direct("urma-read", counters)
        for field in ("direct_control_calls", "direct_source_copy_bytes", "direct_owner_registrations",
                      "direct_imports", "direct_pool_registered_bytes", "direct_pool_accounted_bytes",
                      "direct_pool_reused_bindings", "direct_pool_split_pages", "read_native_calls"):
            with self.assertRaises(ProbeError):
                _check_direct("urma-read", dict(counters, **{field: 1}))
