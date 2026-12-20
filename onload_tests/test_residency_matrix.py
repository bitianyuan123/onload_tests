from itertools import product
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from uuid import uuid4

import torch

from . import replay
from . import residency_matrix as m
from .fixture import fixture_store
from .replay_kv import KVShape, LAYOUTS
from .replay_workload import ReplaySpec, run_replay
from .resident_kv import DeviceHistory, LocalStoreHistory, TimedReplay
from .test_replay_kv import PlacementKV


class TestHistory(unittest.TestCase):
    def test_device_layout_and_shadow_misses_match_pool(self):
        spec = ReplaySpec(requests=2, steps=4, layers=2, context_rows=13, topk=3, hot_rows=5)
        for layout, dtype in product(LAYOUTS, ("float16", "bfloat16", "float32")):
            shape = KVShape(4, 2, 3, dtype, layout)
            traces, misses = set(), set()
            for backend in (DeviceHistory, TimedReplay):
                d = backend(shape, context_rows=13, layers=2, hot_rows=5, warmup_steps=1)
                try:
                    r = run_replay(spec, d, max_active=2, batch_size=2)
                finally:
                    d.close()
                info = d.stats()
                traces.add((r["trace_id"], r["batch_schedule_id"]))
                misses.add(info["residency_timings"]["shadow_miss_rows"])
                self.assertEqual(info["verified_attention_outputs"], 16)
                self.assertEqual(info["residency_timings"]["samples"], 6)
                if backend is DeviceHistory:
                    self.assertEqual(info["issued_shards"], 0)
                    self.assertEqual(info["residency_timings"]["onload_ns"]["p99"], 0)
                    self.assertEqual(info["peak_hot_slot_bytes"], 0)
                else:
                    self.assertGreater(info["selected_onload_bytes"], 0)
            self.assertEqual((len(traces), len(misses)), (1, 1))

    @patch.dict(os.environ, HISPARSE_STAGED_LEASE_BYTES="4096", HISPARSE_SCOPED_READS="1")
    def test_cache_phase_counters_count_batches_separately_from_page_hits(self):
        spec = ReplaySpec(requests=2, steps=6, layers=2, context_rows=8, topk=2, hot_rows=2,
                          pattern="controlled", miss_count=2)
        d = TimedReplay(KVShape(8, 1, 4), context_rows=8, layers=2, hot_rows=2,
                        warmup_steps=1, store=fixture_store(8192))
        try:
            run_replay(spec, d, max_active=2, batch_size=2)
        finally:
            d.close()
        info = d.stats()
        phases = info["cache_phases"]
        self.assertEqual(info["sdk_current_window_bytes"], 0)
        self.assertEqual(phases["initial"]["read_staged_cache_misses"], 4)
        self.assertEqual(phases["later"]["read_staged_cache_batches"], 10)
        self.assertEqual(phases["later"]["read_staged_cache_full_hit_batches"], 10)
        self.assertEqual(phases["later"]["read_staged_cache_hits"], 20)

    def test_real_local_owner_must_remain_exclusive(self):
        client = PlacementKV()
        opts = dict(store=fixture_store(8192, client=client), owner_id="b", consumer_id="b",
                    layers=1, context_rows=8, hot_rows=3)
        shape = KVShape(4, 2, 3)
        with self.assertRaises(ValueError):
            TimedReplay(shape, **opts)
        data = LocalStoreHistory(shape, **opts)
        self.addCleanup(data.close)
        client.consumer = True
        with self.assertRaisesRegex(AssertionError, "exclusively"):
            data.admit(0)
        client.consumer = False
        r = run_replay(ReplaySpec(requests=2, steps=3, layers=1, context_rows=8, topk=2, hot_rows=3),
                       data, max_active=2, batch_size=2)
        self.assertEqual(r["generated_tokens"], 6)
        info = data.stats()
        self.assertEqual(info["consumer_replica_pages_after_read"], info["post_read_checked_pages"])
        self.assertGreater(info["post_read_checked_pages"], 0)

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_cuda_device(self):
        d = DeviceHistory(KVShape(4, 2, 8, "float16", "split-kv"), context_rows=13, layers=2,
                          hot_rows=5, warmup_steps=1, device="cuda")
        self.addCleanup(d.close)
        run_replay(ReplaySpec(requests=2, steps=4, layers=2, context_rows=13, topk=3, hot_rows=5),
                   d, max_active=2, batch_size=2)
        self.assertEqual(d.stats()["peak_device_history_bytes"], 4096)


class TestMatrix(unittest.TestCase):
    def test_five_paths_and_preflight(self):
        p = m.plan(policies={"staged": dict(host_cache_bytes=262144, host_cache_fill="dualreg",
                                           fill_workers=2, fill_cq_mode="exclusive")})
        for arm in m.ARMS:
            flags = m.flags(p, "check", arm) + ["--describe"]
            detail = replay.execute(replay.parser(flags).parse_args(flags))
            self.assertEqual(detail["request_kv_bytes"], 524288)
            self.assertTrue(detail["verify"])
        self.assertEqual(m.plan("capacity")["history_bytes"], 40 * 1024**3)
        self.assertEqual(len(p["jobs"]), 20)
        self.assertEqual(p["jobs"][10], ["r2", "required"])
        for opts in (dict(case="split"), dict(policies={"staged": {"env": {"PATH": 2}}}),
                     dict(arms=["staged", "staged"]), dict(workload={"backend": "local"}),
                     dict(policies={"ds-local": {"host_cache_bytes": 65536, "host_cache_fill": "dualreg"}})):
            with self.assertRaises(ValueError):
                m.plan(**opts)

    def mock_capture(self, p, phase, arm):
        args = m.flags(p, phase, arm) + ["--describe"]
        row = replay.execute(replay.parser(args).parse_args(args))
        measured = m.spec(p["workload"])
        cls = DeviceHistory if arm == "hbm" else TimedReplay
        options = {}
        if p["workload"].get("decode_writeback"):
            from .growing_replay import growing_backend
            cls = growing_backend(cls)
            options["decode_steps"] = measured.steps
            if arm in m.ARMS[2:]:
                options["store"] = fixture_store(1 << 16)
        d = cls(KVShape(**row["shape"]), layers=measured.layers, hot_rows=measured.hot_rows,
                context_rows=measured.context_rows, warmup_steps=1, verify=row["verify"], **options)
        try:
            r = run_replay(measured, d, max_active=2, batch_size=2)
        finally:
            d.close()
        info = d.stats()
        ids = {key: "f"*64 for key in ("software_id", "common_config_id", "route_config_id",
                                      "residency_environment_id", "placement_id")}
        row.update(status="OK", gpu="mock", torch="mock", run_id=uuid4().hex,
                   capture_id=m._hash([p, f"{phase}-{arm}"]), mode="required" if arm == "required" else
                   "staged" if arm in m.ARMS[2:] else "local", replay=r, data=info, window_bytes=16384,
                   provenance=dict(ids, evidence_gaps=[]), replay_cpu=dict(process_ns=200),
                   process_maxrss_bytes=1, cuda_peak_allocated_bytes=1, layer_trace_enabled=False)
        if arm == "hbm":
            row["local_memory"] = "hbm"
            info["peak_device_history_bytes"] = p["history_bytes"]
        elif arm == "pinned":
            row.update(local_memory="pinned", local_copy="vllm")
            info.update(native_pinned_kernel="hisparse_gather_compact", native_pinned_pool_bytes=p["history_bytes"],
                        native_pinned_kernel_calls=1, native_pinned_unregisters=1,
                        native_pinned_allocator="allocate_pinned_host_pool")
        else:
            info.update(owner_checked_pages=info["created_objects"], owner_only_pages_at_admission=info["created_objects"],
                        post_read_checked_pages=1, consumer_replica_pages_after_read=int(arm == "ds-local"),
                        sdk_current_window_bytes=0)
            info["transfer"].update(read_pages=info["issued_shards"], read_selected_bytes=info["selected_onload_bytes"],
                                    read_rh2d_pages=info["issued_shards"] if arm == "required" else 0)
        return row

    def test_hot_handle_coverage_is_required_in_steady_phase(self):
        from .r9_lease_matrix import settings

        policies, _ = settings("exact-primed")
        p = m.plan("smoke", arms=["required"], policies=policies, rounds=1)
        row = self.mock_capture(p, "check", "required")
        data = row["data"]
        pages = data["issued_shards"]
        data["transfer"].update(read_owner_batches=pages, read_owner_batch_pages=pages)
        later = data["cache_phases"]["later"]
        n = later["shard_demands"]

        def hot(count):
            return dict(device_gather_calls=count, device_gather_objects=count, owner_lease_batches=count,
                        owner_lease_hits=count, owner_lease_hit_bytes=count * 32, owner_lease_full_hit_batches=count,
                        owner_handle_batches=count, owner_handle_objects=count, owner_handle_bytes=count * 8,
                        owner_identity_bytes=count * 260)

        rail = dict(hot(pages), owner_logical_bytes=pages * 32, owner_cached_bytes=pages * 32,
                    owner_cached_pages=pages, owner_resolve_keys=pages, owner_local_metadata_hits=pages)
        data.update(device_gather_limit=1, rail_profile=dict(rail_0=rail))
        later.update(hot(n), read_rh2d_pages=n)
        metrics = m.validate(row, p, "check", "required")
        self.assertEqual(metrics["steady_all_hot"], 1)
        self.assertEqual(metrics["steady_owner_handle_objects"], n)
        self.assertEqual(metrics["steady_owner_handle_bytes"], n * 8)
        self.assertEqual(metrics["steady_owner_identity_bytes"], n * 260)
        del later["owner_handle_bytes"]
        with self.assertRaisesRegex(ValueError, "handle"):
            m.validate(row, p, "check", "required")

    @patch.dict(os.environ, HISPARSE_PROFILE="1", HISPARSE_PRIVATE_TAIL_BYTES="65536")
    def test_incremental_comparison_requires_all_check_rows_and_distinct_seal_timings(self):
        policies = {k: dict(env=dict(HISPARSE_PRIVATE_TAIL_BYTES=65536)) for k in ("ds-local", "staged")}
        p = dict(m.plan("smoke", arms=list(m.ARMS[:4]), rounds=1, workload=dict(
            decode_writeback=True, page_rows=4, pattern="window", locality_rows=8), policies=policies),
                 trial_id=uuid4().hex)
        with TemporaryDirectory() as directory:
            out = Path(directory)
            (out / "plan.json").write_text(json.dumps(p))
            for phase, arm in p["jobs"]:
                row = self.mock_capture(p, phase, arm)
                (out / f"{phase}-{arm}.json").write_text(json.dumps(row))
            metrics = m.compare(out)["medians"]["staged"]
            self.assertEqual(metrics["writeback_boundary_samples"], 4)
            self.assertEqual(metrics["writeback_partial_samples"], 16)
            self.assertNotIn("writeback_boundary_p99_ms", metrics)
            self.assertGreater(metrics["decode_unsealed_bytes"], 0)
            check = out / "check-staged.json"
            row = json.loads(check.read_bytes())
            row["data"]["verified_decode_rows"] -= 1
            check.write_text(json.dumps(row))
            with self.assertRaisesRegex(ValueError, "append verification"):
                m.compare(out)

    def test_comparison_rejects_mixed_captures(self):
        p = dict(m.plan("smoke", rounds=1), trial_id=uuid4().hex)
        with TemporaryDirectory() as directory:
            out = Path(directory)
            (out / "plan.json").write_text(json.dumps(p))
            for phase, arm in p["jobs"]:
                row = self.mock_capture(p, phase, arm)
                file = out / (phase + "-" + arm + ".json")
                file.write_text(json.dumps(row))
            comparison = m.compare(out)
            self.assertEqual(len(comparison["paired_changes"]), 10)
            self.assertIsNone(comparison["paired_changes"]["hbm->required"]["onload_p99_ms"]["relative_pct"])
            for prefix, key, value in (("data", "consumer_replica_pages_after_read", 1),
                                       ("replay", "batch_schedule_id", "e"*64),
                                       ("provenance", "residency_environment_id", "b"*64),
                                       (None, "device", "cpu"), (None, "capture_id", "wrong")):
                changed = json.loads(json.dumps(row))
                (changed[prefix] if prefix else changed)[key] = value
                file.write_text(json.dumps(changed))
                with self.assertRaises(ValueError):
                    m.compare(out)
            file.unlink()
            with self.assertRaises(FileNotFoundError):
                m.compare(out)
