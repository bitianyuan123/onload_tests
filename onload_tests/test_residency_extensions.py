import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from . import field_archive as archive
from .residency_counters import metrics
from .residency_experiments import policies, variants
from .residency_matrix import plan
from .residency_tail import AttentionTails, scheduler_summary


class Experiments(TestCase):
    def test_presets_and_gates(self):
        for name in variants():
            self.assertIn("staged", policies(name, ["ds-local", "staged"]))
        for env in (dict(HISPARSE_PACK_MAX_COPIES=2), dict(HISPARSE_PRIVATE_TAIL_BYTES=128, HISPARSE_ASYNC_SEAL_DEPTH=3),
                    dict(HISPARSE_PACK_MAX_COPIES=65, HISPARSE_PACK_READS=1), dict(HISPARSE_CACHE_OVERLAP=1),
                    dict(HISPARSE_ASYNC_SEAL_WORKERS=2), dict(HISPARSE_ASYNC_SEAL_DEPTH=1)):
            with self.assertRaises(ValueError):
                plan(arms=["staged"], workload={"decode_writeback": True}, policies={"staged": dict(env=env)})
        with self.assertRaises(ValueError):
            plan(arms=["required"], workload={"decode_writeback": True},
                 policies={"required": policies("seal8", ["staged"])["staged"]})

    def test_staged_widths_scoped_reads_and_bounded_cache_require_strategy(self):
        from .residency_matched import plan as matched
        for policy in (1, 2, 3):
            env = dict(HISPARSE_READ_POLICY=policy, HISPARSE_INTEGRITY_MODE=1, HISPARSE_SCOPED_READS=1,
                       HISPARSE_STAGED_ACQUIRE_PAGES=28, HISPARSE_STAGED_SUBMIT_PAGES=2,
                       HISPARSE_STAGED_CACHE_BYTES=65536, HISPARSE_STAGED_CACHE_ENTRIES=28)
            settings = dict(staged=dict(env=env))
            with self.assertRaisesRegex(ValueError, "strategy"):
                matched(policies=settings)
            matched(group="strategy", policies=settings)
        invalid = (dict(HISPARSE_STAGED_ACQUIRE_PAGES=10001), dict(HISPARSE_STAGED_SUBMIT_PAGES=29),
                   dict(HISPARSE_STAGED_CACHE_BYTES=1 << 63), dict(HISPARSE_STAGED_CACHE_ENTRIES=0),
                   dict(HISPARSE_BATCH_ACQUIRE=0), dict(HISPARSE_READ_POLICY=2, HISPARSE_READ_PROMOTE_RANGES=3,
                                                        HISPARSE_READ_PROMOTE_BUDGET_BYTES=4096))
        for change in invalid:
            with self.subTest(change=change), self.assertRaises(ValueError):
                plan(arms=["staged"], policies=dict(staged=dict(env=dict(env, **change))))
        plan(arms=["ds-local"], policies={"ds-local": dict(env=env)})
        with self.assertRaises(ValueError):
            plan(arms=["required"], policies={"required": dict(env=env)})
        with self.assertRaises(ValueError):
            plan(arms=["staged"], policies=dict(staged=dict(env=env, host_cache_bytes=65536)))

    def test_lease_scope_policy_and_range_cache_gates(self):
        def make(arm, values):
            return plan("smoke", arms=[arm], policies={arm: dict(env=values)})

        lease = dict(HISPARSE_STAGED_LEASE_BYTES=8192, HISPARSE_STAGED_LEASE_RESERVE_BYTES=4096)
        ranges = dict(HISPARSE_STAGED_RANGE_CACHE_BYTES=2048, HISPARSE_READ_POLICY=3,
                      HISPARSE_PACKED_INTERVALS=1, HISPARSE_INTEGRITY_MODE=1, HISPARSE_SCOPED_READS=1)
        owner = dict(HISPARSE_REQUIRE_OWNER_LEASES=1)
        handles = dict(HISPARSE_REQUIRE_OWNER_HANDLES=1)
        for arm in ("ds-local", "staged"):
            make(arm, lease)
            make(arm, ranges)
            for bad in (dict(lease, **ranges), dict(lease, HISPARSE_STAGED_LEASE_BYTES=0),
                        dict(ranges, HISPARSE_BATCH_ACQUIRE=0), dict(ranges, HISPARSE_INTEGRITY_MODE=2),
                        dict(ranges, HISPARSE_STAGED_CACHE_ADMISSION_HITS=2), owner, handles):
                with self.subTest(arm=arm, env=bad), self.assertRaises(ValueError):
                    make(arm, bad)
        make("required", owner)
        make("required", handles)
        for bad in (ranges, lease, dict(HISPARSE_REQUIRE_OWNER_LEASES=2),
                    dict(HISPARSE_REQUIRE_OWNER_HANDLES=2),
                    dict(handles, HISPARSE_DIRECT_DEPTH=2, HISPARSE_DIRECT_CONCURRENT=1),
                    dict(owner, HISPARSE_DIRECT_DEPTH=2, HISPARSE_DIRECT_CONCURRENT=1)):
            with self.assertRaises(ValueError):
                make("required", bad)

    def test_cold_batch_and_compact_lease_evidence(self):
        env = dict(HISPARSE_REQUIRE_OWNER_LEASES=1, HISPARSE_READ_POLICY=3, HISPARSE_INTEGRITY_MODE=1)
        record = dict(device_gather_calls=2, device_gather_objects=4, owner_logical_bytes=256,
                      owner_resolve_keys=4, owner_local_metadata_hits=4, owner_cached_pages=2, owner_cached_bytes=128,
                      owner_lease_hits=2, owner_lease_hit_bytes=16, owner_lease_batches=2,
                      owner_lease_full_hit_batches=1, owner_read_groups=1, owner_coalesced_groups=1,
                      owner_native_calls=1, owner_native_keys=2, owner_raw_cold_bytes=16, owner_planned_bytes=16,
                      owner_materialized_bytes=16, owner_exact_bytes=16, owner_sparse_policy_pages=2,
                      owner_sparse_capable_pages=2, owner_sparse_pages=2, owner_sparse_ranges=2,
                      owner_sparse_bytes=16, owner_sparse_saved_bytes=112)
        tx = dict(read_owner_batches=2, read_owner_batch_pages=4, read_rh2d_pages=4, read_rh2d_selected_bytes=32)

        def check(**changes):
            return metrics(dict(transfer=tx, device_gather_limit=2,
                                rail_profile=dict(rail_0=dict(record, **changes), rail_1={})), env)

        self.assertEqual(check()["owner_coalesced_groups"], 1)
        for bad in (dict(owner_lease_batches=1), dict(owner_lease_hits=3), dict(owner_lease_hit_bytes=129),
                    dict(owner_local_metadata_hits=3, owner_resolve_calls=1), dict(owner_lease_full_hit_batches=2),
                    dict(owner_lease_hit_bytes=0), dict(owner_lease_batches=True), dict(owner_coalesced_groups=2)):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                check(**bad)
        with self.assertRaises(ValueError):
            metrics(dict(transfer={}), env)
        record = dict(device_gather_calls=2, device_gather_objects=4, owner_logical_bytes=256,
                      owner_resolve_keys=4, owner_local_metadata_hits=4, owner_cached_pages=4, owner_cached_bytes=256,
                      owner_lease_hits=4, owner_lease_hit_bytes=32, owner_lease_batches=2, owner_lease_full_hit_batches=2)
        self.assertEqual(check()["planned_read_amplification"], 0)
        with self.assertRaises(ValueError):
            check(owner_native_calls=1)

    def test_owner_handles_reject_partial_coverage_and_malformed_counts(self):
        tx = dict(read_owner_batches=2, read_owner_batch_pages=4, read_rh2d_pages=4, read_rh2d_selected_bytes=32)
        rail = dict(device_gather_calls=2, device_gather_objects=4, owner_logical_bytes=128,
                    owner_resolve_keys=4, owner_local_metadata_hits=4, owner_read_groups=2,
                    owner_handle_batches=2, owner_handle_objects=4, owner_handle_bytes=32, owner_identity_bytes=1072)
        env = dict(HISPARSE_REQUIRE_OWNER_HANDLES=1)

        def check(options, **changes):
            return metrics(dict(transfer=tx, device_gather_limit=2,
                                rail_profile=dict(rail_0=dict(rail, **changes), rail_1={})), options)

        self.assertEqual(check(env)["owner_identity_bytes"], 1072)
        partial = dict(owner_handle_batches=1, owner_handle_objects=2, owner_handle_bytes=16, owner_identity_bytes=536)
        self.assertEqual(check({}, **partial)["owner_handle_objects"], 2)
        for bad in (partial, dict(owner_handle_batches=1), dict(owner_handle_objects=3),
                    dict(owner_handle_bytes=32.0), dict(owner_handle_bytes=24), dict(owner_identity_bytes=39),
                    dict(owner_identity_bytes=-1), dict(owner_handle_batches=True),
                    dict(owner_local_metadata_hits=3, owner_resolve_calls=1),
                    dict(owner_handle_batches=0, owner_handle_objects=0, owner_handle_bytes=0, owner_identity_bytes=0)):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "handle"):
                check(env, **bad)
        with self.assertRaisesRegex(ValueError, "handle"):
            metrics(dict(transfer={}), env)

    def test_staged_batches_and_cow_counters(self):
        env = dict(HISPARSE_STAGED_LEASE_BYTES=8192)
        tx = dict(read_staged_cache_capacity_bytes=8192, read_staged_cache_batches=2,
                  read_staged_cache_hits=3, read_staged_cache_hit_bytes=12288,
                  read_staged_cache_misses=1, read_staged_cache_full_hit_batches=1,
                  write_lease_base_bytes=4096, write_lease_base_pages=1)
        row = metrics(dict(transfer=tx), env)
        self.assertEqual(row["write_lease_base_pages"], 1)
        self.assertEqual(row["write_lease_base_bytes"], 4096)
        self.assertEqual(row["read_staged_cache_full_hit_batches"], 1)
        for bad in (dict(read_staged_cache_full_hit_batches=2), dict(read_staged_cache_peak_bytes=8193),
                    dict(read_staged_cache_capacity_bytes=4096), dict(read_staged_cache_batches=0),
                    dict(read_staged_acquire_batches=4), dict(read_staged_acquire_pages=3)):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                metrics(dict(transfer=dict(tx, **bad)), env)

    def test_exact_accounting_requires_proven_full_cache_coverage(self):
        tx = dict(read_sparse_policy_pages=2, read_sparse_capable_pages=2, read_sparse_logical_bytes=128,
                  read_sparse_pages=2, read_sparse_ranges=4, read_sparse_bytes=8, read_sparse_saved_bytes=120,
                  read_staged_cache_hits=2, read_staged_cache_hit_bytes=8, read_staged_cache_capacity_bytes=64,
                  read_staged_cache_misses=0, read_sparse_raw_cold_bytes=0, read_sparse_planned_bytes=0,
                  read_staged_acquire_batches=1, read_staged_submit_batches=2)
        env = dict(HISPARSE_READ_POLICY=3, HISPARSE_INTEGRITY_MODE=1, HISPARSE_PACKED_INTERVALS=1,
                   HISPARSE_STAGED_CACHE_BYTES=64)
        row = metrics(dict(transfer=tx), env)
        self.assertEqual(row["read_staged_cache_hits"], 2)
        self.assertEqual(row["read_staged_submit_batches"], 2)
        self.assertEqual(row["planned_read_amplification"], 0)
        for k in ("read_staged_cache_hits", "read_staged_cache_hit_bytes", "read_staged_cache_capacity_bytes"):
            with self.subTest(k=k), self.assertRaises(ValueError):
                metrics(dict(transfer={**tx, k: 0}), env)
        with self.assertRaisesRegex(ValueError, "missing cold"):
            metrics(dict(transfer=dict(tx, read_staged_cache_misses=1)), dict(env, HISPARSE_PACKED_INTERVALS=0))
        mixed = dict(tx, read_sparse_ranges=3, read_staged_cache_hits=1, read_staged_cache_hit_bytes=4,
                     read_staged_cache_misses=1, read_sparse_raw_cold_bytes=4, read_sparse_planned_bytes=4)
        row = metrics(dict(transfer=mixed, sdk=dict(sparse_pages=1, sparse_ranges=1)), env)
        self.assertEqual(row["sparse_contiguous_bytes"], 0)
        self.assertEqual(row["planned_read_amplification"], 1)
        with self.assertRaisesRegex(ValueError, "compact delivery"):
            metrics(dict(transfer=mixed, sdk=dict(sparse_pages=1, sparse_ranges=2)), env)

    def test_claims_need_activation_and_drain(self):
        tx = dict(read_pack_batches=3, read_pack_fallback_batches=1, read_pack_fallback_oom=1)
        sdk = dict(commits=2, write_data_receipts=2, write_native_batch_calls=1, read_native_keys=12, read_native_calls=2)
        env = dict(HISPARSE_PRIVATE_DATA_RECEIPT=1, HISPARSE_NATIVE_NX_BATCH=1)
        row = metrics(dict(transfer=tx, sdk=sdk), env)
        self.assertEqual((row["get_keys_per_call"], row["pack_fallback_pct"]), (6, 25))
        for invalid in (dict(transfer=tx, sdk={}), dict(transfer=tx, sdk=dict(sdk, write_native_fallback_groups=1)),
                        dict(transfer=dict(tx, seal_submitted=1), sdk=sdk),
                        dict(transfer=dict(tx, read_pack_fallback_no_scatter=2), sdk=sdk)):
            with self.assertRaises(ValueError):
                metrics(invalid, env)

    def test_tail_clusters_and_unsampled_observations(self):
        tails = AttentionTails()
        for i, (end, elapsed) in enumerate(((11, 11), (22, 11), (80, 10), (281, 12))):
            fields = {"observe_cuda_attention_ns": 100} if not i else {}
            tails.add(dict(end_ns=end * 10**6, layer=i, attention_ns=elapsed * 10**6, **fields))
        info = tails.summary()
        self.assertEqual((info["clusters"], info["intervals"], info["within_270ms_plus_minus_15"]), (2, 1, 1))
        self.assertEqual(info["slow"]["count"], 3)
        self.assertEqual(info["slow"]["metrics"]["observe_cuda_attention_ns"]["observed"], 1)

    def test_layer_sampling_protects_attention_write_and_queue_peaks(self):
        info = dict(source=1, population=200, kind="layers")
        samples = []
        sample = archive.Sampler(info, 40, lambda _, pos, kind, row: samples.append(pos))
        for i in range(200):
            sample.pick(0, dict(start_ns=i*100, end_ns=i*100+90, onload_ns=0, attention_ns=80 if i == 4 else 5,
                                observe_read_queue_ns=20 if i == 12 else 0, writeback_ns=70 if i == 29 else 2))
        sample.finish()
        self.assertEqual(len(set(samples)), 40)
        self.assertTrue({5, 13, 30} <= set(samples))

    def test_scheduler_matches_run_and_archive_strips_identifiers(self):
        from .test_field_archive import report, lines
        run, events = report()
        start = run["replay"]["run_start_ns"]
        rows = [dict(event="system_interval", start_ns=start, end_ns=start + 20_000_000, layers_ended=4,
                     peak_attention_ns=11_000_000, main_runqueue_ns=500, slow_attention_ends=1, private="private-site"),
                dict(event="system_summary", status="DIAGNOSTIC", clock="monotonic_ns", samples=1,
                     start_ns=start, end_ns=start + 20_000_000, replay_returncode=0,
                     trace=dict(run_id=run["run_id"], run_start_ns=start, layers_seen=4, layers_overlapping=4,
                                partial_tail=False))]
        with TemporaryDirectory() as root:
            base = Path(root)
            folder = base / "matrix"
            folder.mkdir()
            path = folder / "r1-staged.system.jsonl"
            path.write_text("".join(json.dumps(row) + "\n" for row in rows))
            (folder / "r1-staged.json").write_text(json.dumps(run))
            (folder / "r1-staged.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
            summary = scheduler_summary(path, run)
            self.assertEqual(summary["with_slow_ends"]["metrics"]["main_runqueue_ns"]["p50"], 500)
            archive.make_plan(base / "plan", ["matrix"])
            archive.build(base / "plan", base / "out")
            out = base / "out" / "samples-01.jsonl"
            self.assertNotIn("private-site", out.read_text())
            self.assertEqual(lines(out)[-1]["time_ns"], 0)
            with self.assertRaisesRegex(ValueError, "unmatched"):
                scheduler_summary(path, dict(run, run_id="another"))

    def test_incremental_with_two_workers_and_receipts(self):
        from .test_growing_replay import GrowingTests
        from .replay_workload import ReplaySpec
        spec = ReplaySpec(requests=4, steps=8, context_rows=8, layers=2, topk=4, hot_rows=4,
                          pattern="window", locality_rows=4)
        kwargs = dict(layout="split-kv", budget=8192, workers=2, depth=2)
        baseline = GrowingTests().run_case(spec, "pool", **kwargs)
        with patch.dict(os.environ, HISPARSE_ASYNC_SEAL_DEPTH="4", HISPARSE_ASYNC_SEAL_WORKERS="2",
                        HISPARSE_PRIVATE_DATA_RECEIPT="1", HISPARSE_REPLAY_OBSERVE_EVERY="1"):
            data, *trace = GrowingTests().run_case(spec, "pool", scoped=True, **kwargs)
        self.assertEqual(tuple(trace), baseline[1:])
        self.assertEqual(data["decode_commits"], data["transfer"]["seal_confirmed"])
        self.assertEqual(data["sdk"]["write_data_receipts"], 64)
        self.assertEqual(data["decode_unsealed_bytes"], 0)
