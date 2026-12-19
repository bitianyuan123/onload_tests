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
        for arm in ("ds-local", "required"):
            with self.assertRaises(ValueError):
                plan(arms=[arm], policies={arm: dict(env=env)})
        with self.assertRaises(ValueError):
            plan(arms=["staged"], policies=dict(staged=dict(env=env, host_cache_bytes=65536)))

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
