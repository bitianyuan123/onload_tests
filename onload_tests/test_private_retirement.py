import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from threading import Event, current_thread
from time import monotonic_ns
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload.ops import DrainError
from hisparse_onload.retirement import PrivateRetirement

from .fixture import fixture_store, NativeKVFixture
from .growing_replay import GrowingHistory
from .r9_private_loopback import run
from .replay_kv import KVShape
from .replay_workload import ReplaySpec, run_replay


@dataclass(frozen=True)
class Ref:
    key: int
    size: int = 32


class RetirementTests(TestCase):
    def queue(self, capacity=1024, **opts):
        q = PrivateRetirement(capacity, **opts)
        self.addCleanup(q.close)
        return q

    def test_batch_across_layers_retry_group_and_finish_in_scope_order(self):
        q = self.queue(max_age_us=1_000_000)
        events = []
        a, b = Mock(), Mock()

        def discard(refs):
            events.append(tuple(r.key for r in refs))
            if len(events) == 1:
                raise OSError("lost delete acknowledgment")

        a.discard_batch.side_effect = b.discard_batch.side_effect = discard
        for i in range(5):
            q.discard((a, b)[i % 2], Ref(i))
        done = q.finish(a, 96, 3, lambda: events.append("close") or "done")
        self.assertFalse(done.cancel())
        self.assertEqual(done.result(timeout=2), "done")
        q.drain()
        self.assertEqual(events, [(0, 2, 4), (0, 2, 4), (1, 3), "close"])
        stats = q.stats()
        self.assertEqual(stats["retries"], 1)
        self.assertEqual(stats["discard_batches"], 2)
        self.assertEqual(stats["discard_calls"], 3)
        self.assertEqual(stats["completed_objects"], 8)
        self.assertEqual(stats["completed_bytes"], 256)
        self.assertEqual(stats["pending_bytes"], 0)

    def test_capacity_includes_inflight_and_forces_partial_batch(self):
        q = self.queue(32, max_age_us=1_000_000)
        inside, release = Event(), Event()
        scope = Mock()

        def discard(refs):
            if refs[0].key == 0:
                inside.set()
                self.assertTrue(release.wait(3))

        scope.discard_batch.side_effect = discard
        q.discard(scope, Ref(0))
        with ThreadPoolExecutor(1) as executor:
            next_job = executor.submit(q.discard, scope, Ref(1))
            try:
                self.assertTrue(inside.wait(2))
                self.assertFalse(next_job.done())
                self.assertEqual(q.stats()["pending_bytes"], 32)
            finally:
                release.set()
            next_job.result(timeout=2)
        q.drain()
        self.assertEqual(q.stats()["backpressure_events"], 1)
        self.assertEqual(q.stats()["peak_bytes"], 32)

    def test_many_tiny_jobs_have_a_separate_count_bound(self):
        q = self.queue(4096, batch_size=1)
        first, release = Event(), Event()
        scope = Mock()

        def discard(refs):
            first.set()
            self.assertTrue(release.wait(3))

        scope.discard_batch.side_effect = discard
        for i in range(4):
            q.discard(scope, Ref(i, 1))
        self.assertTrue(first.wait(2))
        with ThreadPoolExecutor(1) as executor:
            producer = executor.submit(q.discard, scope, Ref(4, 1))
            try:
                self.assertEqual(q.stats()["pending_jobs"], 4)
                self.assertFalse(producer.done())
            finally:
                release.set()
            producer.result(timeout=2)
        q.drain()
        self.assertEqual(q.stats()["peak_jobs"], 4)
        self.assertEqual(q.stats()["completed_objects"], 5)

    def test_idle_expiry_and_oversize_synchronous_fallback(self):
        fired = Event()
        scope = Mock()
        scope.discard_batch.side_effect = lambda refs: fired.set()
        q = self.queue(64, max_age_us=1000)
        q.discard(scope, Ref(0))
        self.assertTrue(fired.wait(2))
        q.discard(scope, Ref(1, 65))
        scope.discard.assert_called_once_with(Ref(1, 65))
        done = q.finish(scope, 80, 1, lambda: "closed")
        self.assertEqual(done.result(timeout=1), "closed")
        self.assertEqual(q.stats()["inline_objects"], 1)
        self.assertEqual(q.stats()["inline_scopes"], 1)
        self.assertEqual(q.stats()["completed_objects"], 1)

    @patch("hisparse_onload.retirement._quarantined", [])
    def test_unknown_dma_does_not_retry_close_or_hide_later_work(self):
        q = self.queue(max_age_us=1_000_000, retry_limit=3)
        bad, other = Mock(), Mock()
        bad.discard_batch.side_effect = DrainError("DMA not confirmed")
        q.discard(bad, Ref(0))
        q.discard(other, Ref(1))
        pending = q.finish(bad, 128, 4, bad.close)
        with self.assertRaises(DrainError):
            pending.result(timeout=2)
        other.discard_batch.assert_called_once_with((Ref(1),))
        bad.close.assert_not_called()
        with self.assertRaises(DrainError):
            q.discard(other, Ref(2))
        with self.assertRaises(DrainError):
            q.close()
        self.assertEqual(q.stats()["retries"], 0)
        self.assertEqual(q.stats()["failures"], 1)
        self.assertEqual(q.stats()["quarantined_bytes"], 160)
        self.assertEqual(q.stats()["completed_bytes"], 32)
        self.assertEqual(q.stats()["pending_bytes"], 0)

    @patch("hisparse_onload.retirement._quarantined", [])
    def test_sdk_guard_prevents_retirement(self):
        client = NativeKVFixture()
        scope = fixture_store(4096, client=client).private_request()
        ref = scope.put("v0", b"secret")
        guard = scope.store.acquire_cached_read_guard(ref)
        q = self.queue(retry_limit=0)
        try:
            q.discard(scope, ref)
            with self.assertRaises(BufferError):
                q.close()
            self.assertIn(ref.key, client.objects)
            self.assertEqual(q.stats()["completed_objects"], 0)
        finally:
            guard.release()
            scope.close()
        self.assertFalse(client.objects)

    def test_config(self):
        for kwargs in (dict(capacity_bytes=-1), dict(capacity_bytes=1, batch_size=501),
                       dict(capacity_bytes=1, max_age_us=-1), dict(capacity_bytes=1, retry_limit=9)):
            with self.assertRaises(ValueError):
                PrivateRetirement(**kwargs)


@patch.dict(os.environ, HISPARSE_RETIRE_BYTES="4096", HISPARSE_RETIRE_MAX_US="1000000",
            HISPARSE_RETIRE_BATCH="64", HISPARSE_RETIRE_RETRIES="1", HISPARSE_ASYNC_CLOSE_DEPTH="2",
            HISPARSE_PROFILE="1", HISPARSE_PRIVATE_TAIL_BYTES="0", HISPARSE_DELTA_LAYERS="0")
class ReplayRetirementTests(TestCase):
    spec = ReplaySpec(requests=4, steps=9, context_rows=8, layers=2, topk=2, hot_rows=4,
                      pattern="controlled", miss_count=1)

    def backend(self, window=1 << 16, client=None):
        client = client or NativeKVFixture()
        store = fixture_store(window, client=client)
        kv = GrowingHistory(KVShape(4, 1, 2, "float16"), context_rows=self.spec.context_rows,
                            decode_steps=self.spec.steps, hot_rows=self.spec.hot_rows,
                            layers=self.spec.layers, store=store, warmup_steps=1)
        self.addCleanup(kv.close)
        return client, kv

    def test_replacing_committed_pages_and_scopes_matches_sync(self):
        traces = set()
        for depth, budget in ((0, 0), (0, 4096), (2, 4096)):
            with patch.dict(os.environ, HISPARSE_ASYNC_CLOSE_DEPTH=str(depth), HISPARSE_RETIRE_BYTES=str(budget)):
                client, kv = self.backend()
                replay = run_replay(self.spec, kv, max_active=2, batch_size=2)
                data = kv.stats()
                traces.add((replay["trace_id"], replay["batch_schedule_id"], data["selected_onload_bytes"]))
                self.assertFalse(client.objects)
                self.assertEqual(kv.store.window_used, 0)
                self.assertEqual(data["verified_decode_rows"], 72)
                self.assertEqual(data["verified_attention_outputs"], 72)
                self.assertGreater(data["decode_superseded_objects"], 0)
                if budget:
                    stats = data["retirement"]
                    self.assertEqual(stats["superseded_objects"], data["decode_superseded_objects"])
                    self.assertLess(stats["discard_batches"], stats["superseded_objects"])
                    self.assertEqual(stats["completed_scopes"], 4 if depth else 0)
                    self.assertEqual(stats["submitted_objects"], stats["completed_objects"])
                    self.assertEqual(stats["submitted_bytes"], stats["completed_bytes"])
                    self.assertLessEqual(stats["peak_bytes"], budget)
                    self.assertEqual(stats["pending_bytes"], 0)
        self.assertEqual(len(traces), 1)

    def test_retirement_overlaps_next_admission_at_single_active_request(self):
        client, kv = self.backend()
        entered, proceed = Event(), Event()
        dispose, admit = kv._dispose, kv.admit

        def close(state):
            self.assertIsNone(state.hot)
            self.assertIsNone(state.decode_values)
            self.assertIsNone(state.journal)
            self.assertEqual(len(state.pages), 0)
            entered.set()
            self.assertTrue(proceed.wait(3))
            dispose(state)

        def next_request(rid):
            admit(rid)
            if rid == 1:
                self.assertTrue(entered.wait(3))
                proceed.set()

        with patch.object(kv, "_dispose", close), patch.object(kv, "admit", next_request):
            run_replay(self.spec, kv, max_active=1, batch_size=1)
        self.assertFalse(client.objects)
        self.assertGreaterEqual(kv.stats()["lifecycle"]["peak_accounted_requests"], 2)

    @patch.dict(os.environ, HISPARSE_ASYNC_WRITE_BYTES="64", HISPARSE_PUBLISH_WORKERS="1",
                HISPARSE_DELTA_LAYERS="2", HISPARSE_DELTA_DEPTH="4")
    def test_history_reserves_one_concurrent_delta_group_plus_reads(self):
        for capacity, allowed in ((159, False), (160, True)):
            _, kv = self.backend(capacity)
            kv.lifecycle.configure(self.spec, 2, 2, kv, monotonic_ns)
            profile = kv.lifecycle.stats()
            self.assertEqual(profile["delta_reserve_bytes"], 2 * 2 * 8)
            self.assertEqual(profile["foreground_reserve_bytes"], 96)
            self.assertEqual(profile["history_enabled"], allowed)

    def test_async_placement_probe_failure_is_reported_after_cleanup(self):
        client, kv = self.backend()
        publish, owner = kv._write_history, current_thread()
        probes = []

        def history(state, rid):
            publish(state, rid)
            if rid == 0:
                ref = next(iter(state.pages.values()))
                state.sampled[ref.key] = ref

        def probe(state, refs, initial):
            if not initial:
                probes.append((current_thread(), tuple(refs)))
                raise ValueError("failed placement evidence")

        with patch.object(kv, "_write_history", history), patch.object(kv, "_check_placement", probe):
            with self.assertRaisesRegex(ValueError, "failed placement evidence"):
                run_replay(self.spec, kv, max_active=2, batch_size=2)
        self.assertEqual(len(probes), 1)
        self.assertIsNot(probes[0][0], owner)
        self.assertEqual(len(probes[0][1]), 1)
        self.assertFalse(client.objects)
        self.assertEqual(kv.stats()["lifecycle"]["retire_probe_failures"], 1)
        self.assertEqual(kv.stats()["retirement"]["quarantined_bytes"], 0)

    @patch.dict(os.environ, HISPARSE_ASYNC_CLOSE_DEPTH="0", HISPARSE_DELTA_LAYERS="2",
                HISPARSE_SCOPED_READS="1", HISPARSE_READ_POLICY="page")
    def test_delta_without_background_history_checks_joint_window_before_admission(self):
        client, kv = self.backend(159)
        with self.assertRaisesRegex(ValueError, r"window_bytes >= 160 .*commit=32, reads=128"):
            run_replay(self.spec, kv, max_active=2, batch_size=2)
        self.assertNotIn("created_objects", kv.counts)
        self.assertFalse(client.objects)
        client, kv = self.backend(160)
        run_replay(self.spec, kv, max_active=2, batch_size=2)
        life = kv.stats()["lifecycle"]
        self.assertEqual(life["delta_read_reserve_bytes"], 128)
        self.assertEqual(life["delta_history_reserve_bytes"], 0)
        self.assertFalse(life["history_enabled"])
        self.assertFalse(client.objects)

    @patch.dict(os.environ, HISPARSE_ASYNC_CLOSE_DEPTH="0", HISPARSE_DELTA_LAYERS="2",
                HISPARSE_SCOPED_READS="1", HISPARSE_READ_POLICY="exact", HISPARSE_INTEGRITY_MODE="standard")
    def test_exact_staged_reads_reserve_selected_rows_and_interval_scratch(self):
        from .test_exact_reads import Packed
        client, kv = self.backend(96, Packed())
        before = dict(client.objects)
        run_replay(self.spec, kv, max_active=2, batch_size=2)
        life = kv.stats()["lifecycle"]
        self.assertEqual(life["delta_read_reserve_bytes"], 64)
        self.assertEqual(life["foreground_reserve_bytes"], 96)
        self.assertTrue(client.requests)
        self.assertEqual(client.objects, before)

    @patch.dict(os.environ, HISPARSE_ASYNC_WRITE_BYTES="64", HISPARSE_PUBLISH_WORKERS="1",
                HISPARSE_DELTA_LAYERS="2", HISPARSE_STAGED_LEASE_BYTES="128",
                HISPARSE_SCOPED_READS="0", HISPARSE_READ_POLICY="page")
    def test_retained_reads_cannot_spend_the_delta_and_history_reserve(self):
        with patch.dict(os.environ, HISPARSE_STAGED_LEASE_RESERVE_BYTES="159"):
            client, kv = self.backend(192)
            with self.assertRaisesRegex(ValueError, r"HISPARSE_STAGED_LEASE_RESERVE_BYTES >= 160 .*window_bytes >= 288"):
                run_replay(self.spec, kv, max_active=2, batch_size=2)
            self.assertFalse(client.objects)
        for window, reserve, expected in ((192, 160, 32), (288, 0, 128)):
            with patch.dict(os.environ, HISPARSE_STAGED_LEASE_RESERVE_BYTES=str(reserve)):
                client, kv = self.backend(window)
                run_replay(self.spec, kv, max_active=2, batch_size=2)
                life = kv.stats()["lifecycle"]
                self.assertEqual(life["delta_retained_limit_bytes"], expected)
                self.assertEqual(life["delta_history_reserve_bytes"], 64)
                self.assertTrue(life["history_enabled"])
                self.assertFalse(client.objects)
                self.assertEqual(kv.store.window_used, 0)

    def test_journal_only_delta_retirement_charges_full_payload(self):
        for mode in ("staged", "required"):
            with self.subTest(mode=mode):
                data, _, _ = run(mode, delta=2, pooled=True, join=mode == "required")
                stats = data["retirement"]
                self.assertEqual(data["lifecycle"]["delta_read_reserve_bytes"], 0)
                self.assertEqual(data["lifecycle"]["foreground_reserve_bytes"], 2 * 2 * 8)
                self.assertEqual(stats["completed_scopes"], 4)
                self.assertEqual(stats["completed_objects"], 128)
                self.assertEqual(stats["completed_bytes"], 1280)
                self.assertEqual(stats["superseded_objects"], 0)
                self.assertEqual(stats["pending_jobs"], 0)

    def test_pull_scopes_drain_before_gpu_target_reuse_in_both_modes(self):
        for mode in ("staged", "required"):
            with self.subTest(mode=mode):
                data, _, _ = run(mode, batch=4, pooled=True, join=mode == "required")
                stats = data["retirement"]
                self.assertEqual(data["verified_decode_rows"], 96)
                self.assertEqual(stats["completed_scopes"], 4)
                self.assertEqual(stats["completed_objects"], 80)
                self.assertEqual(stats["completed_bytes"], 1280)
                self.assertEqual(stats["superseded_objects"], 0)
                self.assertEqual(stats["pending_bytes"], 0)
                self.assertEqual(stats["failures"], 0)
                self.assertGreater(stats["cache_drain_ns"], 0)
