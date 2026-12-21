"""Deterministic ordering, overlap, error propagation and resource limits for private history."""

import os
import unittest
from dataclasses import replace
from threading import Event
from unittest.mock import patch

from hisparse_onload.ops import _quarantined
from onload_tests.fixture import NativeKVFixture, fixture_store
from onload_tests.replay_kv import KVShape, ReplayKV
from onload_tests.replay_workload import ReplaySpec, run_replay


class ReplayLifecycleTests(unittest.TestCase):
    shape = KVShape(4, 1, 2, layout="split-kv")
    spec = ReplaySpec(requests=4, steps=3, context_rows=16, layers=2, topk=2, hot_rows=4,
                      pattern="controlled", miss_count=1)

    def backend(self, window=1024, write=128, depth=2, workers=1, **options):
        self.client = NativeKVFixture()
        with patch.dict(os.environ, HISPARSE_PROFILE="1", HISPARSE_ASYNC_WRITE_BYTES=str(write),
                        HISPARSE_ASYNC_CLOSE_DEPTH=str(depth), HISPARSE_PUBLISH_WORKERS=str(workers),
                        HISPARSE_CLOSE_BATCH_SIZE="16"):
            store = fixture_store(window, client=self.client)
            kv = ReplayKV(self.shape, context_rows=self.spec.context_rows, layers=self.spec.layers,
                          hot_rows=self.spec.hot_rows, store=store, **options)
        self.addCleanup(kv.close)
        return kv

    def assert_drained(self, kv):
        self.assertFalse(kv.requests)
        self.assertFalse(self.client.objects)
        self.assertEqual(kv.store.window_used, 0)
        self.assertLessEqual(kv.store.peak_window_bytes, kv.store.window_bytes)
        if kv.lifecycle:
            self.assertFalse(kv.lifecycle.pending)
            self.assertFalse(kv.lifecycle.retiring)

    def test_same_schedule_and_outputs_with_bounded_writes_and_retirements(self):
        signatures = set()
        for write, depth, workers in ((0, 0, 1), (128, 0, 1), (0, 2, 1), (128, 1, 2)):
            with self.subTest(write=write, depth=depth):
                kv = self.backend(write=write, depth=depth, workers=workers)
                replay = run_replay(self.spec, kv, max_active=2, batch_size=1)
                data = kv.stats()
                self.assert_drained(kv)
                self.assertEqual(data["created_objects"], 64)
                self.assertEqual(data["verified_attention_outputs"], 24)
                signatures.add((replay["trace_id"], replay["batch_schedule_id"],
                                data["selected_onload_bytes"], data["issued_shards"]))
                for entry in replay["per_request"]:
                    self.assertLessEqual(entry["arrival_ms"], entry["admit_ms"])
                    self.assertLessEqual(entry["admit_ms"], entry["history_ready_ms"])
                    self.assertLessEqual(entry["history_ready_ms"], entry["first_ms"])
                if write or depth:
                    life = data["lifecycle"]
                    self.assertEqual(life["peak_accounted_requests"], 2)
                    self.assertEqual(life["peak_accounted_source_bytes"], 1024)
                    self.assertLessEqual(life.get("peak_retiring_bytes", 0), depth * 512)
                    self.assertLessEqual(life.get("peak_pending_histories", 0), 2)
                    self.assertEqual(life.get("history_completed", 0), 4 if write else 0)
                    self.assertEqual(life.get("retire_completed", 0), 4 if depth else 0)
        self.assertEqual(len(signatures), 1)

    def test_write_and_retirement_overlap_other_requests_but_never_their_own(self):
        kv = self.backend()
        writing, retiring, first_token, last_token = (Event() for _ in range(4))
        write, dispose, layer = kv._write_history, kv._dispose, kv.layer

        def publish(state, rid):
            if rid == 1:
                writing.set()
                self.assertTrue(first_token.wait(3))
            write(state, rid)

        def close(state):
            self.assertIsNone(state.hot)
            self.assertFalse(state.pages)
            retiring.set()
            self.assertTrue(last_token.wait(3))
            dispose(state)

        def consume(layer_id, selections):
            selection, = selections
            self.assertNotIn(selection.request_id, kv.lifecycle.pending)
            if selection.request_id == 0 and selection.step == 0 and layer_id == 0:
                self.assertTrue(writing.wait(3))
                first_token.set()
            if selection.request_id == 1 and selection.step == 2 and layer_id == 0:
                self.assertTrue(retiring.wait(3))
                last_token.set()
            layer(layer_id, selections)

        with (patch.object(kv, "_write_history", publish), patch.object(kv, "_dispose", close),
              patch.object(kv, "layer", consume)):
            run_replay(replace(self.spec, requests=2), kv, max_active=2, batch_size=1)
        life = kv.stats()["lifecycle"]
        for kind in ("history", "retire"):
            self.assertGreater(life[kind + "_decode_overlap_ns"], 0)
            self.assertLessEqual(life[kind + "_decode_overlap_ns"], life[kind + "_worker_ns"])
        self.assert_drained(kv)

    def test_window_reserves_demand_and_skips_conflicting_async_writes(self):
        kv = self.backend(window=256, io_workers=2)
        run_replay(self.spec, kv, max_active=2, batch_size=1)
        self.assertTrue(kv.stats()["lifecycle"]["history_enabled"])
        run_replay(self.spec, kv, max_active=2, batch_size=2)
        life = kv.stats()["lifecycle"]
        self.assertEqual(life["foreground_reserve_bytes"], 256)
        self.assertEqual(life["history_window_bypasses"], 1)
        self.assertFalse(life["history_enabled"])
        self.assertTrue(life["retire_enabled"])
        self.assert_drained(kv)

    def test_never_starts_future_arrivals_to_hide_setup(self):
        kv = self.backend()
        clock = [0]
        starts = []
        write = kv._write_history

        def publish(state, rid):
            starts.append((rid, clock[0]))
            write(state, rid)

        def advance(seconds):
            clock[0] += round(seconds * 1e9)

        spec = replace(self.spec, requests=2, arrival_offsets_ms=(0, 15))
        with patch.object(kv, "_write_history", publish):
            run_replay(spec, kv, max_active=2, batch_size=1, clock_ns=lambda: clock[0], sleep=advance)
        self.assertEqual(starts, [(0, 0), (1, 15_000_000)])
        self.assert_drained(kv)

    def test_cache_hint_headroom_and_optional_worker_cpu_counters(self):
        kv = self.backend(cache_bytes=256, hint="next-layer", warmup_steps=1, measure_cpu=True)
        run_replay(self.spec, kv, max_active=2, batch_size=1)
        life = kv.stats()["lifecycle"]
        self.assertEqual(life["foreground_reserve_bytes"], 512 + 128)
        self.assertGreater(life["history_thread_cpu_ns"], 0)
        self.assertGreater(life["retire_thread_cpu_ns"], 0)
        self.assert_drained(kv)

    def test_failed_publication_closes_partial_request_and_all_peers(self):
        kv = self.backend()
        write = kv._publish_history_batch

        def fail_after_partial(state, rid, *args):
            write(state, rid, *args)
            if rid == 0:
                raise OSError("lost receipt")

        with (patch.object(kv, "_publish_history_batch", fail_after_partial),
              patch.object(kv, "layer", side_effect=AssertionError("premature attention")),
              self.assertRaisesRegex(OSError, "lost receipt")):
            run_replay(self.spec, kv, max_active=2, batch_size=1)
        self.assertEqual(kv.lifecycle.counts["history_failures"], 1)
        self.assert_drained(kv)

    def test_close_failure_is_not_hidden_by_other_pending_requests(self):
        for depth in (1, 2):
            kv = self.backend(depth=depth)
            dispose = kv._dispose
            failed = []

            def fail_once(state):
                if not failed:
                    failed.append(state)
                    raise TimeoutError("retirement uncertain")
                dispose(state)

            with patch.object(kv, "_dispose", fail_once), self.assertRaisesRegex(TimeoutError, "uncertain"):
                run_replay(replace(self.spec, requests=2), kv, max_active=2, batch_size=2)
            self.assertIs(_quarantined.pop(), failed[0])
            self.assertEqual(kv.lifecycle.counts["retire_failures"], 1)
            self.assertTrue(self.client.objects)
            dispose(failed[0])
            self.assert_drained(kv)

    def test_reject_invalid_bounds_and_unsupported_async_sdk(self):
        for options in (dict(write=63), dict(write=1025), dict(depth=-1), dict(workers=0)):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.backend(**options)
