import os
from threading import Event
from unittest import TestCase
from unittest.mock import patch

import torch

from hisparse_onload.bridge import PageTransfer
from hisparse_onload.ops import DrainError
from hisparse_onload.step_delta import StepWriter, DeltaOptions
from . import residency_matched as matched, residency_matrix as matrix, step_policy, test_growing_replay as growing
from .fixture import NativeKVFixture, fixture_store
from .r9_private_loopback import run
from .r9_step_profile import profile
from .r9_step_grid import grid
from .replay_kv import LAYOUTS
from .replay_workload import ReplaySpec
from .test_residency_breakdown import _capture


class DeltaTests(TestCase):
    def writer(self, layers=2, width=1, budget=128, workers=1):
        client = NativeKVFixture()
        root = fixture_store(4096, client=client)
        tx = PageTransfer(root)
        scopes = [root.private_request() for _ in range(2)]
        self.addCleanup(lambda: self.assertFalse(client.objects))
        for scope in scopes:
            self.addCleanup(scope.close)
        writer = StepWriter(tx, DeltaOptions(width, budget=budget, workers=workers, prepare_step=workers > 1), layers=layers, parts=2, row_bytes=8,
                            hot_rows=8, device=torch.device("cpu"), verify=True)
        self.addCleanup(writer.close)
        rows = [(writer.journal(tx.for_store(scope.store)), 0, torch.arange(8, dtype=torch.uint8) + i)
                for i, scope in enumerate(scopes)]
        return writer, rows

    def test_every_layout_partial_group_and_prompt(self):
        spec = ReplaySpec(requests=3, steps=10, context_rows=9, layers=3, topk=4, hot_rows=4,
                          pattern="window", locality_rows=4)
        for layout in LAYOUTS:
            with self.subTest(layout=layout), patch.dict(os.environ, HISPARSE_DELTA_LAYERS="2"):
                data, *_ = growing.GrowingTests().run_case(spec, "pool", layout)
                self.assertEqual(data["decode_committed_bytes"], 90 * 32)
                self.assertEqual(data["decode_commits"], 120 if layout == "split-kv" else 60)
                self.assertFalse(data["transfer"].get("write_base_read_bytes"))
                self.assertEqual(data["step_delta"]["ack_steps"], 30)

    def test_early_group_in_flight_cannot_publish(self):
        writer, rows = self.writer()
        started, release = Event(), Event()
        scope = rows[0][0].writer.store
        commit = scope.commit_sealed_batch

        def barrier(*args, **kwargs):
            started.set()
            if not release.wait(5):
                raise TimeoutError("test stalled")
            return commit(*args, **kwargs)

        with patch.object(scope, "commit_sealed_batch", barrier):
            try:
                self.assertEqual(writer.append(0, rows), 0)
                self.assertTrue(started.wait(2))
                for journal, *_ in rows:
                    self.assertEqual(journal.committed, 0)
                    with self.assertRaises(IndexError):
                        journal.items(0, 0, None, 0)
            finally:
                release.set()
            self.assertEqual(writer.append(1, rows), 8)
        for journal, _, row in rows:
            self.assertEqual(journal.committed, 1)
            journal.verify(0, [bytes(row)] * 2)
            with self.assertRaises(AssertionError):
                journal.verify(0, [bytes(row), bytes(8)])
        with self.assertRaises(ValueError):
            writer.append(0, rows)

    def test_later_group_can_finish_first_without_early_visibility(self):
        for fail in (False, True):
            writer, rows = self.writer(workers=2)
            finished = Event()
            original = writer._commit
            def reorder(slot, batch, group, *args):
                if group == 0:
                    if not finished.wait(2):
                        raise TimeoutError("commits did not overlap")
                    if fail:
                        raise RuntimeError("earlier group failed")
                result = original(slot, batch, group, *args)
                if group == 1:
                    self.assertFalse(any(j.committed for j, *_ in rows))
                    finished.set()
                return result

            with patch.object(writer, "_commit", reorder):
                writer.append(0, rows)
                if fail:
                    with self.assertRaisesRegex(RuntimeError, "earlier group"):
                        writer.append(1, rows)
                    self.assertFalse(any(j.committed for j, *_ in rows))
                else:
                    self.assertEqual(writer.append(1, rows), 8)
                    for journal, _, row in rows:
                        journal.verify(0, [bytes(row)] * 2)
                self.assertTrue(finished.is_set())

    def test_lost_reply_reconciled_once_per_scope(self):
        writer, rows = self.writer(layers=1)
        store = rows[0][0].writer.store
        commit = store.commit_sealed_batch

        def lose(*args, **kwargs):
            commit(*args, **kwargs)
            raise TimeoutError("lost response")

        with patch.object(store, "commit_sealed_batch", lose), patch.object(
                store, "query_commits", wraps=store.query_commits) as query:
            self.assertEqual(writer.append(0, rows), 4)
            self.assertEqual(len(query.call_args.args[0]), 2)
            query.assert_called_once()

    def test_partial_commit_cancels_whole_step(self):
        writer, rows = self.writer()
        scope = rows[0][0].writer.store
        submit = scope.commit_sealed_batch

        def partial(leases, **kwargs):
            submit(leases[:-1], **kwargs)
            raise TimeoutError("unconfirmed last shard")

        with patch.object(scope, "commit_sealed_batch", partial):
            writer.append(0, rows)
            with self.assertRaises(TimeoutError):
                writer.append(1, rows)
        self.assertTrue(all(j.committed == 0 for j, *_ in rows))
        self.assertEqual(scope.window_used, 0)
        with self.assertRaises(RuntimeError):
            writer.append(0, rows)

    def test_uncertain_prepare_quarantines_every_participant(self):
        writer, rows = self.writer()
        with patch("hisparse_onload.step_delta._quarantined", []), patch.object(
                writer, "_admit_step", side_effect=DrainError("no prepare ACK")):
            writer.append(0, rows)
            with self.assertRaises(DrainError):
                writer.append(1, rows)
        for journal, *_ in rows:
            self.assertTrue(journal.quarantined)
            self.assertEqual(journal.committed, 0)
            self.assertEqual(len(journal.pending_ops), 4)

    def test_cohort_change_budget_and_step_order(self):
        writer, rows = self.writer(budget=31)
        with self.assertRaises(BufferError):
            writer.append(0, rows)
        writer, rows = self.writer()
        writer.append(0, rows)
        with self.assertRaises(ValueError):
            writer.append(1, rows[::-1])
        self.assertFalse(rows[0][0].committed)

    def test_read_prepare_reuse_retire_and_audit(self):
        args = dict(requests=4, steps=12, context_rows=8, layers=2, page_rows=4, heads=1, head_dim=2,
                    topk=4, hot_rows=4, pattern="window", locality_rows=4, layout="split-kv",
                    cache_warmup_steps=1, max_active=2, batch_size=2)
        for mode, arm, width in (("staged", "pull-host", 1), ("required", "pull-gpu", 2)):
            for bound in (False, True):
                with self.subTest(mode=mode, bound=bound):
                    join = mode == "required"
                    options = dict(HISPARSE_DELTA_LAYERS=width, HISPARSE_DELTA_BOUND=int(bound),
                                   HISPARSE_RETIRE_BYTES=1024, HISPARSE_ASYNC_CLOSE_DEPTH=2,
                                   HISPARSE_PRIVATE_DATA_RECEIPT=1, HISPARSE_DELTA_DEPTH=2,
                                   HISPARSE_DELTA_NX_WORKERS=2, HISPARSE_INTEGRITY_MODE=1)
                    p = matched.plan("smoke", group="strategy", read_matrix="full", join_read=join,
                                     workload=args, shared_policy={"env": options})
                    env = p["policies"][arm]["env"]
                    with patch.dict(os.environ, {k: str(v) for k, v in options.items()}, HISPARSE_REPLAY_BATCH_INDEX="1"):
                        data, replay, link = run(mode, pooled=True, join=join, delta=width, bound=bound)
                    self.assertEqual(p["read_capacity"]["objects"], 16 + 96 // width)
                    self.assertEqual(p["read_capacity"]["payload_bytes"], 640)
                    self.assertEqual(data["step_delta"]["objects"], 192 // width)
                    self.assertEqual(link.server.stats()["live_scopes"], 0)
                    self.assertEqual(link.server.stats()["record_get_calls"], 4 + (0 if bound else 48 // width))
                    self.assertEqual(data["retirement"]["completed_bytes"], 1280)
                    self.assertEqual(data["retirement"]["pending_objects"], 0)
                    metrics = step_policy.audit(data, env, p["workload"], replay)
                    self.assertEqual(metrics["delta_ack_batches"], 24)
                    if arm == "pull-host":
                        capture, _ = _capture(p, "check", arm)
                        capture.update(mode=mode, read_capacity=p["read_capacity"], layer_trace_enabled=False,
                                       decode_writeback=True, data=data, max_active=2, batch_size=2, replay=replay,
                                       holder_target=False, read_capabilities=dict(backend="datasystem", device="cuda",
                                       route=mode, intervals="pull", durable=False, host_fill="none"))
                        metrics = matrix.validate(capture, p, "check", arm)
                        self.assertEqual(metrics["pull_sealed_selected_bytes"], 704)
                    data["step_delta"]["ack_steps"] -= 1
                    with self.assertRaises(ValueError):
                        step_policy.audit(data, env, p["workload"], replay)

    def test_step_preparation_diagnostic_and_retirement(self):
        events = []
        with patch.dict(os.environ, HISPARSE_DELTA_PREPARE_STEP="1"):
            data, replay, link = run("required", pooled=True, join=True, delta=1, bound=True, events=events)
        self.assertEqual(data["transfer"]["pull_write_prepare_calls"], 24)
        self.assertEqual(data["step_delta"]["groups"], 48)
        self.assertEqual(data["step_delta"]["step_prepares"], 24)
        self.assertEqual(link.server.stats()["record_get_calls"], 4)
        self.assertEqual(sum(len(e.get("delta_groups", ())) for e in events), 48)
        self.assertEqual(link.server.stats()["live_objects"], 0)

        capture = dict(run_id="test", layer_trace_enabled=True, status="OK", decode_writeback=True, data=data,
                       replay=replay, workload=dict(layers=2), host_cache_policy=dict(warmup_steps=1))
        trace = [dict(event, run_id="test") for event in events]
        parsed = profile(capture, trace)
        self.assertEqual(parsed["steady_batches"], 22)
        self.assertEqual(parsed["totals"]["payload_bytes"], 704)
        del trace[3]["delta_groups"][0]
        with self.assertRaises(ValueError):
            profile(capture, trace)

    def test_grid_controls(self):
        policies = grid("screen", {}, {}, join_requests=2)
        self.assertEqual(len(policies), 12)
        for kind in ("row", "pipe", "grant", "close", "nx", "group", "publish", "page-close"):
            p = matched.plan("screen", group="strategy", read_matrix="full", join_read=True,
                             policies=policies[kind], five=True)
            self.assertEqual(p["policies"]["pull-gpu"]["env"]["HISPARSE_PULL_JOIN_REQUESTS"], 2)
            self.assertNotIn("HISPARSE_PULL_JOIN_REQUESTS", p["policies"]["required"]["env"])

    def test_reject_incompatible_policy(self):
        for flags in (dict(DELTA_DEPTH=3), dict(DELTA_BYTES=1), dict(DELTA_BOUND=1), dict(RETIRE_BATCH=9),
                      dict(PRIVATE_TAIL_BYTES=1024), dict(WRITE_PIPELINE=2), dict(ASYNC_SEAL_DEPTH=2)):
            with self.subTest(flags=flags), self.assertRaises(ValueError):
                matched.plan("screen", shared_policy={"env": {"HISPARSE_" + k: v
                             for k, v in dict(DELTA_LAYERS=2, **flags).items()}})
