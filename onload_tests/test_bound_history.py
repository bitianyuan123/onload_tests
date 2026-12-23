import os
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload.bound_history import publish
from . import read_replay, step_policy
from .r9_fusion_grid import grid
from .r9_private_loopback import run, setup
from .replay_workload import ReplaySpec
from .test_read_segments import PoolKV


class GroupStore(PoolKV):
    supports_immutable_group = True

    def set_immutable_group(self, entries, *, durable):
        for key, data in entries:
            self.set_immutable(key, data, durable=durable)


class FrozenHistoryTests(TestCase):
    def test_two_arms_cross_request_publish_and_authorization(self):
        work = dict(requests=4, layers=2, steps=12, context_rows=8, page_rows=4, topk=4,
                    max_active=2, batch_size=2, layout="split-kv", hot_rows=4, cache_warmup_steps=1)
        for variant in ("both-bound", "both-batch", "both-layers", "both-nx", "batch", "batch-bound"):
            policies = grid("screen", work, write=variant)["joined"]
            for mode, arm in zip(("staged", "required"), read_replay.PULL):
                env = policies[arm]["env"]
                with self.subTest(variant=variant, arm=arm), patch.dict(os.environ, {k: str(v) for k,v in env.items()}), \
                        patch("onload_tests.r9_private_loopback.PoolKV", GroupStore):
                    data, replay, link = run(mode, pooled=True, join=True, delta=2, bound=bool(env.get("HISPARSE_DELTA_BOUND")))
                    step_policy.audit(data, env, work, replay)
                    read_replay.pull_metrics(data, arm, env)
                    self.assertEqual(data["verified_decode_rows"], 96)
                    self.assertEqual(link.server.stats().get("record_get_calls", 0), 28 if variant == "batch" else 4 if variant == "batch-bound" else 0)
                    self.assertFalse(link.kv.objects)

    def test_parallel_groups_and_shared_step_grant(self):
        spec = ReplaySpec(requests=4, steps=12, context_rows=8, layers=4, topk=4, hot_rows=4,
                          pattern="window", locality_rows=4)
        work = dict(requests=4, layers=4, steps=12, context_rows=8, page_rows=4, topk=4,
                    max_active=2, batch_size=2, layout="split-kv", hot_rows=4, cache_warmup_steps=1)
        for variant in ("both-pipe", "both-concurrent"):
            policies = grid("screen", work, write=variant)["joined"]
            for mode, arm in zip(("staged", "required"), read_replay.PULL):
                env = policies[arm]["env"]
                with self.subTest(variant=variant, arm=arm), patch.dict(os.environ, {k: str(v) for k, v in env.items()}), \
                        patch("onload_tests.r9_private_loopback.PoolKV", GroupStore):
                    data, replay, link = run(mode, pooled=True, join=True, delta=2, bound=True, spec=spec)
                    step_policy.audit(data, env, work, replay)
                    read_replay.pull_metrics(data, arm, env)
                    self.assertEqual(data["verified_attention_outputs"], 192)
                    self.assertEqual(data["decode_write_multi_publish_calls"], 48)
                    self.assertEqual(data["transfer"]["pull_write_prepare_calls"], 24)
                    self.assertFalse(link.kv.objects)

    @patch.dict(os.environ, HISPARSE_PRIVATE_DATA_RECEIPT="1")
    def test_recover_lost_reply_and_abort_partial(self):
        for lost in (True, False):
            link, store = setup(bound=True)
            link.kv.get_object_locations = lambda keys: [(len(link.kv.objects[k]), ["B"])
                                                        if k in link.kv.objects else (0, []) for k in keys]
            scope = store.private_request()
            original = scope.store.commit_sealed_batch

            def fail(leases, **kw):
                original(leases if lost else leases[:1], **kw)
                raise TimeoutError("lost receipt")

            with patch.object(scope.store, "commit_sealed_batch", fail):
                entries = [("a", b"abc"), ("b", b"def")]
                if lost:
                    refs, names = publish(scope.store, entries)
                    self.assertEqual([r.op_id for r in refs], list(names))
                else:
                    with self.assertRaises(TimeoutError):
                        publish(scope.store, entries)
            self.assertEqual(store.window_used, 0)
            scope.close()
            link.tx.close()
            self.assertFalse(link.kv.objects)

    def test_reject_multiset_competition(self):
        with self.assertRaises(ValueError):
            grid("screen", {}, write="both-batch", shared={"env": {"HISPARSE_NATIVE_NX_BATCH": 1}})
