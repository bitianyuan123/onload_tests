import os
from unittest import TestCase, skipUnless
from unittest.mock import patch

import torch

from hisparse_onload import ops
from hisparse_onload.miss_queue import MissQueue
from . import fusion_policy, read_replay, residency_matched as matched
from .r9_fusion_grid import grid
from .r9_private_loopback import run
from .replay_kv import KVShape
from .replay_workload import ReplaySpec


class MissQueueTests(TestCase):
    def _exercise(self, device):
        q = MissQueue(device, slots=3, layers=2, hot_rows=512, width=516)
        plan = torch.tensor([[(i, i) for i in range(512)] + [(0, 0), (256, 256)]] * 2,
                            dtype=torch.int32, device=device)
        bindings = [(2, 513), (0, 513)]
        a, b = q.produce(plan, 1, bindings)
        self.assertEqual(a.tolist(), [[i, i] for i in range(512)])
        self.assertEqual(a.tolist(), b.tolist())
        with self.assertRaises(RuntimeError):
            q.produce(plan, 0, bindings)
        q.complete(True)
        self.assertEqual([len(p) for p in q.produce(plan, 1, bindings)], [0, 0])
        q.complete(True)
        q.reset_slot(2)
        plan[1, 38, 0] = 512
        a, b = q.produce(plan, 1, bindings)
        self.assertEqual(len(a), 512)
        self.assertEqual(b.tolist(), [[512, 38]])
        q.complete(True)
        self.assertEqual([len(p) for p in q.produce(plan, 0, bindings)], [512, 512])
        q.complete(False)
        with self.assertRaises(RuntimeError):
            q.reset_slot(0)

    def test_deduplicate_hits_mixed_reuse_failure(self):
        self._exercise("cpu")

    @skipUnless(torch.cuda.is_available() and hasattr(ops._native(), "hisparse_queue_misses"),
                "requires R9 CUDA miss queue")
    def test_device_queue_nondefault_stream(self):
        with torch.cuda.stream(torch.cuda.Stream()):
            self._exercise("cuda")
            q = MissQueue("cuda", slots=1, layers=1, hot_rows=4, width=2)
            with self.assertRaisesRegex(ValueError, "conflicting"):
                q.produce(torch.tensor([[[1, 3], [2, 3]]], device="cuda", dtype=torch.int32), 0, [(0, 4)])

    def test_bad_rows_ownership_and_alias(self):
        for rows in ([[1, 0], [2, 0]], [[2, 2]], [[2, -1]], [[3, 0]], [[-1, 1]]):
            q = MissQueue("cpu", slots=2, layers=1, hot_rows=2, width=2)
            with self.assertRaises(ValueError):
                q.produce(torch.tensor([rows], dtype=torch.int32), 0, [(1, 3)])
            self.assertTrue(q.failed)
        q = MissQueue("cpu", slots=2, layers=1, hot_rows=2, width=2)
        with self.assertRaisesRegex(ValueError, "overlap"):
            q.produce(q.tags.view(2, 1, 2), 0, [(0, 3), (1, 3)])
        with self.assertRaises(ValueError):
            q.produce(torch.zeros((2, 2, 2), dtype=torch.int32), 0, [(0, 3), (0, 3)])
        self.assertFalse(q.failed)


class FusionTests(TestCase):
    def test_growing_queue_and_partial_cache(self):
        spec = ReplaySpec(requests=4, steps=16, context_rows=8, layers=2, topk=4,
                          hot_rows=4, pattern="uniform", repeats=1)
        evidence = set()
        for mode, arm in zip(("staged", "required"), read_replay.PULL):
            for cache in (0, 4096):
                env = dict(HISPARSE_PULL_JOIN=1, HISPARSE_JOIN_ROW_BYTES=cache,
                           HISPARSE_JOIN_OVERLAP_GRANULE=32, HISPARSE_JOIN_FILL_BPS=1 << 30)
                shape = KVShape(4, 1, 2, "float16", "split-kv")
                rows = fusion_policy.cache_options(arm, shape, env)
                d, r, link = run(mode, pooled=True, join=True, delta=2, bound=True, queue=True, rows=rows, spec=spec)
                metrics = read_replay.pull_metrics(d, arm, env)
                evidence.add((r["trace_id"], d["miss_rows"], d["selected_onload_bytes"], d["verified_attention_outputs"]))
                q = d["miss_queue"]
                self.assertEqual(q["requests"], 128)
                self.assertEqual(q["miss_rows"], d["miss_rows"])
                self.assertEqual(q["record_bytes"], 8*(q["requests"] + q["miss_rows"]))
                self.assertEqual(d["verified_decode_rows"], 128)
                self.assertEqual(link.server.stats()["live_scopes"], 0)
                self.assertEqual(metrics["pull_demand_prepare_calls"], 0)
                self.assertEqual(metrics["pull_selected_bytes"] + metrics.get("row_hit_bytes", 0), d["selected_onload_bytes"])
                if cache:
                    self.assertEqual(metrics["row_join_groups"], d["pull_join_groups"])
                    if mode == "staged":
                        self.assertGreater(metrics["row_partial_batches"], 0)
                        self.assertEqual(metrics["row_direct_slot_bytes"], metrics["pull_total_wire_bytes"])
                    for k in ("row_join_groups", "row_hit_bytes", "row_inflight", "row_fill_errors"):
                        with patch.dict(d["transfer"], {k: -1}), self.assertRaises(ValueError):
                            read_replay.pull_metrics(d, arm, env)
                else:
                    with patch.dict(env, HISPARSE_NATIVE_READ=1), self.assertRaisesRegex(ValueError, "native"):
                        read_replay.pull_metrics(d, arm, env)
        self.assertEqual(len(evidence), 1)

    def test_all_hot_and_tails(self):
        seen = set()
        for mode in ("staged", "required"):
            args = dict(mode=mode, pooled=True, join=True, queue=True)
            d, r, _ = run(**args, spec=ReplaySpec(requests=4, steps=10, context_rows=8, layers=2,
                                                  topk=4, hot_rows=4, pattern="controlled", miss_count=0))
            self.assertEqual(d["miss_queue"]["empty"], 72)
            self.assertEqual(d["transfer"]["pull_joined_calls"], 4)
            d, r, _ = run(**args, batch=0)
            self.assertGreater(d["transfer"]["read_tail_selected_bytes"], 0)
            seen.add((r["trace_id"], d["selected_onload_bytes"]))
        self.assertEqual(len(seen), 1)

    def test_fusion_grid(self):
        for routes in ("full", "pull"):
            for local in (False, True):
                policies = grid("screen", {}, routes=routes, local=local, mapped_bytes=(1<<25) if local else 0)
                for label, opts in policies.items():
                    p = matched.plan("screen", read_matrix=routes, five=local, group="strategy", policies=opts)
                    for arm in read_replay.PULL:
                        env = p["policies"][arm]["env"]
                        self.assertEqual(env["HISPARSE_PULL_JOIN"], int(label != "serial"))
                        self.assertEqual(env["HISPARSE_PULL_JOIN_REQUESTS"], 2 if label == "bounded" else 0)
                if local:
                    self.assertIn("mapped", policies)
                for arm, opts in (("ds-local", dict(HISPARSE_MISS_QUEUE_WIDTH=1)),
                                  ("pull-gpu", dict(HISPARSE_JOIN_ROW_BYTES=1, HISPARSE_PULL_JOIN=1)),
                                  ("pull-host", dict(HISPARSE_MAPPED_HISTORY_BYTES=32)),
                                  ("pull-host", dict(HISPARSE_MISS_QUEUE_WIDTH=1, HISPARSE_PULL_JOIN=1))):
                    with self.assertRaises(ValueError):
                        matched.plan("screen", read_matrix=routes, five=local, group="strategy",
                                     policies={arm: dict(env=opts)})

    def test_audit_rejects_cpu_reference(self):
        d = dict(miss_queue=dict(device="cpu"))
        with self.assertRaises(ValueError):
            fusion_policy.audit(d, dict(HISPARSE_MISS_QUEUE_WIDTH=4))
        with self.assertRaises(ValueError):
            fusion_policy.audit({"mapped_history_mode": "cpu-reference"}, dict(HISPARSE_MAPPED_HISTORY_BYTES=16))

    def test_audit_checks_native_split_and_every_cuda_tile(self):
        q = dict(device="cuda", width=8, batches=1, requests=2, empty=1, miss_rows=3,
                 input_rows=16, record_bytes=40, native_groups=1)
        tx = dict(pull_joined_tiles=2, pull_joined_cuda_kernels=2)
        data = dict(transfer=tx, miss_queue=q, miss_rows=3, attention_batches=1, topk_rows=16)
        env = dict(HISPARSE_MISS_QUEUE_WIDTH=8, HISPARSE_NATIVE_READ=1)
        self.assertEqual(fusion_policy.audit(data, env)["miss_queue_native_groups"], 1)
        for obj, flags in ((q, dict(native_groups=0)), (tx, dict(pull_joined_cuda_fallbacks=1)),
                           (tx, dict(pull_joined_cuda_kernels=1))):
            with patch.dict(obj, flags), self.assertRaises(ValueError):
                fusion_policy.audit(data, env)

    def test_installed_issuer_override(self):
        with patch.dict(os.environ, HISPARSE_NATIVE_READ="1"):
            fusion_policy.configure("pull-gpu", None, {})
            self.assertEqual(os.environ["HISPARSE_READ_ISSUER"], "native")
            os.environ["HISPARSE_NATIVE_READ"] = "0"
            fusion_policy.configure("pull-host", None, {})
            self.assertEqual(os.environ["HISPARSE_READ_ISSUER"], "python")

    def test_native_split_and_odd_byte_input(self):
        try:
            from _hisparse_read_plan import split_misses
        except ImportError:
            self.skipTest("requires native planner")
        plan = torch.tensor([[67, 5], [3, 7], [63, 12], [4, 8]], dtype=torch.int32).numpy()
        self.assertEqual(split_misses(plan, 64, 65), ({0: [(3, 7), (63, 12), (4, 8)]}, [(67, 5)]))
        for raw, width in ((b"x", 64), (plan, 0), (b"\xff" * 8, 4)):
            with self.assertRaises(ValueError):
                split_misses(raw, width, 4)

    def test_matched_shortcut_compares_actual_pull_pair(self):
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from . import residency_matrix
        p = matched.plan("screen", group="strategy", read_matrix="pull", rounds=1)
        result = dict(plan_id=residency_matrix._hash(p), notes=[], medians={}, paired_changes={},
                      trials={arm: [dict(samples=1, pull_steady_bytes=8)] for arm in read_replay.PULL})
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "plan.json").write_text(json.dumps(p))
            for phase, arm in p["jobs"]:
                run = dict(provenance=dict(placement_id="site", store_client_id="common", client_id=arm),
                           holder_target=False, data=dict(cache_phases=dict(later=dict(read_rh2d_pages=1))))
                (root / f"{phase}-{arm}.json").write_text(json.dumps(run))
            self.assertIn("screening_only", matched.review(root, "strategy", result=result)["exclusions"])
            run["provenance"]["store_client_id"] = "changed"
            (root / "check-pull-host.json").write_text(json.dumps(run))
            with self.assertRaisesRegex(ValueError, "client"):
                matched.review(root, "strategy", result=result)
