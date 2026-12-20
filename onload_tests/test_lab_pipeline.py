from concurrent.futures import Future
from pathlib import Path
from types import SimpleNamespace
import unittest

import numpy as np
import torch

from hisparse_onload import DrainError
from hisparse_onload.lab_local import HostConsumer, LocalSession
from hisparse_onload.lab_ranges import C4, DirectGather, plan_c4, tiles
from hisparse_onload.ops import _quarantined
from hisparse_onload.private_tail import PrivateTail

from .lab_campaign import args_for, cases, paired, plan, pooled
from .lab_staged import _options, arguments
from .lab_tail import SnapshotWriter
from .test_lab_ranges import _store


class Delayed(HostConsumer):
    def __init__(self):
        self.pending = None
        self.fail = False

    def submit(self, *args):
        if self.pending is not None:
            raise AssertionError("slot overwritten")
        self.pending = args
        return {}

    def finish(self):
        if self.fail:
            raise RuntimeError("lost event")
        self.copy(*self.pending)
        self.pending = None
        return 5


class PipelineTest(unittest.TestCase):
    def setUp(self):
        from hisparse_onload import PageTransfer

        self.store = _store()
        self.tx = PageTransfer(self.store, profile=True)
        self.session = LocalSession(self.store, torch.device("cpu"))
        self.pages = []
        self.dst = torch.zeros(C4.page_bytes, dtype=torch.uint8)
        self.consumers = [Delayed(), Delayed()]
        self.gather = DirectGather(self.store, self.session, self.consumers[0], "exact", pipeline="tiled",
                                   tile_pages=1, second=self.consumers[1])
        for i in range(3):
            owner = self.store.private_request()
            ref = owner.store.put("test", bytes([i + 1]) * C4.page_bytes)
            self.pages.append(SimpleNamespace(owner=owner, transfer=self.tx.for_store(owner.store),
                                              ref=ref, users=1))
        self.gather.prepare(self.pages)

    def tearDown(self):
        self.gather.close()
        for page in self.pages:
            page.owner.close()
        self.assertEqual(self.store.window_used, 0)

    def reads(self):
        return [(p.transfer, None, (p.ref, self.dst, C4, C4, [(12, i)])) for i, p in enumerate(self.pages)]

    def test_double_buffer_recycle_and_visibility(self):
        self.gather.gather(self.reads(), stream=None)
        self.assertEqual(len(self.session.active), 2)
        self.assertEqual(self.dst[0], 1)
        self.assertEqual(self.dst[576], 0)
        with self.assertRaises(RuntimeError):
            self.session.retire(self.pages[0].ref)
        with self.assertRaises(BufferError):
            self.session.transfer([self.pages[0].ref], [(0, 0, 0, 8)])
        self.gather.drain()
        for i in range(3):
            self.assertTrue(self.dst[576*i:576*(i+1)].eq(i+1).all())
            self.assertTrue(self.dst[36864+8*i:36872+8*i].eq(i+1).all())
        self.assertFalse(self.session.active)
        self.assertEqual(self.session.stats()["direct_scatter_gpu_ns"], 15)
        self.assertEqual(self.session.stats()["direct_slot_completions"], 3)
        self.assertEqual(self.session.stats()["direct_local_copy_bytes"], 3*584)
        self.assertEqual(self.session.stats()["direct_metadata_hits"], 3)

    def test_events_fault_pin_slot_and_lease(self):
        self.gather.gather(self.reads()[:1], stream=None)
        self.consumers[0].fail = True
        with self.assertRaises(DrainError):
            self.gather.retire(self.pages[0])
        self.assertIs(_quarantined.pop(), self.gather)
        self.assertIn(self.pages[0].ref, self.session.table)
        self.assertIn(0, self.session.active)
        self.consumers[0].fail = False  # Explicitly drain the simulated event in cleanup.

    def test_refuse_invalid_index_pre_transfer(self):
        bad = self.reads()
        bad[2][2][-1][0] = (1, 1)
        with self.assertRaises(ValueError):
            self.gather.gather(bad, stream=None)
        self.assertFalse(self.session.active)
        self.assertEqual(self.session.counts["transfers"], 0)

    def test_tiles_preserve_global_budget_and_fanout(self):
        groups = [(p.ref, [(0, i*3), (63, i*3+1), (63, i*3+2)]) for i, p in enumerate(self.pages)]
        for policy in ("adaptive", "scale-span", "exact"):
            p = plan_c4(groups, C4.page_bytes, policy)
            parts = list(tiles(p, 2))
            self.assertEqual(sum(x.useful for x in parts), p.useful)
            self.assertEqual(sum(x.payload for x in parts), p.payload)
            self.assertEqual(sum(x.selected for x in parts), p.selected)
            pos = 0
            desc = []
            for part in parts:
                self.assertEqual(part.ranges[0][2], 0)
                item = part.scatter.copy()
                item[:, 0] += pos
                desc.extend(item)
                pos += part.payload
            np.testing.assert_array_equal(desc, p.scatter)

    def test_local_binding_cache_rechecks_ranges_and_retirement(self):
        self.session.limit = 8
        if not self.session.pack:
            self.skipTest("requires host pack library")
        first, second = self.pages[:2]
        for order in ((first, second), (first, second), (second, first)):
            data = self.session.transfer([p.ref for p in order], [(0, 0, 0, 4)])
            self.assertEqual(data.tolist(), [1 if order[0] is first else 2] * 4)
            self.session.release_buffer()
        self.assertEqual(self.session.counts["binding_cache_hits"], 1)
        with self.assertRaises(ValueError):
            self.session.transfer([first.ref, second.ref], [(1, 37439, 0, 8)])
        self.gather.retire(first)
        self.assertFalse(self.session.batches)
        self.assertEqual(self.session.counts["binding_cache_invalidations"], 2)
        with self.assertRaises(KeyError):
            self.session.transfer([first.ref, second.ref], [(0, 0, 0, 4)])

    def test_bounds_and_expired_local_lease(self):
        ref = self.pages[0].ref
        for r in ([(1, 0, 0, 4)], [(0, 37400, 0, 41)], [(0, 0, 3, 8)], [(0, 0, 0, -1)]):
            with self.assertRaises(ValueError):
                self.session.transfer([ref], r)
        self.gather.retire(self.pages[0])
        with self.assertRaises(KeyError):
            self.session.transfer([ref], [(0, 0, 0, 4)])


class WriterTest(unittest.TestCase):
    def test_frozen_versions(self):
        store = _store()
        owner = store.private_request()
        data = bytearray(C4.page_bytes)
        tx = SimpleNamespace(store=owner.store)
        writer = SnapshotWriter(1)
        page = SimpleNamespace(transfer=tx, ref=PrivateTail(tx, data, 1), valid=1, users=1)
        try:
            writer.append(page, 1)
            data[576] = 8
            page.valid = page.ref.mask = 3
            writer.append(page, 2)
            stats = writer.finish(lambda *args: None)
            self.assertEqual(stats["acknowledged"], 2)
            self.assertEqual(stats["retired"], 1)
            self.assertNotIn(writer.results[0][0].key, store._writer.objects)
            self.assertEqual(store._writer.objects[writer.results[1][0].key][576], 8)
            page.users += 1
            with self.assertRaises(ValueError):
                writer.append(page, 3)
        finally:
            writer.close()
            owner.close()
        self.assertFalse(store.window_used)

    def test_failed_and_out_of_order_ack(self):
        writer = SnapshotWriter(1)
        writer.pending = Future()
        writer.pending.set_exception(OSError("owner refused"))
        with self.assertRaises(OSError):
            writer.check()
        writer.submitted = 2
        writer.pending = Future()
        writer.pending.set_result((1, object(), 10))
        with self.assertRaisesRegex(RuntimeError, "stale"):
            writer.close()
        self.assertEqual(writer.acked, 0)


class CampaignTest(unittest.TestCase):
    def test_single_thread_defaults_and_deliberate_override(self):
        from .lab_campaign import child_env

        parent = dict(OMP_NUM_THREADS="8", OPENBLAS_NUM_THREADS="12")
        child = child_env(parent)
        self.assertEqual(set(child.values()), {"1"})
        self.assertEqual(parent["OMP_NUM_THREADS"], "8")
        self.assertEqual(child_env(dict(parent, HISPARSE_LAB_MULTI_OMP="1"))["OPENBLAS_NUM_THREADS"], "12")
        with self.assertRaises(ValueError):
            child_env({"HISPARSE_LAB_MULTI_OMP": "wrong"})

    def test_owner_location_and_h2d_counts(self):
        from .lab_review import _check_placement
        from .lab_staged import _check_gpu_submits, ProbeError

        stats = dict(placement="local", a_replicas_initial=64, a_replicas_ready=64, a_replicas_final=65)
        _check_placement(stats, 32)
        with self.assertRaises(ValueError):
            _check_placement(dict(stats, placement="remote"), 32)
        _check_placement(dict(stats, a_replicas_final=64, tail_mode="private"), 32)
        gpu = dict(device="cuda", arm="urma-read", runtime={"fuse_h2d": True},
                   totals=dict(direct_transfers=1, direct_bytes=63072, read_direct_descriptor_bytes=5184,
                               read_direct_h2d_bytes=68256, read_direct_h2d_calls=1, read_direct_fused_h2d_calls=1))
        _check_gpu_submits(gpu)
        with self.assertRaises(ProbeError):
            _check_gpu_submits(dict(gpu, runtime={}))
        with self.assertRaises(ProbeError):
            _check_gpu_submits(dict(gpu, mapped_confirmed=True))

    def test_ablation_targets_the_selected_case(self):
        from contextlib import redirect_stdout
        from io import StringIO
        import json
        from .lab_campaign import main

        args = ["--rounds", "2", "--dry-run", "--out", "unused", "--ablate", "tiles", "--cases"]
        for case in ("loop-read-tiles", "write-tiles", "local-tiles"):
            output = StringIO()
            with redirect_stdout(output):
                main([*args, case])
            plan = json.loads(output.getvalue())
            self.assertEqual(plan["orders"], [["control", "candidate"], ["candidate", "control"]])
            self.assertEqual(plan["local_owner_sessions"], 4 if case.startswith("loop-") else 0)
            self.assertEqual(plan["remote_owner_sessions"], 4 if case.startswith("write-") else 0)
            self.assertEqual(plan["variants"]["candidate"][0], case)
        for invalid in (["read"], ["local-tiles", "write-tiles"]):
            with self.assertRaises(ValueError):
                main([*args, *invalid])

    def test_cluster_bootstrap(self):
        samples = np.arange(8*127*3).reshape(8, 127, 3)
        stats = pooled(samples, samples-123, draws=200)
        self.assertEqual(stats["with_write"]["paired_ci95_ns"], [-123, -123])
        self.assertEqual(stats["onload"]["baseline_ns"], sorted(samples[:, :, 0].flat)[1005])
        self.assertIsNone(pooled(samples[:1], samples[:1])["wall"]["paired_ci95_ns"])
        with self.assertRaises(ValueError):
            pooled(samples[:2], samples)

    def test_cases(self):
        a = SimpleNamespace(sequence="decode", steps=128, iterations=32, warmup=0, fixture=False,
                            tile_pages=8, diagnose=True, fence=False, policy="adaptive")
        env = {k: k for k in ("LAB", "VLLM", "RESOLVER_LIB", "ATTENTION_LIB", "DS_BASE", "A_ID", "B_ID",
                            "DIRECT_A", "DIRECT_LOOP", "DIRECT_POOL_A", "DIRECT_LOOP_POOL")}
        for name in cases():
            args = arguments(args_for(a, name, Path("."), env))
            _options(args)
            self.assertTrue(args.worker)
            if name.startswith("loop-"):
                endpoint = "DIRECT_LOOP_POOL" if name.startswith("loop-pool-") else "DIRECT_LOOP"
                self.assertEqual((args.placement, str(args.direct_config)), ("local", endpoint))
            if name.startswith("pool-"):
                self.assertEqual((args.placement, str(args.direct_config), args.arm),
                                 ("remote", "DIRECT_POOL_A", "urma-read"))
        self.assertEqual(plan(["local", "read"], 2), [["local", "read"], ["read", "local"]])
        ci = paired([dict(ns=10)]*8, [dict(ns=7)]*8)["ns"]
        self.assertEqual(ci["paired_ci95_ns"], [-3, -3])
