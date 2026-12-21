from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

import torch

from hisparse_onload import DrainError
from hisparse_onload.ops import _quarantined
from hisparse_onload.testing import fixture_store, NativeKVFixture
from . import replay_targets
from .replay_kv import KVShape, ReplayKV
from .replay_workload import ReplaySpec, run_replay


class Transfer:
    pull_foreground = True
    rh2d_mode = "required"

    def __init__(self):
        self.events = []
        self.sizes = dict(pull_bar1_registrations=0, pull_bar1_windows=0, pull_bar1_registered_bytes=0)
        self.pull = SimpleNamespace(bind=self)

    def stats(self):
        return dict(self.sizes)

    def allocate(self, device, size, *, lease, factory):
        self.events.append("allocate")
        lease.callback(self.events.append, "return_holder")
        return torch.empty(size, dtype=torch.uint8), None, None, None

    def prepare_gpu(self, target, *, stream):
        self.events.append("register")
        self.sizes.update(pull_bar1_registrations=2, pull_bar1_windows=1, pull_bar1_registered_bytes=4096)

    def close_reads(self):
        self.events.append("unregister")
        self.sizes.update(pull_bar1_windows=0, pull_bar1_registered_bytes=0)


class ReplayTargetTests(TestCase):
    def setUp(self):
        self.tx = Transfer()
        self.enterContext(patch.object(replay_targets, "_destination", self.tx.allocate))
        self.enterContext(patch.object(torch.cuda, "current_stream", return_value=object()))
        self.pool = replay_targets.GpuTargetPool(self.tx, slots=2, shape=(3, 4, 2, 1, 2),
                                                 dtype=torch.float16, factory="site:holder", prepare_bar1=True)

    def test_slots_reused_across_requests_and_layers(self):
        one = self.pool.acquire(11)
        first = one.data_ptr()
        self.assertEqual(one.shape, (3, 4, 2, 1, 2))
        self.assertEqual(one[1].data_ptr() - first, self.pool.layer_bytes)
        self.pool.release(11)
        self.assertEqual(self.pool.acquire(12).data_ptr(), first)
        other = self.pool.acquire(13)
        self.assertEqual(other.data_ptr() - first, self.pool.layer_bytes * 3)
        self.assertEqual(self.pool.slot(13), 1)
        for rid in (13, 14):
            with self.assertRaises(BufferError):
                self.pool.acquire(rid)
        self.pool.release(12)
        self.pool.release(13)
        self.pool.close()
        self.pool.close()
        self.assertEqual(self.tx.events, ["allocate", "register", "unregister", "return_holder"])
        counts = self.pool.report
        self.assertEqual((counts["acquisitions"], counts["peak_slots"], counts["reuses"]), (3, 2, 1))
        self.assertEqual(counts["admission"], counts["active"])
        self.assertEqual(counts["release_ns"], counts["drain_ns"] + counts["holder_release_ns"])
        self.assertEqual(counts["after_close"]["pull_bar1_registered_bytes"], 0)
        with self.assertRaises(BufferError):
            self.pool.acquire(15)

    def test_batch_indices_cannot_address_other_layers_or_requests(self):
        first = self.pool.acquire(10)
        second = self.pool.acquire(20)
        first.fill_(100)
        second.fill_(200)
        second[2, 3].fill_(300)
        self.assertIs(self.pool.target(20, 2), self.pool.target(20, 2))
        self.assertEqual(self.pool.target(20, 2).data_ptr(), second[2].data_ptr())
        plan = torch.empty((2, 3), dtype=torch.long)
        out = torch.empty((2, 3, 2, 1, 2), dtype=first.dtype)
        selections = [SimpleNamespace(request_id=20, slots=(3, 0, 3)),
                      SimpleNamespace(request_id=10, slots=(1, 2, 3))]
        self.pool.pack_indices(plan.numpy(), selections)
        self.pool.select(2, plan, out)
        self.assertEqual(out[:, :, 0, 0, 0].tolist(), [[300, 200, 300], [100, 100, 100]])
        for slot in (-1, 4):
            selections[0].slots = (0, slot, 1)
            with self.assertRaisesRegex(IndexError, "request slot"):
                self.pool.pack_indices(plan.numpy(), selections)
        self.pool.release(10)
        self.pool.release(20)
        self.pool.close()

    def test_never_admitted_pool_closes_without_allocating(self):
        self.pool.close()
        self.assertEqual(self.tx.events, ["unregister"])
        self.assertEqual(self.pool.report["acquisitions"], 0)

    def test_cuda_registration_is_opt_in_and_requires_gpu_read(self):
        self.tx.pull_foreground = False
        self.assertRaisesRegex(ValueError, "A-initiated", replay_targets.GpuTargetPool, self.tx,
                                slots=1, shape=(1, 2), dtype=torch.uint8, factory=None, prepare_bar1=True)
        pool = replay_targets.GpuTargetPool(self.tx, slots=1, shape=(1, 2), dtype=torch.uint8, factory=None,
                                            prepare_bar1=False)
        pool.acquire(1)
        pool.release(1)
        pool.close()
        self.assertEqual(self.tx.events, ["allocate", "unregister", "return_holder"])
        with self.assertRaisesRegex(ValueError, "CUDA store"):
            ReplayKV(KVShape(4, 1, 2), context_rows=8, layers=1, hot_rows=4, gpu_target_slots=1)

    def test_bad_registration_is_rejected_and_drained(self):
        with patch.object(self.tx, "prepare_gpu"):
            with self.assertRaisesRegex(ValueError, "admission"):
                self.pool.acquire(1)
        self.assertEqual(self.tx.events, ["allocate", "unregister", "return_holder"])

    def test_steady_registration_churn_rejected_after_clean_release(self):
        self.pool.acquire(1)
        self.pool.release(1)
        self.tx.sizes["pull_bar1_registrations"] += 2
        with self.assertRaisesRegex(ValueError, "changed"):
            self.pool.close()
        self.assertEqual(self.tx.events[-1], "return_holder")

    def test_registration_release_failure_keeps_holder(self):
        self.pool.acquire(1)
        self.pool.release(1)
        with patch.object(self.tx, "close_reads"):
            with self.assertRaises(DrainError):
                self.pool.close()
        self.assertIs(_quarantined.pop(), self.pool)
        self.assertEqual(self.tx.events, ["allocate", "register"])
        self.assertIsNotNone(self.pool.slab)
        with self.assertRaises(BufferError):
            self.pool.acquire(2)

    def test_missing_release_evidence_cannot_be_treated_as_zero(self):
        self.pool.acquire(1)
        self.pool.release(1)
        with patch.object(self.tx, "stats", return_value={}):
            with self.assertRaises(DrainError):
                self.pool.close()
        self.assertIs(_quarantined.pop(), self.pool)
        self.assertEqual(self.tx.events, ["allocate", "register", "unregister"])
        self.assertIsNotNone(self.pool.slab)

    def test_ambiguous_admission_never_returns_the_holder(self):
        with patch.object(self.tx, "prepare_gpu", side_effect=DrainError("unknown")):
            with self.assertRaises(DrainError):
                self.pool.acquire(1)
        with self.assertRaises(DrainError):
            self.pool.close()
        self.assertIs(_quarantined.pop(), self.pool)
        self.assertEqual(self.tx.events, ["allocate"])

    def test_replay_retains_single_allocation_through_multiple_waves(self):
        client = NativeKVFixture()
        store = fixture_store(65536, client=client)
        kv = ReplayKV(KVShape(4, 1, 2, "float16"), context_rows=12, layers=3, hot_rows=4, store=store)
        kv.gpu_targets = self.pool
        kv.batch_index = True
        spec = ReplaySpec(requests=5, steps=4, layers=3, context_rows=12, hot_rows=4, topk=3)
        records = []
        try:
            run_replay(spec, kv, max_active=2, batch_size=2, layer_trace=records.append)
        finally:
            kv.close()
        self.assertFalse(client.objects or store.window_used)
        stats = kv.stats()
        self.assertEqual(stats["verified_attention_outputs"], 60)
        self.assertEqual(stats["batch_index_gather_calls"], 36)
        self.assertEqual(stats["peak_hot_slot_bytes"], stats["gpu_target"]["bytes"])
        self.assertEqual(stats["gpu_target"]["reuses"], 3)
        self.assertEqual(stats["gpu_target"]["active"]["pull_bar1_registrations"], 2)
        self.assertEqual(self.tx.events, ["allocate", "register", "unregister", "return_holder"])
        for item in records:
            if item.get("event") == "layer_end":
                self.assertGreaterEqual(item["onload_end_ns"] - item["onload_start_ns"], item["onload_ns"])

    def test_pull_phase_counts_only_foreground_and_reuses_the_previous_snapshot(self):
        kv = ReplayKV(KVShape(4, 1, 2), context_rows=12, layers=1, hot_rows=4, verify=False,
                      store=fixture_store(65536), warmup_steps=1)
        self.addCleanup(kv.close)
        kv.admit(0)
        kv.requests[0].hot.zero_()
        tx = kv.transfer
        tx.pull_foreground = True
        totals = dict(pull_gpu_bytes=900, pull_gpu_batches=30, pull_gpu_wrs=60, pull_gpu_sges=90,
                      pull_gpu_posts=30, pull_gpu_completions=60, pull_prepare_calls=10, read_tail_selected_bytes=0)

        def fake_fill(layer, selections, stream):
            for key, step in (("bytes", 16), ("batches", 1), ("wrs", 2), ("sges", 3),
                              ("posts", 1), ("completions", 2)):
                totals["pull_gpu_" + key] += step
            totals["pull_prepare_calls"] += 1
            return 1
        kv._fill_batch = fake_fill
        with patch.object(tx, "stats", side_effect=lambda: totals.copy()) as snapshot:
            for step in range(4):
                misses = () if step == 2 else ((step, 0),)
                selection = SimpleNamespace(request_id=0, step=step, misses=misses, rows=(step,), slots=(0,))
                kv.layer_with_diagnostics(0, [selection], {} if step == 3 else None)
            self.assertEqual(snapshot.call_count, 5)
        for phase, n in (("initial", 1), ("later", 2)):
            counts = kv.phase_counts[phase]
            self.assertEqual(counts["selected_bytes"], 16*n)
            self.assertEqual(counts["pull_gpu_bytes"], 16*n)
            self.assertEqual(counts["pull_gpu_sges"], 3*n)
            self.assertEqual(counts["pull_gpu_posts"], n)
            self.assertEqual(counts["pull_gpu_batches"], n)
            self.assertEqual(counts["pull_gpu_wrs"], 2*n)
            self.assertEqual(counts["pull_gpu_completions"], 2*n)
            self.assertNotIn("pull_prepare_calls", counts)

    def test_indeterminate_gpu_consumer_quarantines_all_slots(self):
        kv = ReplayKV(KVShape(4, 1, 2, "float16"), context_rows=12, layers=3, hot_rows=4)
        kv.gpu_targets = self.pool
        kv.admit(1)
        state = kv.requests[1]
        state.quarantined = True
        kv.release(1)
        with self.assertRaises(DrainError):
            kv.close()
        self.assertIs(_quarantined.pop(), self.pool)
        self.assertIs(_quarantined.pop(), state)
        self.assertEqual(self.tx.events, ["allocate", "register"])
