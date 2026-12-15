"""Exercise the vLLM batch-plan contract and lifetime on CPU without emulating CUDA timing."""

import unittest
from unittest.mock import Mock, patch

import torch

from hisparse_onload.ops import _quarantined
from onload_tests.replay_kv import KVShape
from onload_tests.replay_workload import ReplaySpec, Selection, run_replay
from onload_tests.resident_kv import NativePinnedHistory


class _CPUPlan(NativePinnedHistory):
    def _load_native(self):
        def allocate(n):
            registered = torch.empty(n + 24, dtype=torch.int8)
            return registered[:n], registered

        self.check_memory = Mock()
        self.allocate = Mock(side_effect=allocate)
        self.unpin = Mock()
        self.calls = []

    def gather_compact(self, host, hot, rows, slots, counts):
        if not all(t.dtype == torch.int32 and t.is_contiguous() for t in (rows, slots, counts)):
            raise AssertionError("compact plan requires contiguous int32")
        if host.ndim != 2 or hot.ndim != 3 or host.size(1) != hot.size(2) or not host.is_contiguous():
            raise AssertionError("incompatible source/destination strides")
        target = hot.flatten(0, 1)
        self.calls.append([(rows[i, :n].tolist(), slots[i, :n].tolist()) for i, n in enumerate(counts)])
        for i, n in enumerate(counts):
            target[slots[i, :n].long()] = host[rows[i, :n].long()]


class NativePinnedPlanTests(unittest.TestCase):
    shape = KVShape(4, 1, 4, "float16")

    def backend(self):
        kv = _CPUPlan(self.shape, context_rows=10, hot_rows=4, layers=2, max_active=2, io_workers=2,
                      measure_cpu=True)
        self.addCleanup(kv.close)
        return kv

    def test_one_registration_recycled_slots_and_one_launch_per_nonempty_batch(self):
        kv = self.backend()
        kv.allocate.assert_not_called()
        spec = ReplaySpec(requests=5, steps=3, layers=2, context_rows=10, hot_rows=4, topk=3,
                          pattern="controlled", miss_count=0)
        replay = run_replay(spec, kv, max_active=2, batch_size=2)
        self.assertEqual(replay["generated_tokens"], 15)
        size = 2 * self.shape.request_bytes(10, 2)
        kv.check_memory.assert_called_once_with(size)
        kv.allocate.assert_called_once_with(size)
        self.assertEqual(len(kv.calls), 6)
        self.assertEqual(sorted(kv.free_slots), [0, 1])
        self.assertFalse(kv.slots)
        self.assertFalse(kv.requests)
        kv.unpin.assert_not_called()
        registered = kv.registered
        kv.close()
        kv.close()
        kv.unpin.assert_called_once_with(registered)
        data = kv.stats()
        self.assertEqual(data["verified_attention_outputs"], 30)
        self.assertEqual(data["native_pinned_pool_bytes"], size)
        self.assertEqual(data["native_pinned_registered_bytes"], size + 24)
        self.assertEqual(data["native_pinned_unregisters"], 1)
        self.assertEqual(data["native_pinned_kernel_calls"], 6)
        self.assertEqual(data["native_pinned_plan_bytes"], 5 * 2 * (1 + 2 * 3) * 4)
        self.assertEqual(data["native_pinned_pool_slots"], 2)
        self.assertEqual(data["native_pinned_allocator"], "allocate_pinned_host_pool")
        for stage in ("plan", "submit", "drain"):
            self.assertGreater(data[f"native_pinned_{stage}_ns"], 0)

    def test_ragged_plan_uses_physical_pool_offsets_instead_of_batch_order(self):
        kv = self.backend()
        kv.admit(7)
        kv.admit(2)
        with self.assertRaises(ValueError):
            kv.admit(8)
        kv.layer(1, [Selection(2, 0, (1, 9), (0, 3), ((1, 0), (9, 3))),
                     Selection(7, 0, (8, 8), (2, 2), ((8, 2),))])
        self.assertEqual(kv.calls[-1], [([13, 21], [4, 7]), ([8], [2])])
        kv.release(7)
        kv.admit(21)
        kv.layer(1, [Selection(2, 1, (9,), (3,), ()), Selection(21, 0, (3,), (0,), ((3, 0),))])
        self.assertEqual(kv.calls[-1], [([], []), ([3], [0])])
        self.assertEqual(kv.stats()["issued_shards"], 4)

    def test_registration_remains_reclaimable_on_bad_payload(self):
        kv = self.backend()
        with patch.object(KVShape, "objects", side_effect=OSError("source")), self.assertRaises(OSError):
            kv.admit(4)
        self.assertFalse(kv.slots)
        self.assertEqual(len(kv.free_slots), 2)
        kv.admit(5)
        kv.close()
        kv.allocate.assert_called_once()
        kv.unpin.assert_called_once()

    def test_unconfirmed_stream_or_unregister_quarantines_entire_pool(self):
        for uncertain in ("stream", "unpin"):
            with self.subTest(uncertain=uncertain):
                kv = self.backend()
                kv.admit(0)
                registered = kv.registered
                state = kv.requests[0]
                if uncertain == "stream":
                    state.quarantined = True
                    kv.close()
                    kv.unpin.assert_not_called()
                else:
                    kv.unpin.side_effect = RuntimeError("unregister")
                    with self.assertRaisesRegex(RuntimeError, "unregister"):
                        kv.close()
                self.assertIs(_quarantined.pop()[0], registered)
                if uncertain == "stream":
                    self.assertIs(_quarantined.pop(), state)
                kv.close()

    def test_incompatible_layout_or_cuda_unavailable_cannot_fall_back(self):
        params = dict(context_rows=10, hot_rows=4, layers=2, max_active=2)
        with self.assertRaisesRegex(ValueError, "CUDA"):
            NativePinnedHistory(self.shape, **params)
        for shape in (KVShape(4, 1, 2, "float16"), KVShape(4, 1, 4, layout="split-kv"),
                      KVShape(2**30, 1, 4)):
            with self.assertRaisesRegex(ValueError, "aligned linear"):
                _CPUPlan(shape, **params)
