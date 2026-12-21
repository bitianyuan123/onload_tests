from collections import Counter
from importlib.util import find_spec
from types import SimpleNamespace
from unittest import TestCase, skipUnless
from unittest.mock import patch

from hisparse_onload import MissingRows, ops
from hisparse_onload.row_policy import RowPolicy, runs
from hisparse_onload.session import AdmittedPrefix
from .r9_pull_loopback import direct_mock, _C4
from .test_row_cache import cached, check, zeros


class AdaptiveRows(TestCase):
    def setUp(self):
        self.enterContext(direct_mock())
        self.enterContext(patch("hisparse_onload.row_cache.allocate_slab", side_effect=zeros))
        self.enterContext(patch.object(ops, "_quarantined", []))

    def test_reject_invalid_calibration(self):
        for options in (True, {"cold_bytes_per_us": False}, {"sample_every": 0}, {"admission_ns": -1},
                        {"max_reread_bytes": 1}, {"hot_bytes_per_us": 0}):
            with self.assertRaises(ValueError):
                RowPolicy(options, direct=False)
        with self.assertRaises(ValueError):
            RowPolicy({"scratch_slots": 3}, direct=True)
        with self.assertRaises(ValueError):
            cached(slots=4, adaptive={"scratch_slots": 4})

    def test_stream_through_uses_bounded_transients_then_readmits(self):
        options = dict(scratch_slots=2, sample_every=3, admission_ns=100000)
        link, tx, (a, b), release = cached(slots=4, adaptive=options)
        hot = [(a, [(2, 0), (2, 1)])]
        mixed = hot + [(b, [(1, 2), (3, 4)])]
        first = check(tx, link, hot)
        self.assertEqual(first["row_policy_sample"], 1)
        counts = check(tx, link, mixed)
        self.assertEqual(counts["row_policy_stream"], 1)
        self.assertEqual(counts["row_resident"], 1)
        self.assertEqual(counts["row_transient"], 2)
        self.assertEqual(counts["row_hits"], 2)
        self.assertEqual(counts["pull_staged_bytes"], 3*584)
        counts = check(tx, link, mixed)
        self.assertEqual(counts["row_policy_reheat"], 1)
        self.assertEqual(counts["row_policy_sample"], 2)
        counts = check(tx, link, [(b, [(1, 0)])])
        self.assertEqual(counts["row_policy_hot"], 1)
        self.assertEqual(counts["row_evictions"], 1)
        self.assertEqual(counts["row_slots"] + counts["row_scratch_slots"], 4)
        release()
        self.assertEqual(tx.stats()["row_resident"], 0)
        tx.close_reads()

    def test_not_enough_scratch_keeps_slot_protection(self):
        link, tx, (a, b), release = cached(slots=3, adaptive=dict(scratch_slots=1, admission_ns=20000))
        check(tx, link, [(a, [(0, 0)])])
        counts = check(tx, link, [(a, [(0, 1)]), (b, [(1, 2), (2, 3)])])
        self.assertEqual(counts["row_policy_no_room"], 1)
        self.assertEqual(counts["pull_staged_bytes"], 3*584)
        release()
        tx.close_reads()

    def test_direct_reread_is_explicit_bounded_and_accounts_fanout(self):
        for budget in (0, 584, 1168):
            link, tx, (a, b), release = cached(True, adaptive=dict(
                max_reread_bytes=budget, hot_fixed_ns=100000, sample_every=4))
            hot = [(a, [(2, 0), (2, 2)])]
            for _ in range(2):
                check(tx, link, hot)
                tx.row_cache.wait_prefetch()
            counts = check(tx, link, hot + [(b, [(3, 4)])])
            bypass = budget == 1168
            self.assertEqual(counts.get("row_policy_bypass", 0), int(bypass))
            self.assertEqual(counts.get("row_reread_bytes", 0), 1168 if bypass else 0)
            self.assertEqual(counts["pull_gpu_bytes"], (7 if bypass else 5)*584)
            self.assertEqual(counts["row_hits"], 0 if bypass else 2)
            self.assertEqual(counts["read_selected_bytes"], 7*584)
            self.assertEqual(counts["row_unique_hit_bytes"], 0 if bypass else 584)
            self.assertEqual(check(tx, link, hot)["row_policy_hot"], 1)
            release()
            tx.close_reads()

    def test_shape_and_launch_cost_select_serial_or_parallel(self):
        class Source:
            layout = _C4
        src = Source()
        keys = [(src, k) for k in range(6)]
        hot = {keys[2], keys[4]}
        self.assertEqual(runs(keys, hot), (2, 6))
        counts = Counter(row_selected_bytes=6*584, row_hit_bytes=2*584)
        for fixed, enabled, expected in ((0, True, "serial"), (30000, True, "parallel"),
                                         (30000, False, "serial")):
            policy = RowPolicy(dict(cold_fixed_ns=fixed, hot_fixed_ns=12000, run_ns=500), direct=True)
            self.assertEqual(policy.choose(keys, hot, [], counts, None, enabled, 0), expected)

    def test_granule_and_completion_gate_preserved(self):
        link, tx, (a, b), release = cached(staged_overlap_granule_bytes=128, adaptive=dict(
            hot_bytes_per_us=1, admission_ns=0))
        hot = [(a, [(2, 0)])]
        check(tx, link, hot)
        with patch("hisparse_onload.row_io.separate_slots", return_value=False):
            counts = check(tx, link, hot + [(b, [(1, 2)])])
        self.assertEqual(counts["row_policy_parallel"], 1)
        self.assertEqual(counts["row_staged_conflicts"], 1)
        self.assertNotIn("row_overlap_batches", counts)
        release()
        tx.close_reads()

    @skipUnless(find_spec("_hisparse_rows"), "build native row planner")
    def test_shared_admission_checks_once_and_does_not_poison_on_invalid_plan(self):
        link, tx, (a, b), release = cached(engine="native", adaptive=dict(scratch_slots=2))
        prefix = AdmittedPrefix(tx, [({"kv": r}, {"kv": (_C4, _C4)}) for r in (a,b)],
                                SimpleNamespace(device="cpu"), 0)
        dst = bytearray(_C4.page_bytes)
        with patch("hisparse_onload.session.compile_spans", side_effect=AssertionError):
            for invalid in ([MissingRows(0, "kv", [(64, 0)])],
                            [MissingRows(0, "kv", [(1, 0)]), MissingRows(1, "kv", [(1, 0)])]):
                with self.assertRaises(ValueError):
                    prefix.gather(invalid, {"kv": dst})
            self.assertFalse(any(dst))
            prefix.gather([MissingRows(0, "kv", [(0, 0)]), MissingRows(0, "kv", [(0, 0)])], {"kv": dst})
            self.assertEqual(tx.stats()["row_requests"], 1)
            link.live = False
            with self.assertRaises(PermissionError):
                prefix.gather([MissingRows(0, "kv", [(0, 0)])], {"kv": dst})
            with self.assertRaises(RuntimeError):
                prefix.gather([], {})
        link.live = True
        failed = AdmittedPrefix(tx, [({"kv": a}, {"kv": (_C4, _C4)})], SimpleNamespace(device="cpu"), 0)
        with patch.object(tx.row_cache, "unsafe", True):
            with self.assertRaises(ops.DrainError):
                failed.gather([MissingRows(0, "kv", [(1, 0)])], {"kv": dst})
        with self.assertRaises(ValueError):
            failed.reference(0, "kv")
        release()
        tx.close_reads()
