"""CPU equivalence and transaction tests for the optional native C4 cache."""

from importlib.util import find_spec
import random
import unittest
from unittest.mock import patch

import torch

from . import test_lab_row_cache as harness


def _packed_ranges(rows):
    runs = sum(row - 1 not in rows for row in rows)
    return 2 * runs - int(0 in rows and 63 in rows)


@unittest.skipUnless(find_spec("_hisparse_c4_rows"), "requires the native C4 row extension")
@patch.dict("os.environ", HISPARSE_LAB_PLAN="native", HISPARSE_LAB_ROW_ENGINE="native",
            HISPARSE_LAB_ROW_REUSE="1", HISPARSE_LAB_ROW_TEMPLATES="1")
class NativeRowTests(unittest.TestCase):
    _read = harness.RowCacheTests._read

    def _new(self, *args, fill="packed", **kwargs):
        with patch.dict("os.environ", HISPARSE_LAB_ROW_FILL=fill):
            harness.RowCacheTests._new(self, *args, **kwargs)
        self.assertEqual(self.cache.snapshot()["engine"], "native")

    def test_exact_wire_ranges_for_cold_runs_and_fanout(self):
        # The memory endpoint counts one mock WR per range, before hardware aggregation.
        rng = random.Random(604)
        cases = [([set(), set()], [set(range(64)), {0, 1, 63}]),
                 ([{0, 2, 4, 63}, {8}], [set(range(7)) | {63}, {8}])]
        cases += [([set(rng.sample(range(64), 15)) for _ in range(2)],
                   [set(rng.sample(range(64), 21)) for _ in range(2)]) for _ in range(6)]
        for fill in ("packed", "interleaved"):
            for initial, selected in cases:
                with self.subTest(fill=fill, initial=initial, selected=selected):
                    self._new(128, mapped=True, direct=True, fill=fill)
                    if any(initial):
                        self._read([(i, [(r, i * 64 + r) for r in rows]) for i, rows in enumerate(initial)])
                    cold = [rows - warm for rows, warm in zip(selected, initial)]
                    count = sum(map(len, cold))
                    wr = sum(map(_packed_ranges, cold)) if fill == "packed" else 2 * count
                    targets = iter(rng.sample(range(128), 128))
                    actions = [(i, [(r, next(targets)) for r in [*rows, min(rows)]])
                               for i, rows in enumerate(selected)]
                    before = self.session.stats()
                    self._read(actions)
                    after = self.session.stats()
                    self.assertEqual(after["direct_wr_count"] - before["direct_wr_count"], wr)
                    self.assertEqual(after["direct_bytes"] - before["direct_bytes"], count * 584)
                    self.assertEqual(self.tx.stats()["row_cache_fill_copy_bytes"], 0)
                    self._read(actions)
                    self.assertEqual(self.session.stats(), after)

    def test_packed_run_partial_recycle_while_middle_rows_are_held(self):
        self._new(4, mapped=True, direct=True, pipeline="event", policy="lru")
        self._read([(0, [(i, i) for i in range(4)])])
        first = self.dst
        expected = self._read([(0, [(1, 2), (2, 65), (2, 3)])], drain=False)
        self.dst = torch.empty_like(first)
        other = self._read([(1, [(0, 5), (1, 6)])], drain=False)
        self.assertEqual(len(self.session.active), 2)
        self.assertEqual(self.cache.snapshot()["held_rows"], 2)
        self.assertEqual(self.cache.snapshot()["evicted"], 2)
        self.assertEqual(self.tx.stats()["row_cache_fill_copy_bytes"], 2 * 584)
        with self.assertRaisesRegex(ValueError, "busy"):
            self.cache.retire(self.pages[0].ref)
        self.gather.drain()
        self.assertTrue(torch.equal(first, expected))
        self.assertTrue(torch.equal(self.dst, other))
        self.assertFalse(self.cache.snapshot()["held_rows"])
        self.assertFalse(self.session.active)
        transfers = self.session.stats()["direct_transfers"]
        self._read([(0, [(1, 1), (2, 2)]), (1, [(0, 65), (1, 66)])])
        self.assertEqual(self.session.stats()["direct_transfers"], transfers)

    def test_cancel_mixed_fill_and_retry(self):
        self._new(4, mapped=True, direct=True, policy="lru")
        self._read([(0, [(i, i) for i in range(4)])])
        mixed = [(0, [(2, 66), (3, 70)]), (1, [(4, 4), (5, 5)])]
        with patch.object(self.session, "transfer", side_effect=OSError("rejected")):
            with self.assertRaisesRegex(OSError, "rejected"):
                self._read(mixed)
        state = self.cache.snapshot()
        self.assertEqual((state["rows"], state["held_rows"], state["inserted"]), (2, 0, 4))
        self.assertFalse(self.session.active)
        self._read(mixed)
        self._read(mixed)
        self.assertEqual(self.session.stats()["direct_bytes"], 6 * 584)
        self.assertEqual(self.cache.snapshot()["rows"], 4)
        self._read([(0, [(0, 121), (1, 120)])])
        self.assertEqual(self.session.stats()["direct_bytes"], 8 * 584)

    def test_cancel_damaged_scratch_and_full_run(self):
        for direct in (False, True):
            with self.subTest(direct=direct):
                self._new(2 if direct else 4, mapped=direct, direct=direct,
                          fill="packed" if direct else "interleaved", policy="lru")
                original = [(0, [(0, 1), (1, 65)])]
                replacement = [(1, [(4, 2), (5, 66)])]
                for _ in range(3):
                    self._read(original)

                def incomplete(*args, offset, capacity):
                    self.session.slab[offset:offset + 584].fill_(231)
                    raise OSError("incomplete")

                with patch.object(self.session.endpoint, "transfer", side_effect=incomplete):
                    with self.assertRaisesRegex(OSError, "incomplete"):
                        self._read(replacement)
                self.assertFalse(self.session.active)
                self.assertEqual(self.cache.snapshot()["held_rows"], 0)
                self.assertEqual(self.cache.snapshot()["rows"], 0 if direct else 2)
                self._read(original)
                self._read(replacement)
                self.assertEqual(self.session.stats()["direct_bytes"], (6 if direct else 4) * 584)
                if direct:
                    self.assertEqual(self.tx.stats()["row_cache_direct_rows"], 6)
                    self.assertEqual(self.tx.stats()["row_cache_fill_copy_bytes"], 0)
                else:
                    self.assertEqual(self.tx.stats()["row_cache_reused_bytes"], 2 * 584)
                    self.assertEqual(self.tx.stats()["row_cache_hit_copy_bytes"], 4 * 584)

    def test_retire_resets_admission_history_for_recycled_page_id(self):
        self._new(2, mapped=True, direct=True, hits=2)
        for i in range(2):
            self._read([(i, [(17, 7), (17, 111)])])
            self.assertEqual(self.cache.ids[self.pages[i].ref], 0)
            self.assertEqual(self.cache.snapshot()["rows"], 0)
            self.gather.retire(self.pages[i])
        self.assertEqual(self.session.stats()["direct_bytes"], 2 * 584)

    def test_scratch_reuse_with_new_destinations_and_retired_page_id(self):
        self._new(4, fill="interleaved")
        for i in range(2):
            for j in range(3):
                self._read([(i, [(0, j), (63, 64 + j), (63, 10 + j)])])
            self.assertEqual(self.cache.ids[self.pages[i].ref], 0)
            self.assertEqual(self.tx.stats()["row_cache_reused_bytes"], (i + 1) * 2 * 584)
            self.assertEqual(self.tx.stats()["row_cache_hit_copy_bytes"], (i + 1) * 2 * 584)
            self.assertEqual(self.session.stats()["direct_bytes"], (i + 1) * 2 * 584)
            self.gather.retire(self.pages[i])
            self.assertEqual(self.cache.snapshot()["rows"], 0)
        self.assertEqual(self.cache.snapshot()["invalidated"], 4)

    def test_alternating_working_sets_and_partial_reuse(self):
        self._new(12, fill="interleaved")
        left = [(0, [(1, 3), (2, 4), (3, 5)])]
        right = [(1, [(8, 4), (9, 3), (10, 0)])]
        for group in (left, right, left, right, left, right):
            self._read(group)
        self.assertEqual(self.tx.stats()["row_cache_reused_bytes"], 6 * 584)
        self._read([(0, [(1, 4), (2, 1), (4, 3)])])
        self.assertEqual(self.tx.stats()["row_cache_reused_bytes"], 7 * 584)
        self.assertLessEqual(len(self.cache.views), 16)
        self.gather.close()
        self.assertFalse(self.cache.views)

    def test_variable_tiles_with_descriptors_and_window_overlap(self):
        self._new(1536, count=2, fill="interleaved")
        original = self.gather.consumer.copy

        def write_descriptors(source, destination, plan, stream):
            end = source.data_ptr() - self.session.slab.data_ptr() + source.numel()
            length = 24 * len(plan.scatter)
            self.assertLessEqual(end + length, self.cache.window)
            self.session.slab[end:end + length].fill_(201)
            return original(source, destination, plan, stream)

        rng = random.Random(17)
        with (patch.object(self.gather, "fuse_h2d", True),
              patch.object(self.gather.consumer, "copy", side_effect=write_descriptors)):
            for _ in range(160):
                rows = rng.sample(range(128), rng.choice([5, 12, 27, 39, 68, 110, 128]))
                groups = [(p, [(r % 64, i) for i, r in enumerate(rows) if r // 64 == p]) for p in (0, 1)]
                self._read([(p, pairs) for p, pairs in groups if pairs])
        self.assertGreater(self.tx.stats()["row_cache_reused_bytes"], 0)

    def test_random_eviction_admission_and_fanout(self):
        for policy, hits, pipeline in (("segmented", 2, "tiled"), ("lru", 1, "event"),
                                       ("segmented", 1, "sync")):
            with self.subTest(policy=policy, hits=hits, pipeline=pipeline):
                self._new(11, mapped=True, direct=True, policy=policy, hits=hits, pipeline=pipeline, count=3)
                rng = random.Random(405)
                for _ in range(72):
                    targets = iter(rng.sample(range(128), 48))
                    actions = [(page, [(r, next(targets)) for r in rng.choices([*range(9), 63], k=rng.randint(1, 16))])
                               for page in rng.sample(range(3), rng.randint(1, 3))]
                    self._read(actions)
                    state = self.cache.snapshot()
                    self.assertLessEqual(state["rows"], 11)
                    self.assertEqual(state["held_rows"], 0)
                    self.assertEqual(state["inserted"] - state["evicted"], state["rows"])
                self.assertEqual(self.session.stats()["direct_bytes"], self.tx.stats()["row_cache_misses"] * 584)
