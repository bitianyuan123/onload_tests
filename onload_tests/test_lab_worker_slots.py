"""Differential tests for the native C4 Worker slots and the pinned Lab Worker replay."""

import os
from pathlib import Path
import random
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hisparse_onload import lab_ranges as ranges

_EXT = getattr(ranges, "_extension", None)
_CAPACITY = 9 * ranges.C4.page_bytes
_SLOTS = hasattr(_EXT, "worker_plan")
_FIXTURE = os.getenv("HISPARSE_LAB_ROOT") and os.getenv("HISPARSE_VLLM_ROOT")


@unittest.skipUnless(_SLOTS, "rebuild HISPARSE_WITH_LAB_PLAN for Worker slots")
class WorkerPlanTest(unittest.TestCase):
    def equivalent(self, pairs, budget, widths):
        groups = {}
        for source, destination in pairs:
            block, row = divmod(source, 64)
            groups.setdefault(block, []).append((row, destination - 64))
        masks = tuple((block, sum(1 << row for row in {r for r, _ in rows})) for block, rows in groups.items())
        indexed = list(enumerate(groups.values()))
        for policy in range(3):
            for width in widths:
                args = (_CAPACITY, policy, budget)
                required, encoded = _EXT.worker_plan(pairs, *args, width)
                reference = (_EXT.plan_tiles(indexed, *args, width) if width else _EXT.plan(indexed, *args))
                self.assertEqual(required, masks)
                self.assertEqual(encoded, reference)

    def test_shuffled_slots_duplicate_destinations_and_fanout(self):
        rng = random.Random(1731)
        for count in [1, 64, 108, 512, 513] + [rng.randint(1, 513) for _ in range(56)]:
            blocks = rng.sample(range(1, 66), rng.choice((1, 2, 28, 65)))
            pairs = [(rng.choice(blocks) * 64 + rng.randrange(64), dst)
                     for dst in rng.sample(range(64, 577), count)]
            pairs.extend(rng.choices(pairs, k=count // 6))
            rng.shuffle(pairs)
            self.equivalent(pairs, rng.choice((0, 1, 87, 500, 10000)), (0, 1, 4, 65))

    def test_masks_first_use_order_and_global_budget(self):
        pairs = [(block * 64 + row, 64 + 4 * (65 - block) + i)
                 for block in range(65, 0, -1) for i, row in enumerate((63, 0, block % 55 + 1, 63))]
        pairs += [(65 * 64, 576), pairs[0]]
        for budget in (0, 55, 500, 10000):
            self.equivalent(pairs, budget, (0, 1, 4, 8, 64, 65))
        pairs = [(64 + i, 64 + i) for i in range(64)] + [(64, i + 64) for i in range(64, 513)]
        masks, (_, _, payload, selected, useful) = _EXT.worker_plan(pairs, _CAPACITY, 0, 0, 0)
        self.assertEqual(masks, ((1, (1 << 64) - 1),))
        self.assertEqual((payload, selected, useful), (64 * 584, 513 * 584, 64 * 584))

    def test_reject_reserved_slots_conflicts_shape_and_overflow(self):
        for invalid in ([], ((64, 64),), [(-1, 64)], [(63, 64)], [(66 * 64, 64)], [(64, 63)],
                        [(64, 577)], [(64, 64), (65, 64)], [(64, 64), (65 * 64, 64)]):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                _EXT.worker_plan(invalid, _CAPACITY, 0, 500, 1)
        for invalid in ([(64,)], [(64, 64, 1)], [[64, 64]], [(True, 64)], [(64, 64.0)]):
            with self.assertRaises(TypeError):
                _EXT.worker_plan(invalid, _CAPACITY, 0, 500, 0)
        for invalid in ([(2**80, 64)], [(64, -(2**80))]):
            with self.assertRaises(OverflowError):
                _EXT.worker_plan(invalid, _CAPACITY, 0, 500, 0)
        valid = [(65 * 64 + 63, 576)]
        capacity = 8 * ranges.C4.page_bytes + 36864 + 8
        for policy, budget, tile in ((-1, 0, 0), (3, 0, 0), (0, -1, 0), (0, 10001, 0), (0, 0, -1), (0, 0, 66)):
            with self.assertRaises(ValueError):
                _EXT.worker_plan(valid, capacity, policy, budget, tile)
        with self.assertRaises(ValueError):
            _EXT.worker_plan(valid, capacity - 1, 0, 0, 0)
        self.assertEqual(_EXT.worker_plan(valid, capacity, 0, 0, 0)[0], ((65, 1 << 63),))

    @unittest.skipUnless(_FIXTURE, "requires HS-023 selection fixture")
    def test_hs023_selection_trace(self):
        from .lab_plan_bench import inputs

        for _, groups in inputs(Path(os.environ["HISPARSE_LAB_ROOT"])):
            pairs = [((ref.page + 1) * 64 + row, slot + 64) for ref, rows in groups for row, slot in rows]
            self.equivalent(sorted(pairs, key=lambda pair: pair[1]), 500, (0, 8))


@unittest.skipUnless(_SLOTS and _FIXTURE, "requires native planner and pinned Lab/vLLM checkouts")
class WorkerSlotReplay(unittest.TestCase):
    def replay(self, enabled, *flags, join=False):
        from . import lab_staged as lab
        from .lab_worker import check_worker

        args = lab.arguments(["--lab-root", os.environ["HISPARSE_LAB_ROOT"], "--vllm-root",
                              os.environ["HISPARSE_VLLM_ROOT"], "--worker", "--arm", "local-direct",
                              "--window-bytes", "2471040", "--sequence", "decode", "--steps", "8", "--out", ".",
                              "--verify-reclaim", *flags])
        with patch.dict(os.environ, HISPARSE_LAB_PLAN="native", HISPARSE_LAB_FUSED_TILES="1",
                        HISPARSE_LAB_JOIN_NEWEST=str(int(join)), HISPARSE_LAB_WORKER_SLOTS=str(int(enabled))):
            summary, rows, _ = lab.run(args)
        check_worker(summary, rows)
        self.assertTrue(summary["worker"]["closed"])
        self.assertEqual(summary["reclaim"]["remaining"], 0)
        return summary

    def test_worker_slots_match_grouped_reads_and_fall_back_for_private_tail(self):
        for flags in ((), ("--pipeline", "tiled", "--tile-pages", "4", "--row-cache-bytes", "262144"),
                      ("--tail", "private", "--seal-every", "32")):
            with self.subTest(flags=flags):
                control, fast = (self.replay(enable, *flags) for enable in (False, True))
                self.assertEqual(control["output_sha256"], fast["output_sha256"])
                self.assertEqual(control["worker"]["swap_calls"], fast["worker"]["swap_calls"])
                for field in ("direct_bytes", "read_direct_ranges", "read_direct_native_tiles",
                              "row_cache_hits", "row_cache_misses"):
                    self.assertEqual(control["totals"].get(field), fast["totals"].get(field))
                self.assertFalse(control["totals"].get("read_worker_slot_batches"))
                calls = fast["totals"]["read_worker_slot_batches"]
                self.assertGreater(calls, 0)
                if "--tail" in flags:
                    self.assertLess(calls, fast["worker"]["swap_calls"])
                else:
                    self.assertEqual(calls, fast["worker"]["swap_calls"])
                if "--pipeline" in flags:
                    self.assertGreater(fast["totals"]["read_direct_native_tiles"], calls)
                    self.assertGreater(fast["totals"]["row_cache_hits"], 0)

    def test_invalid_last_page_fails_before_first_tile_and_attention(self):
        from .lab_worker import _Replay

        gather = ranges.DirectGather.gather_slots
        consume = _Replay.consume

        def inject(direct, layer, dst, pairs, stream):
            blocks = dict.fromkeys(src // 64 for src, _ in pairs)
            self.assertGreater(len(blocks), 1)
            block = next(reversed(blocks))
            row = next(src % 64 for src, _ in pairs if src // 64 == block)
            page = layer.pages[block]
            value = {"users": 0, "valid": page.valid & ~(1 << row),
                     "transfer": SimpleNamespace(store=object())}[field]
            with patch.object(page, field, value):
                return gather(direct, layer, dst, pairs, stream)

        def record(worker, **values):
            seen.append(worker.evidence)
            consume(worker, **values)

        for field in ("users", "valid", "transfer"):
            seen = []
            match = "invalid or retired" if field == "transfer" else "unwritten or released"
            with (self.subTest(field=field), patch.object(_Replay, "consume", record),
                  patch.object(ranges.DirectGather, "gather_slots", inject),
                  patch.object(ranges.DirectGather, "_execute") as execute, self.assertRaisesRegex(ValueError, match)):
                self.replay(True, "--steps", "2", "--pipeline", "tiled", "--tile-pages", "1", join=True)
            execute.assert_not_called()
            self.assertTrue(seen and seen[0]["closed"])
            self.assertEqual(seen[0]["hot_calls"], 0)
