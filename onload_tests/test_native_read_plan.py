from importlib.util import find_spec
import os
from random import Random
from unittest import TestCase, skipUnless
from unittest.mock import patch, Mock

from hisparse_onload.urma_pull import RegisteredReadSession
from hisparse_onload.routing import request_scope


def session(engine, source, rails, sge, limit, threshold=16, routing="contiguous"):
    group = Mock(read_rails=rails)
    with patch.dict(os.environ, HISPARSE_READ_PLANNER=engine):
        return RegisteredReadSession(group, rails=rails, source_bytes=source, destination_bytes=16384,
                                     generation=2, is_live=lambda _: True, wait_reusable=lambda **_: None,
                                     max_wr_bytes=limit, max_dst_sge=sge, queue_depth=16,
                                     stripe_threshold_bytes=threshold, batch_routing=routing)


@skipUnless(find_spec("_hisparse_read_plan"), "build HISPARSE_WITH_ROW_ENGINE")
class NativeReadPlan(TestCase):
    def test_matches_python_wr_order_ranges_and_rail_distribution(self):
        rng = Random(917)
        for source in (8192, (4096, 4096)):
            for count in (1, 2, 4):
                for fanout in (False, True):
                    for _ in range(40):
                        size = rng.randrange(1, 56)
                        lanes = tuple(f"q{i}" for i in range(count))
                        args = source, lanes, rng.randrange(1, 7), rng.randrange(7, 257), rng.choice((1, 128, 4096))
                        a, b = (session(e, *args) for e in ("python", "native"))
                        a._next_rail = b._next_rail = rng.randrange(count)
                        destinations = rng.sample(range(160), size)
                        rows = []
                        for i, dst in enumerate(destinations):
                            src = rng.randrange(i + 1) if fanout else i
                            span = (32 * src, 32 * dst, rng.choice((8, 16, 32)))
                            rows.append((i % 2,) + span if isinstance(source, tuple) else span)
                        rng.shuffle(rows)
                        with request_scope("req7"):
                            self.assertEqual(a._requests(rows, fanout), b._requests(rows, fanout))
                        self.assertEqual(a._requests(rows, fanout), b._requests(rows, fanout))

    def test_rejects_invalid_before_post_and_never_merges_across_regions(self):
        s = session("native", (16, 16), ("a",), 3, 64)
        for spans in ([], [(0, 0, 0, 0)], [(0, -1, 0, 1)], [(2, 0, 0, 1)],
                      [(0, 15, 0, 2)], [(1, 1, 16383, 2)], [(False, 0, 0, 1)],
                      [(0, 0, 1 << 63, 1)], [(0, 0, 0, 4), (1, 0, 3, 1)],
                      [(0, 0, 0, 4), (0, 1, 5, 2)], [(0,0,0,1)] * 4097):
            with self.assertRaises(ValueError):
                s.read(spans, generation=2)
        s._group.post_chain.assert_not_called()
        requests = s._requests([(0, 12, 0, 4), (1, 0, 4, 4)], False)
        self.assertEqual([wr.dst_offset for wr in requests], [12, 17])
        self.assertEqual([wr.nbytes for wr in requests], [4, 4])

    def test_compatible_array_fallback_is_not_counted_as_native(self):
        import numpy as np
        s = session("native", (16, 16), ("a",), 3, 64)
        rows = [(0, 12, 0, 4), (1, 0, 4, 4)]
        expected = s._requests(rows, False)
        self.assertTrue(s._planned_natively)
        for raw in (np.array(rows), [tuple(map(np.int64, row)) for row in rows]):
            self.assertEqual(s._requests(raw, False), expected)
            self.assertFalse(s._planned_natively)

    def test_budget_and_wrong_engine(self):
        with self.assertRaises(ValueError):
            session("typo", 100, ("a",), 3, 64)
        s = session("native", 1 << 24, ("a",), 1, 1)
        with self.assertRaises(ValueError):
            s._requests([(0, 0, 1 << 20)], False)
