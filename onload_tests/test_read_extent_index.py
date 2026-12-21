from copy import deepcopy
import random
from unittest import TestCase

from .test_read_segments import _Store


class ExtentIndexTests(TestCase):
    def test_reject_overlap_on_both_sides_without_disturbing_existing_grant(self):
        pool = _Store(4)
        self.addCleanup(pool.close)
        x, y, z, w = pool.refs
        pool.kv.map_page(x, offset=128)
        pool.add([0])
        for offset in (65, 128, 191):
            pool.kv.map_page(y, offset=offset)
            with self.assertRaisesRegex(ValueError, "overlapping"):
                pool.prepare([1])
            self.assertEqual(pool.store.window_used, 64)
            self.assertEqual(pool.owner.stats()["objects"], 1)
        for ref, off in ((y, 64), (z, 192), (w, 256)):
            pool.kv.map_page(ref, offset=off)
        manifest = pool.prepare([1, 2, 3])
        for offset in (65, 128, 191, 250):
            bad = deepcopy(manifest)
            bad["bindings"][0][2] = offset
            with self.assertRaisesRegex(ValueError, "overlapping"):
                pool.peer.install(bad, [y, z, w])
            self.assertEqual(pool.peer.stats()["objects"], 1)
        pool.peer.install(manifest, [y, z, w])
        self.assertEqual(pool.peer.spans([(z, 0, 0, 64)]), [(0, 192, 0, 64)])

    def test_out_of_order_retirement_and_reactivation(self):
        rng = random.Random(127)
        pool = _Store(100)
        self.addCleanup(pool.close)
        for index, ref in enumerate(pool.refs):
            pool.kv.map_page(ref, name=index % 2, offset=(index // 2) * 64)
        ids = list(range(100))
        rng.shuffle(ids)
        pool.add(ids[:65])
        for first in range(65, 100, 5):
            pool.add(ids[first:first + 5])
        for width in (1, 2, 20, 1, 57, 88, 100):
            rng.shuffle(ids)
            chosen = ids[:width]
            pool.owner.retire(pool.peer.retire([pool.refs[i] for i in chosen]))
            for side in (pool.owner, pool.peer):
                self.assertEqual(len(side._keys), 100 - width)
                self.assertEqual(sum(map(len, side._ranges.values())), 100 - width)
                self.assertTrue(all(rows == sorted(rows) for rows in side._ranges.values()))
            pool.add(chosen)
        self.assertEqual(pool.register.call_count, 2)
        self.assertEqual(pool.importer.call_count, 2)
