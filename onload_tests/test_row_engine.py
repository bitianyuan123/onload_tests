import os
import sys
from importlib.util import find_spec
from time import perf_counter_ns
from types import SimpleNamespace
from unittest import TestCase, skipUnless
from unittest.mock import Mock, patch

import numpy as np

from hisparse_onload import RowLayout, ops, row_io
from hisparse_onload.testing import load_test_sdk
from . import portable_onload_probe as probe
from .r9_pull_loopback import _C4, direct_mock
from .staged_c4_probe import _PackedKV
from .test_row_cache import cached, check, zeros


class RowEngineTests(TestCase):
    def setUp(self):
        self.enterContext(direct_mock())
        self.enterContext(patch("hisparse_onload.row_cache.allocate_slab", side_effect=zeros))
        self.enterContext(patch.object(ops, "_quarantined", []))

    def test_packed_c4_tails(self):
        for pattern, full in (("burst", 38), ("spread", 0)):
            results = []
            for cache in (False, True):
                kv = _PackedKV()
                kv.init = Mock()
                modules = {"yr.datasystem.hisparse": load_test_sdk(),
                           "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: kv)}
                config = dict(local=dict(host="local", port=1), window_bytes=1 << 20, packed_intervals=True)
                if cache:
                    config["row_cache"] = dict(capacity_bytes=65536, slot_bytes=584, slot_segments=[576, 8])
                with patch.dict(sys.modules, modules), patch.dict(os.environ, HISPARSE_READ_POLICY="3",
                        HISPARSE_INTEGRITY_MODE="1", HISPARSE_SPARSE_CHUNK_BYTES="0"):
                    result = probe.run(config, mode="staged", steps=40, warmup=1, objects=8, ranges=4,
                                       pattern=pattern, row_bytes=584, fanout=1, layout="c4", seed=917)
                results.append(result["output_sha256"])
                self.assertEqual(result["trace"]["layout"], "c4")
                self.assertFalse(kv.objects)
            self.assertEqual(results[0], results[1])
            self.assertEqual(result["row_cache"]["full_batch_hit_ratio"], full / 40)
            self.assertEqual(result["row_cache"]["unique_hit_ratio"], 0.95)
            self.assertEqual(result["measured_source_bytes"], 64 * 584)

    def test_reject_alias_and_invalid_geometry_before_dma(self):
        for options in (dict(engine="auto"), dict(slot_segments=[576, 9]), dict(slot_segments=[0]),
                        dict(staged_overlap_granule_bytes=3)):
            with self.assertRaises(ValueError):
                cached(**options)
        link, tx, (a, b), release = cached(slot_segments=[576, 8])
        dst = bytearray(_C4.page_bytes + 576)
        invalid = [[(1, 0), (2, 0)], [(-1, 0)], [(64, 0)], [(1, 1 << 63)],
                   np.array([[0, 1 << 63]], dtype=np.uint64), [[0.0, 1]]]
        for pairs in invalid:
            with self.assertRaises(ValueError):
                tx.gather_batch([(a, dst, _C4, _C4, pairs)])
        with self.assertRaisesRegex(ValueError, "overlapping"):
            tx.gather_batch([(a, dst, _C4, _C4, [(0, 1)]),
                             (b, memoryview(dst)[576:], _C4, _C4, [(1, 0)])])
        with self.assertRaisesRegex(ValueError, "alias"):
            tx.gather_batch([(a, tx.row_cache.slab, _C4, _C4, [(0, 0)])])
        with self.assertRaises(ValueError):
            layout = RowLayout.linear(64, 584, _C4.page_bytes)
            tx.gather_batch([(a, dst, layout, layout, [(1, 1)])])
        self.assertNotIn("pull_staged_bytes", tx.stats())
        check(tx, link, [(b, [(3, 0), (3, 0)])])
        self.assertEqual(tx.stats()["row_requests"], 1)
        release()
        tx.close_reads()

    @skipUnless(find_spec("_hisparse_rows"), "build HISPARSE_WITH_ROW_ENGINE")
    def test_differential_eviction_tiling_and_admission(self):
        for threshold in (1, 2):
            for protected in (0, 75):
                results = []
                for engine in ("python", "native"):
                    rng = np.random.default_rng(918)
                    link, tx, refs, release = cached(slots=12, engine=engine, admission_hits=threshold,
                                                    protected_percent=protected, slot_segments=[576, 8],
                                                    reuse_window_bytes=13000)
                    sequence = []
                    for step in range(60):
                        width = int(rng.integers(1, 10))
                        rows = [(ref, [(int(rng.integers(10)), 2*j+i) for j in range(width)])
                                for i, ref in enumerate(refs)]
                        data = check(tx, link, rows)
                        self.assertEqual(data.get("row_native_batches", 0), (step+1) if engine == "native" else 0)
                        self.assertEqual(data["row_direct_slot_bytes"], data["pull_staged_bytes"])
                        sequence.append(tuple(data.get(k, 0) for k in (
                            "row_hits", "row_unique_hits", "row_evictions", "row_distant",
                            "row_protected", "row_resident", "row_transient", "pull_staged_bytes")))
                    results.append(sequence)
                    release()
                    tx.close_reads()
                self.assertEqual(*results)

    def test_planar_background_read(self):
        link, tx, (a, _), release = cached(True, slot_segments=[576, 8])
        for _ in range(3):
            stats = check(tx, link, [(a, [(1, 0), (2, 1), (3, 2)])])
            tx.row_cache.wait_prefetch()
        self.assertEqual(stats["row_hits"], 3)
        self.assertEqual(stats["pull_fill_bytes"], 3 * 584)
        self.assertEqual(stats["row_planar_batches"], 3)
        release()
        tx.close_reads()

    def test_staged_join_failure_and_conflict(self):
        for failure in ("ok", "cold", "hot"):
            link, tx, (a, b), release = cached(staged_overlap_granule_bytes=1)
            check(tx, link, [(a, [(0, 1)])])
            events = []
            read = link.tx.read_rows

            def submit(slab, hits, consumers, outputs, stream, counts):
                events.append("post")
                def wait():
                    events.append("wait")
                    if failure == "hot":
                        raise TimeoutError()
                    row_io.scatter(slab, hits, consumers, outputs, stream)
                return SimpleNamespace(wait=wait, copied_bytes=584), perf_counter_ns(), perf_counter_ns()

            def load(*args, **kwargs):
                events.append("cold")
                if failure == "cold":
                    raise ValueError("rejected")
                return read(*args, **kwargs)

            batch = [(a, [(0, 2)]), (b, [(1, 3)])]
            with patch.object(tx.row_cache.staged_overlap, "submit", side_effect=submit), \
                    patch.object(link.tx, "read_rows", side_effect=load):
                if failure == "ok":
                    stats = check(tx, link, batch)
                    self.assertEqual(stats["row_overlap_batches"], 1)
                    self.assertEqual(stats["row_resident"], 2)
                else:
                    with self.assertRaises(ops.DrainError if failure == "hot" else ValueError):
                        check(tx, link, batch)
                    self.assertEqual(tx.stats()["row_resident"], 1)
            self.assertEqual(events, ["post", "cold", "wait"])
            if failure == "hot":
                self.assertTrue(tx.row_cache.unsafe)
            else:
                release()
                tx.close_reads()

        link, tx, (a, _), release = cached(staged_overlap_granule_bytes=1 << 62)
        check(tx, link, [(a, [(1, 0)])])
        with patch.object(tx.row_cache.staged_overlap, "submit") as submit:
            stats = check(tx, link, [(a, [(1, 0), (2, 1)])])
            submit.assert_not_called()
            self.assertEqual(stats["row_staged_conflicts"], 1)
        release()
        tx.close_reads()

    @skipUnless(find_spec("_hisparse_rows"), "build HISPARSE_WITH_ROW_ENGINE")
    def test_packed_placement_and_errors(self):
        import _hisparse_rows as native

        dst = bytearray(b"........")
        valid = (b"123456", 32, ((3, 4), (21, 2)), [(21, 0, 2), (5, 6, 2), (3, 3, 2)])
        self.assertEqual(native.unpack(dst, [valid]), 6)
        self.assertEqual(dst, b"56.12.34")
        for bad in ((b"12345", *valid[1:]), (b"1234567", *valid[1:]),
                    (*valid[:3], [(3, 7, 4), (21, 0, 2)]),
                    (*valid[:3], [(3, 0, 1), (5, 1, 2), (21, 3, 2)]),
                    (memoryview(dst)[:6], *valid[1:])):
            with self.assertRaises(ValueError):
                native.unpack(dst, [bad])
        with self.assertRaises(ValueError):
            cached(engine="python", native_unpack=True)
        with self.assertRaises(ValueError):
            cached(engine="native", native_unpack=True)
