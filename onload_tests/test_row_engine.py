import os
import sys
from importlib.util import find_spec
from time import perf_counter_ns
from types import SimpleNamespace
from unittest import TestCase, skipUnless
from unittest.mock import Mock, patch

import numpy as np

from hisparse_onload import RowLayout, ops, row_io
from hisparse_onload.layout import Segment
from hisparse_onload.row_directory import Page, RowDirectory
from hisparse_onload.row_policy import runs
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


@skipUnless(find_spec("_hisparse_rows"), "build HISPARSE_WITH_ROW_ENGINE")
class NativeDirectoryTests(TestCase):
    def setUp(self):
        import _hisparse_rows

        self.native = _hisparse_rows
        self.a = Page(self, "a", 0, _C4)
        self.b = Page(self, "b", 0, _C4)

    def test_run_counts_and_exact_placement(self):
        equivalent = Page(self, "a", 0, _C4)
        keys = [(self.a, 0), (self.b, 5), (equivalent, 1), (equivalent, 2), (self.a, 4), (self.b, 3)]
        consumers = dict.fromkeys(keys)
        for mask in range(1 << len(keys)):
            hits = {k: i for i, k in enumerate(keys) if mask & (1 << i)}
            self.assertEqual(self.native.features(consumers, hits), runs(consumers, hits))
            for planes in (None, row_io.plane_layout([576, 8], 8, 600)):
                self.assertEqual(row_io.transfer_list(hits, 600, planes, self.native),
                                 list(row_io.transfers(hits, 600, planes)))
        self.assertEqual(self.native.features({}, {}), (0, 0))
        layout = RowLayout(4, 64, (Segment(0, 4, 4), Segment(16, 8, 4)))
        padded = Page(self, "padded", 0, layout)
        unsorted = dict.fromkeys((padded, i) for i in (3, 0, 2, 1))
        for hits, expected in (({}, (5, 5)), ({(padded, 1): 2}, (5, 5)), ({(padded, 3): 0}, (5, 4))):
            self.assertEqual(self.native.features(unsorted, hits), expected)
            self.assertEqual(runs(unsorted, hits), expected)
        for invalid in ({(self.a, 64): 0}, {(self.a, 1): 1 << 62}):
            with self.assertRaises(ValueError):
                self.native.transfers(invalid, 600, None)

    def test_page_identity_refresh_and_drain(self):
        bindings = row_io.PageBindings()
        store = Mock()
        store.cached_read_version.side_effect = (0, 0, 1, 1)
        ref = object()
        first = bindings.bind(store, ref, _C4)
        self.assertIs(first, bindings.bind(store, ref, _C4))
        renewed = bindings.bind(store, ref, _C4)
        self.assertEqual(renewed.version, 1)
        self.assertNotEqual(first, renewed)
        bindings.clear()
        self.assertIsNot(renewed, bindings.bind(store, ref, _C4))
        self.assertEqual(store.cached_read_version.call_count, 4)

    def test_registered_and_device_granules_match_reference(self):
        slab = zeros(64 * 584)
        target = SimpleNamespace(data_ptr=lambda: 0x400000)
        physical = row_io.plane_layout([576, 8], 64, 584)
        outputs = row_io.NativeOutputs(self.native)
        outputs.append((self.a, target, _C4, physical, 584))
        segments = row_io._slot_segments(_C4, physical, _C4)
        outputs.records.append((self.a, [], 64, 64, _C4.page_bytes, segments,
                                target.data_ptr(), _C4.page_bytes, 1))
        hits = {(self.a, 0): 0}
        for slot in (1, 8, 16, 17, 32, 63):
            consumers = {(self.a, 0): [(0, 0)], (self.a, 1): [(0, slot)]}
            cold = list(row_io.transfers({(self.a, 1): slot}, 584, physical))
            for granule in (2, 64, 128, 256, 4096):
                args = slab, hits, cold, 584, physical, granule
                self.assertEqual(row_io.separate_slots(*args), row_io.separate_slots(*args, self.native))
                self.assertEqual(row_io._separate_granules(hits, consumers, outputs, granule),
                                 row_io._separate_granules(hits, consumers, list(outputs), granule))
        with self.assertRaises(ValueError):
            self.native.separate_targets(outputs.records, consumers, hits, 0)

    def test_directory_failures_preserve_residents(self):
        directory = RowDirectory(3, engine=self.native)
        a, b, c, d, e = [(self.a, i) for i in range(5)]
        directory.publish(directory.reserve([a, b]))
        directory.cancel(directory.reserve([c]))
        initial = directory.stats()
        for keys, pinned, exc in (([d, e], (a, b), BufferError), ([c, c], (), ValueError),
                                  ([a], (), ValueError)):
            with self.assertRaises(exc):
                directory.reserve(keys, pinned)
            self.assertEqual(directory.stats(), initial)
        with self.assertRaises(ValueError):
            directory.publish({c: 2, a: 1})
        self.assertEqual(directory.pages, {self.a: {0: 0, 1: 1}})
        slots = directory.reserve([c, d], (a,))
        self.assertEqual(slots, {c: 1, d: 2})
        directory.publish(slots)
        self.assertEqual(directory.pages, {self.a: {0: 0, 2: 1, 3: 2}})

    def test_delayed_admission_matches_python_with_bounded_history(self):
        for limit in (1, 5, 50):
            for window in (0, 584 * 4):
                args = dict(admission_hits=3, history_entries=limit, reuse_window_bytes=window)
                reference = RowDirectory(8, **args)
                native = RowDirectory(8, engine=self.native, **args)
                for i in range(40):
                    consumers = {(self.a, i % 3): [(0, 0)], (self.b, i % 7): [(1, 1)], (self.b, 10): [(1, 2)]}
                    expected = reference.observe(consumers)
                    self.assertEqual(expected, native.observe_native(self.native, consumers)[:2])
                    self.assertEqual(reference._history, native._history)
                    self.assertEqual(reference.stats(), native.stats())

    def test_array_pairs_and_fallback(self):
        class Ref:
            durable, size = False, _C4.page_bytes

        ref, dst, store = Ref(), bytearray(_C4.page_bytes), Mock()

        def planned(pairs):
            return row_io.plan(store, [(ref, dst, _C4, _C4, pairs)], 584, engine=self.native)[1]

        pairs = [(2, 6), (1, 2), (1, 2)]
        expected = planned(pairs)
        for dtype in ("i1", "i2", "i4", "i8", "u1", "u2", "u4", "u8", ">i8"):
            array = np.array(pairs, dtype=dtype)
            self.assertEqual(planned(array), expected)
            self.assertEqual(planned(np.asfortranarray(array)), expected)
            self.assertEqual(planned(list(array)), expected)
            self.assertEqual(planned([tuple(row) for row in array]), expected)
        for dtype in ("i1", "i2", "i4", "i8"):
            with self.assertRaises(ValueError):
                planned(np.array([[-1, 0]], dtype=dtype))
        with self.assertRaises(ValueError):
            planned(np.array([[0, 1 << 63]], dtype=np.uint64))
