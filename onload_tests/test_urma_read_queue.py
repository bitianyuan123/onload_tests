import ctypes as C
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from hisparse_onload.multirail import Completion, PostRejected
from hisparse_onload.ops import DrainError
from hisparse_onload.urma_owner import OwnerQueueStats, OwnerRegistration
from hisparse_onload.urma_read_queue import (
    RegisteredReadQueue, load_read_library, open_registered_read_group,
)


ROOT = Path(__file__).resolve().parents[1]
CAPSULE = b"hisparse_onload.urma_binding.v1"


class TestReadRegistration(unittest.TestCase):
    def test_missing_abi_never_falls_back_to_write(self):
        write = Mock()
        lib = SimpleNamespace(hso_urma_post_write=write, hso_urma_post_chain=write)
        release = Mock(return_value=None)
        reg = OwnerRegistration({"a": object()}, 30, Mock(), Mock(), release)
        with self.assertRaises(NotImplementedError):
            open_registered_read_group(reg, source_bytes=30, rails=["a"], read_library=lib)
        release.assert_called_once()
        write.assert_not_called()

    @patch("hisparse_onload.urma_read_queue._quarantined", new_callable=list)
    def test_revoke_failure_quarantines_invalid_registration(self, held):
        reg = OwnerRegistration({"a": object()}, 30, Mock(), Mock(), Mock(return_value=False))
        with self.assertRaises(DrainError):
            open_registered_read_group(reg, source_bytes=30, rails=["b"], read_library=None)
        self.assertEqual(held, [reg])


class TestRegisteredReadQueue(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        include = os.environ.get("HISPARSE_URMA_INCLUDE_DIR") or next((str(p) for p in (
            ROOT / "umdk/src/urma/lib/urma/core/include", Path("/usr/include/ub/umdk/urma"),
            Path("/usr/include/urma"), Path("/usr/include")) if (p / "urma_api.h").is_file()), None)
        cc = shutil.which(os.environ.get("CC", "cc"))
        if not include or not cc:
            raise unittest.SkipTest("set HISPARSE_URMA_INCLUDE_DIR and install a C compiler")
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        native = ROOT / "hisparse_onload/native"
        output = Path(temp.name) / "read_fixture.so"
        subprocess.run([cc, "-std=gnu11", "-Werror", "-Wall", "-Wextra", "-fPIC", "-shared",
                        "-DHISPARSE_URMA_OWNER_FIXTURE", "-I", include, "-I", str(native),
                        str(native / "urma_writes.c"), str(ROOT / "onload_tests/test_urma_writes.c"),
                        "-o", str(output)], check=True)
        cls.lib = load_read_library(output)
        for f in (cls.lib.test_queue_new, cls.lib.test_read_queue_new):
            f.argtypes = [C.c_uint32, C.c_void_p, C.c_void_p, C.c_uint32]
            f.restype = C.c_void_p
        cls.lib.test_read_lease.argtypes = [C.c_uint32, C.c_void_p, C.c_void_p, C.c_uint32, C.c_uint32]
        cls.lib.test_read_lease.restype = C.c_void_p
        cls.lib.test_read_sibling.argtypes = [C.c_void_p, C.c_void_p, C.c_uint32]
        cls.lib.test_read_sibling.restype = C.c_void_p
        cls.lib.test_queue_free.argtypes = [C.c_void_p]
        cls.lib.test_queue_free.restype = None
        for f in (cls.lib.test_lost_reply, cls.lib.test_reject_at, cls.lib.test_skip_polls):
            f.argtypes, f.restype = [C.c_int], None
        cls.lib.test_reset.argtypes, cls.lib.test_reset.restype = [], None

    def setUp(self):
        self.lib.test_reset()
        self.remote = (C.c_uint8 * 32)(*range(32))
        self.local = (C.c_uint8 * 32)(*([0xfa] * 32))

    def capsule(self, jetty=1, *, write=False):
        create = self.lib.test_queue_new if write else self.lib.test_read_queue_new
        binding = create(jetty, self.remote, self.local, len(self.remote))
        return self.wrap(binding)

    def wrap(self, binding):
        self.addCleanup(self.lib.test_queue_free, binding)
        capsule = C.pythonapi.PyCapsule_New
        capsule.argtypes = [C.c_void_p, C.c_char_p, C.c_void_p]
        capsule.restype = C.py_object
        return capsule(binding, CAPSULE, None)

    def test_preimported_object_set_one_list_no_cross_object_sge(self):
        from hisparse_onload.urma_pull import open_read_session

        primary = self.lib.test_read_queue_new(1, self.remote, self.local, 32)
        second = (C.c_uint8 * 24)(*range(100, 124))
        sibling = self.lib.test_read_sibling(primary, second, 24)
        reg = OwnerRegistration({"a": (self.wrap(primary), self.wrap(sibling))}, 30, Mock(),
                                Mock(return_value=None), Mock(return_value=None))
        session = open_read_session(
            reg, rails=("a",), source_bytes=(30, 22), read_library=self.lib, max_wr_bytes=32,
            generation=7, is_live=lambda g: g == 7, wait_reusable=lambda **kw: None,
            queue_depth=8, max_dst_sge=4, post_chain=8, stats=OwnerQueueStats())
        self.assertEqual(session.queue_stats().get('posted_wrs', 0), 0)
        for bad in ([(0, 29, 0, 2)], [(2, 0, 0, 1)], [(0, 1, 2, 1), (1, 5, 2, 1)]):
            with self.assertRaises(ValueError):
                session.read(bad, generation=7)
        result = session.read([(0, 28, 0, 2), (1, 0, 2, 2), (1, 2, 8, 2), (1, 12, 16, 2)], generation=7)
        self.assertEqual((result.nbytes, result.posts, result.wrs, result.sges, result.completions), (8, 1, 3, 4, 3))
        live = session.queue_stats()
        self.assertEqual(tuple(live[k] for k in ("posted_wrs", "post_calls", "completion_events")), (3, 1, 3))
        expected = bytearray([0xfa]*32)
        expected[1:5] = bytes([29, 30, 101, 102])
        expected[9:11], expected[17:19] = bytes([103, 104]), bytes([113, 114])
        self.assertEqual(bytes(self.local), expected)
        session.close()
        reg.release.assert_called_once()

    def test_one_owner_lease_to_many_local_reads_then_revoke(self):
        import numpy as np
        from hisparse_onload.owner_metadata import OwnerMetadata
        from hisparse_onload.owner_read_exports import OwnerReadExports
        from hisparse_onload.testing import load_test_sdk
        from hisparse_onload.urma_pull import open_read_session
        from .r9_read_probe import run
        from .staged_c4_probe import _PackedKV

        kv = _PackedKV()
        store = load_test_sdk().HiSparseStore(kv, 200000, namespace="leased", profile=True)
        private = store.private_request()
        table = OwnerMetadata()
        revoked = Mock(return_value=None)

        def register(view, generation, registered_bytes):
            self.buffer = np.frombuffer(view, dtype=np.uint8)
            return SimpleNamespace(read_only=True, isolated=True, registered_bytes=registered_bytes,
                                   descriptor=b"fixture", revoke_and_drain=revoked)

        exports = OwnerReadExports(table, register, max_bytes=40000, max_registered_bytes=81920,
                                   max_entries=1, reserve_bytes=40000)

        def factory(*, target, source, destination_bytes):
            ref = private.put("page", source)
            token = table.install("req", 1, private.store, [ref], is_live=lambda r: r == ref)
            handle, = table.describe(token, [ref])
            reply = exports.issue(token, ref, handle=handle, registered_bytes=81920)
            g = reply["generation"]
            buffer = (C.c_uint8 * destination_bytes)()
            bindings = {name: self.wrap(self.lib.test_read_lease(i+1, self.buffer.ctypes.data, buffer,
                                                                 len(source), destination_bytes))
                        for i, name in enumerate(("a", "b"))}

            def release():
                self.buffer = None
                exports.revoke(g)

            reg = OwnerRegistration(bindings, destination_bytes, Mock(), Mock(return_value=None), release)
            session = open_read_session(
                reg, rails=bindings, source_bytes=reply["source_bytes"], read_library=self.lib, max_wr_bytes=4096,
                queue_depth=8, max_dst_sge=4, post_chain=8, generation=g,
                is_live=lambda gen: gen == g, wait_reusable=lambda **kw: None)
            return SimpleNamespace(target=target, generation=g, session=session, snapshot=lambda: bytes(buffer),
                                   reset=lambda value: C.memset(buffer, value, len(buffer)),
                                   control_counts=lambda: {"worker_get": store.profile_snapshot()["read_native_calls"]})

        try:
            row = run(factory, target="host", iterations=64, warmup=1, pattern="isolated", layout="compact")
            self.assertEqual(row["control_delta"]["worker_get"], 0)
            self.assertEqual(row["totals"]["wrs"], 16 * 64)
            self.assertEqual(store.profile_snapshot()["read_native_calls"], 1)
            self.assertEqual(store.window_used, 0)
            revoked.assert_called_once()
        finally:
            exports.close()
            table.close()
            private.close()
        self.assertFalse(kv.objects)

    def test_site_probe_to_native_read_with_poison_and_guard_regions(self):
        from hisparse_onload.urma_pull import open_read_session
        from .r9_read_probe import run

        def factory(*, target, source, destination_bytes):
            self.remote = (C.c_uint8 * (len(source) + 2)).from_buffer_copy(b"!" + source + b"!")
            self.local = (C.c_uint8 * len(self.remote))()
            names = ("a", "b")
            reg = OwnerRegistration({name: self.capsule(i+1) for i, name in enumerate(names)}, len(source),
                                    Mock(), Mock(return_value=None), Mock(return_value=None))
            session = open_read_session(
                reg, rails=names, source_bytes=len(source), read_library=self.lib, max_wr_bytes=4096,
                queue_depth=8, max_dst_sge=4, post_chain=8, cq_batch=8, generation=5,
                is_live=lambda g: g == 5, wait_reusable=lambda **kw: None)
            def snapshot():
                self.assertEqual(self.local[0], 0)
                self.assertFalse(any(self.local[destination_bytes+1:]))
                self.assertEqual(bytes(self.remote), b"!" + source + b"!")
                return bytes(self.local[1:destination_bytes+1])
            return SimpleNamespace(target=target, generation=5, session=session, snapshot=snapshot,
                                   reset=lambda value: C.memset(C.addressof(self.local) + 1, value, destination_bytes))

        row = run(factory, target="host", iterations=29, warmup=1)
        self.assertEqual(row["totals"]["nbytes"], 29 * 4672)
        self.assertEqual(row["rail_bytes"], [29 * 2336] * 2)
        self.assertTrue(row["multi_sge_observed"])

    def test_timing_separates_wait_calls_from_native_polls_and_resets_per_read(self):
        from hisparse_onload.urma_pull import open_read_session
        reg = OwnerRegistration({"a": self.capsule()}, 30, Mock(), Mock(return_value=None), Mock(return_value=None))
        with patch.dict(os.environ, HISPARSE_READ_TIMING="1"):
            session = open_read_session(
                reg, rails=("a",), source_bytes=30, read_library=self.lib, max_wr_bytes=4,
                generation=7, is_live=lambda g: g == 7, wait_reusable=lambda **kw: None,
                queue_depth=2, post_chain=2, spin_polls=2, cq_batch=4)
        self.addCleanup(session.close)
        self.lib.test_skip_polls(3)
        for expected in ((1, 4, 3, 1, 1), (1, 1, 0, 1, 0)):
            r = session.read([(0, 0, 8)], generation=7)
            self.assertEqual((r.posts, r.wrs, r.completions), (1, 2, 2))
            self.assertEqual(tuple(r.timing[k] for k in (
                "cq_wait_calls", "cq_polls", "cq_empty", "cq_nonempty", "cq_activity_waits")), expected)
            for key in ("session_lock_ns", "reuse_ns", "post_ns", "cq_wait_ns", "cq_process_ns", "visible_ns"):
                self.assertGreaterEqual(r.timing[key], 0)
        self.assertEqual(session.queue_stats()["poll_calls"], 5)
        reg.wait_activity.assert_called_once()

    def test_invalid_timing_releases_registration(self):
        from hisparse_onload.urma_pull import open_read_session
        reg = OwnerRegistration({"a": self.capsule()}, 30, Mock(), Mock(return_value=None), Mock(return_value=None))
        with patch.dict(os.environ, HISPARSE_READ_TIMING="yes"), self.assertRaisesRegex(ValueError, "TIMING"):
            open_read_session(
                reg, rails=("a",), source_bytes=30, read_library=self.lib, max_wr_bytes=4,
                generation=7, is_live=lambda g: g == 7, wait_reusable=lambda **kw: None, queue_depth=2)
        reg.release.assert_called_once()

    def test_session_from_import_to_multi_queue_fence(self):
        from hisparse_onload.urma_pull import open_read_session
        reg = dict(bindings={"a": self.capsule(), "b": self.capsule(2)}, destination_bytes=30,
                   wait_activity=Mock(), confirm_drained=Mock(return_value=None), release=Mock(return_value=None))
        session = open_read_session(
            reg, rails=["a", "b"], source_bytes=30, read_library=self.lib, cq_batch=4, generation=7,
            is_live=lambda g: g == 7, wait_reusable=lambda **kw: None, max_wr_bytes=4,
            queue_depth=2, max_dst_sge=2, post_chain=3)
        spans = [(0, 10, 2), (2, 2, 2), (8, 16, 2), (10, 5, 2), (14, 19, 8)]
        for _ in range(2):
            r = session.read(spans, generation=7)
            self.assertEqual((r.nbytes, r.wrs, r.sges, r.completions, r.posts), (16, 4, 6, 4, 2))
            self.assertEqual(r.by_rail, {"a": 8, "b": 8})
            expected = bytearray([0xfa] * 32)
            for src, dst, n in spans:
                expected[dst+1:dst+1+n] = bytes(range(src+1, src+1+n))
            self.assertEqual(bytes(self.local), expected)
        self.assertEqual(reg["confirm_drained"].call_count, 2)
        session.close()
        reg["release"].assert_called_once_with()

    def test_chain_and_single_use_only_read_and_preserve_remote_bytes(self):
        stats = OwnerQueueStats()
        reg = dict(bindings={"a": self.capsule(), "b": self.capsule(2)}, destination_bytes=30,
                   wait_activity=Mock(), confirm_drained=Mock(return_value=None), release=Mock(return_value=None))
        group = open_registered_read_group(reg, source_bytes=30, rails=["b", "a"], read_library=self.lib,
                                           post_chain=4, cq_batch=4, spin_polls=2, stats=stats)
        self.lib.test_skip_polls(2)
        wr_id = (1 << 62) + 8
        with patch.object(self.lib, "hso_urma_post_write", side_effect=AssertionError("WRITE")), \
                patch.object(self.lib, "hso_urma_post_chain", side_effect=AssertionError("WRITE")):
            group.post("a", wr_id, [(10, 2), (1, 1)], 4)
            self.assertEqual(group.post_chain([("b", 7, [(3, 2)], 16), ("b", 9, [(6, 2)], 26)]), (2, None))
        self.assertEqual(group.wait_completions(timeout_s=1),
                         [Completion(9, "b", 2), Completion(7, "b", 2), Completion(wr_id, "a", 3)])
        group.wait_visible(timeout_s=0.5)
        group.release()
        group.release()
        self.assertEqual(bytes(self.remote), bytes(range(32)))
        expected = bytearray([0xfa] * 32)
        expected[11:13], expected[2], expected[4:6], expected[7:9] = bytes([5, 6]), 7, bytes([17, 18]), bytes([27, 28])
        self.assertEqual(bytes(self.local), expected)
        reg["confirm_drained"].assert_called_once_with(timeout_s=0.5)
        reg["wait_activity"].assert_not_called()
        reg["release"].assert_called_once_with()
        counts = stats.snapshot()
        self.assertEqual((counts["post_calls"], counts["posted_wrs"], counts["posted_sges"]), (2, 3, 4))
        self.assertEqual((counts["completion_events"], counts["completion_batches"]), (3, 1))

    def test_wrong_direction_bounds_overlap_and_count_fail_before_doorbell(self):
        q = RegisteredReadQueue(self.lib, "a", self.capsule())
        wrong = RegisteredReadQueue(self.lib, "a", self.capsule(write=True))
        with self.assertRaises(PostRejected):
            wrong.post(1, [(0, 1)], 0)
        valid = ("a", 1, [(1, 1)], 0)
        for invalid in (("a", 2, [], 0), ("a", 2, [(0, 1)] * 7, 0), ("b", 2, [(5, 1)], 0),
                        ("a", 2, [(30, 1)], 0), ("a", 2, [(0, 2)], 29), ("a", 2, [(0, 2)], 0),
                        ("a", 2, [(9, 0)], 0), ("a", 2, [(5, 1)], -1), ("a", 1, [(5, 1)], 0)):
            with self.subTest(invalid=invalid), self.assertRaises(PostRejected):
                q.post_chain([valid, invalid])
        self.assertEqual(self.lib.test_post_calls(), 0)
        self.assertEqual(bytes(self.local), b"\xfa" * 32)
        q.post(9, [(i * 2, 1) for i in range(6)], 24)
        self.assertEqual(q.poll(), [Completion(9, "a", 6)])
        self.assertEqual(self.local[1:13:2], list(range(25, 31)))

    def test_partial_and_unknown_acceptance_are_distinct(self):
        q = RegisteredReadQueue(self.lib, "a", self.capsule())
        self.lib.test_reject_at(0)
        with self.assertRaises(PostRejected):
            q.post(42, [(0, 1)], 0)
        self.lib.test_reject_at(1)
        accepted, reason = q.post_chain([("a", 4, [(1, 1)], 4), ("a", 6, [(3, 1)], 6)])
        self.assertEqual(accepted, 1)
        self.assertIsInstance(reason, str)
        self.assertEqual(q.poll(), [Completion(4, "a", 1)])
        self.assertEqual((self.local[2], self.local[4]), (5, 0xfa))
        self.lib.test_reject_at(-1)
        self.lib.test_lost_reply(1)
        with self.assertRaises(DrainError):
            q.post(8, [(5, 1)], 8)
        self.assertEqual(q.poll(), [Completion(8, "a", 1)])

    def test_invalid_native_length_duplicate_cq_and_bad_limits_release_once(self):
        binding = self.capsule()
        for size, rails, options in ((29, ["a"], {}), (30, ["a", "b"], {}), (30, ["a", "a"], {}),
                                     (30, ["a"], {"cq_batch": 0}), (30, ["a"], {"post_chain": 33}),
                                     (30, ["a"], {"spin_polls": True})):
            release = Mock(return_value=None)
            reg = OwnerRegistration(dict.fromkeys(rails, binding), 30, Mock(), Mock(), release)
            with self.subTest(size=size, rails=rails, options=options), self.assertRaises(ValueError):
                open_registered_read_group(reg, source_bytes=size, rails=rails, read_library=self.lib, **options)
            release.assert_called_once_with()
        self.assertEqual(self.lib.test_post_calls(), 0)
