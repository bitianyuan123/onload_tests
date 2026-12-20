import ctypes as C
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from . import urma_post_probe as probe


class NativeProbeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        root = Path(__file__).resolve().parents[1]
        include = os.getenv("HISPARSE_URMA_INCLUDE_DIR") or next((str(p) for p in (
            root / "umdk/src/urma/lib/urma/core/include", Path("/usr/include/ub/umdk/urma"),
            Path("/usr/include/urma"), Path("/usr/include")) if (p / "urma_api.h").is_file()), None)
        cc = shutil.which(os.environ.get("CC", "cc"))
        if not include or not cc:
            raise unittest.SkipTest("set HISPARSE_URMA_INCLUDE_DIR and install a C compiler")
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        native = root / "hisparse_onload/native"
        output = Path(temp.name) / "probe.so"
        subprocess.run([cc, "-std=gnu11", "-O2", "-Werror", "-Wall", "-Wextra", "-fPIC", "-shared",
                        "-DHISPARSE_URMA_OWNER_FIXTURE", "-I", include, "-I", str(native),
                        str(native / "urma_writes.c"), str(native / "urma_post_probe.c"),
                        str(root / "onload_tests/test_urma_writes.c"), "-o", str(output)], check=True)
        cls.lib = C.CDLL(str(output))
        for f in (cls.lib.test_queue_new, cls.lib.test_read_queue_new):
            f.argtypes, f.restype = [C.c_uint32, C.c_void_p, C.c_void_p, C.c_uint32], C.c_void_p
        cls.lib.test_queue_free.argtypes, cls.lib.test_queue_free.restype = [C.c_void_p], None
        cls.lib.test_reset.restype = None
        for f in (cls.lib.test_skip_polls, cls.lib.test_reject_at, cls.lib.test_lost_reply, cls.lib.test_zero_completion):
            f.argtypes, f.restype = [C.c_int], None

    def setUp(self):
        self.lib.test_reset()
        held = patch.object(probe, "_HELD", [])
        self.addCleanup(held.stop)
        held.start()

    def factory(self, *, route, target, source, destination_bytes, **kwargs):
        size = destination_bytes + 2
        src = (C.c_uint8 * size).from_buffer_copy(b"!" + source + b"!")
        dst = (C.c_uint8 * size)()
        new = self.lib.test_read_queue_new if route == "read" else self.lib.test_queue_new
        binding = new(7, src, dst, size)
        self.addCleanup(self.lib.test_queue_free, binding)
        wrap = C.pythonapi.PyCapsule_New
        wrap.argtypes, wrap.restype = [C.c_void_p, C.c_char_p, C.c_void_p], C.py_object

        def reset(value):
            C.memset(C.addressof(dst)+1, value, destination_bytes)

        def snapshot():
            self.assertEqual(bytes(src), b"!" + source + b"!")
            self.assertEqual(dst[0] + dst[-1], 0)
            return bytes(dst)[1:-1]

        self.site = SimpleNamespace(route=route, target=target, reset=reset, snapshot=snapshot,
                                    binding=wrap(binding, b"hisparse_onload.urma_binding.v1", None),
                                    confirm_drained=Mock(return_value=None), release=Mock(return_value=None),
                                    quarantine=Mock(), verified_zero_write=True)
        return self.site

    def trial(self, **kw):
        opts = dict(route="read", target="host", iterations=5, warmup=2, segments=16, depth=8)
        opts.update(kw)
        return probe.run(self.factory, self.lib, **opts)

    def test_isolate_post_sge_and_cq(self):
        digests = set()
        for route in ("read", "write"):
            for sge, chain, poll, wrs, posts, polls in (
                    (1, 1, 1, 16, 16, 16), (1, 4, 1, 16, 4, 16), (1, 4, 8, 16, 4, 2), (4, 4, 8, 4, 1, 1)):
                with self.subTest(route=route, sge=sge, chain=chain, poll=poll):
                    self.lib.test_reset()
                    row = self.trial(route=route, sge=sge, chain=chain, cq_batch=poll)
                    digests.add(row["payload_sha256"])
                    t = row["totals"]
                    self.assertEqual((t["posts"], t["accepted"], t["completions"], t["polls"]),
                                     (posts*5, wrs*5, wrs*5, polls*5))
                    self.assertEqual((t["sges"], t["payload_bytes"]), (80, 80*584))
                    self.assertEqual(self.lib.test_post_calls(), posts*7)
                    self.assertEqual(self.site.confirm_drained.call_count, 7)
                    self.site.release.assert_called_once()
                    self.site.quarantine.assert_not_called()
                    self.assertEqual(row["total_ns"]["samples"], 5)
                    self.assertGreaterEqual(row["total_ns"]["mean"], row["submit_ns"]["mean"])
        self.assertEqual(len(digests), 1)

    def test_tail_and_empty_polls(self):
        self.lib.test_skip_polls(3)
        t = self.trial(sge=6, chain=3, depth=4, segments=59, cq_batch=64, iterations=1, warmup=0)["totals"]
        self.assertEqual((t["accepted"], t["posts"], t["windows"], t["empty_polls"]), (10, 5, 3, 3))

    def test_partial_is_drained_but_not_success(self):
        self.lib.test_reject_at(2)
        with self.assertRaisesRegex(probe.ProbeError, "_accepted_2_cqes_2_unsafe_0"):
            self.trial(chain=4)
        self.site.confirm_drained.assert_called_once()
        self.site.release.assert_called_once()

    def test_unconfirmed_never_releases(self):
        for fn in (self.lib.test_lost_reply, self.lib.test_zero_completion):
            with self.subTest(fn=fn):
                self.lib.test_reset()
                fn(1)
                with self.assertRaisesRegex(probe.ProbeError, "_unsafe_1"):
                    self.trial(chain=2)
                self.site.quarantine.assert_called_once()
                self.site.release.assert_not_called()

    def test_timeout_is_quarantined(self):
        self.lib.test_skip_polls(100000000)
        with self.assertRaisesRegex(probe.ProbeError, "_unsafe_1"):
            self.trial(timeout_ms=5)
        self.site.quarantine.assert_called_once()
        self.site.release.assert_not_called()

    def test_zero_length_requires_explicit_verified_write(self):
        self.lib.test_zero_completion(1)
        t = self.trial(route="write", verified_zero_write=True)["totals"]
        self.assertEqual(t["zero_length"], t["completions"])
        with self.assertRaises(probe.ProbeError):
            self.trial(verified_zero_write=True)

    def test_reject_before_resource_creation(self):
        for change in (dict(depth=1, chain=2), dict(sge=7), dict(segment_bytes=1 << 25), dict(depth=65)):
            with self.subTest(change=change), self.assertRaises(probe.ProbeError):
                self.trial(**change)
        self.assertFalse(hasattr(self, "site"))
