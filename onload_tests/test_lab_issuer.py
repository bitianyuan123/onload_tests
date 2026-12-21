"""Exercise the real pthread and its release/acquire protocol without a GPU."""
import ctypes as ct
import time
import unittest

import numpy as np

from hisparse_onload import ops
from hisparse_onload.lab_issuer_io import _lib
from hisparse_onload.lab_miss_queue import _functions
from hisparse_onload.lab_native_issuer import _Config


@unittest.skipUnless(hasattr(ops._native(), "hisparse_lab_issuer_start"), "native issuer unavailable")
class ThreadTest(unittest.TestCase):
    def setUp(self):
        self.lib = lib = _lib()
        _functions()
        ptr = ct.c_void_p
        lib.hisparse_lab_issuer_start.argtypes = [ct.POINTER(_Config), ct.POINTER(ptr), ptr]
        lib.hisparse_lab_issuer_stop.argtypes = [ptr, ptr]
        lib.hisparse_lab_issuer_result.argtypes = [ptr, ct.c_uint32, ptr]
        lib.hisparse_lab_io_completed.argtypes = [ptr]
        self.random = np.random.default_rng(574)
        self.pages = self.random.integers(256, size=(64, 37440), dtype=np.uint8)
        self.leases = (ptr * 64)(*(p.ctypes.data for p in self.pages))
        self.scratch = 512 * 584
        self.slab = np.full(self.scratch + 2*37440, 77, np.uint8)
        self.cache = self.slab[self.scratch:]
        self.io = lib.hisparse_lab_io_create(self.leases, self.slab.ctypes.data, self.scratch, None, None)
        self.assertTrue(self.io)
        self.addCleanup(lib.hisparse_lab_io_destroy, self.io)
        raw = np.zeros(4160 + 32, np.uint32)
        start = (-raw.ctypes.data % 128)//4
        self.mail = raw[start:start+4160]
        self.addr = self.mail.ctypes.data
        self.cfg = _Config(self.io, self.addr, self.slab.ctypes.data, self.scratch, 128,
                           3_000_000_000, 256, 5000, 1, -1)
        self.handle = ptr()
        self.report = (ct.c_uint64 * 6)()
        self.batch = (ct.c_uint64 * 10)()

    def launch(self):
        tid = ct.c_uint64()
        self.assertEqual(self.lib.hisparse_lab_issuer_start(ct.byref(self.cfg), ct.byref(self.handle),
                                                            ct.byref(tid)), 0)
        self.assertGreater(tid.value, 0)
        self.addCleanup(self.stop)

    def stop(self):
        if self.handle:
            self.assertEqual(self.lib.hisparse_lab_issuer_stop(self.handle, self.report), 0)
            self.handle = ct.c_void_p()

    def post(self, seq, pairs):
        self.mail[1] = len(pairs)
        self.mail[64:64+2*len(pairs)].reshape(-1, 2)[:] = pairs
        self.lib.hisparse_lab_store(self.addr, seq)

    def wait(self, condition):
        deadline = time.monotonic() + 3
        while not condition():
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.0001)

    def test_credit_after_read_before_refill(self):
        self.launch()
        expected = self.cache.copy()
        for seq, n in enumerate((1, 128, 512, 19, 65, 431), start=1):
            src = self.random.choice(4096, n, replace=False).tolist()
            dst = self.random.choice(512, n, replace=False).tolist()
            slots = self.random.permutation(128)[:n].tolist() + [0xffffffff]*max(n-128, 0)
            self.post(seq, [((p << 16) | d, slot) for p, d, slot in zip(src, dst, slots)])
            self.wait(lambda: self.lib.hisparse_lab_io_completed(self.io) == seq)
            np.testing.assert_array_equal(self.cache, expected)
            self.assertEqual(self.lib.hisparse_lab_issuer_result(self.handle, seq-1, self.batch), 0)
            self.lib.hisparse_lab_store(self.addr+8, seq)
            self.wait(lambda: self.lib.hisparse_lab_load(self.addr+128) == seq)
            self.assertEqual(self.lib.hisparse_lab_issuer_result(self.handle, seq-1, self.batch), 1)
            self.assertEqual(self.batch[:2], [seq, n])
            self.assertEqual(sorted(self.batch[2:7]), self.batch[2:7])
            self.assertEqual(self.batch[8], len({s // 64 for s in src}))
            self.assertLessEqual(self.batch[9], 2*n)
            by_dst = {}
            for p, d, slot in zip(src, dst, slots):
                for off, size in ((0, 576), (36864, 8)):
                    pos = off + p%64*size
                    data = self.pages[p//64, pos:pos+size]
                    if slot < 128:
                        start = slot//64*37440 + off + slot%64*size
                        expected[start:start+size] = data
                    by_dst[d//64*37440 + off + d%64*size] = data.tobytes()
            end = 0
            for off, d, size in self.mail[1088:1088+6*n].reshape(-1, 3).tolist():
                self.assertEqual(off, end)
                self.assertEqual(self.slab[off:off+size].tobytes(), by_dst.pop(d))
                end += size
            self.assertEqual((end, by_dst), (584*n, {}))
            np.testing.assert_array_equal(self.cache, expected)
        self.stop()
        self.assertEqual(self.report[3:], [6, 0, 0])

    def test_expired_credit_never_writes_cache(self):
        self.cfg.timeout = 1_000_000
        self.launch()
        self.post(1, [(0, 0)])
        self.wait(lambda: self.lib.hisparse_lab_load(self.addr+128) == 1)
        self.stop()
        self.assertTrue(np.all(self.cache == 77))
        self.assertEqual((self.mail[33], self.report[5]), (1, 3))

    def test_invalid_tickets_fail_before_read(self):
        for bad in ((0, 1), (65536, 1), (65537, 0), (65537, 128), (4096 << 16, 1), (512, 1)):
            with self.subTest(bad=bad):
                self.mail.fill(0)
                self.launch()
                self.post(1, [(0, 0), bad])
                self.wait(lambda: self.lib.hisparse_lab_load(self.addr+128) == 1)
                self.stop()
                self.assertEqual(self.mail[33], 1)
                self.assertEqual(self.lib.hisparse_lab_io_completed(self.io), 0)
                self.assertTrue(np.all(self.slab == 77))

class DeploymentTest(unittest.TestCase):
    def test_receipt_formats_and_variant_isolation(self):
        from types import SimpleNamespace
        from . import lab_campaign as campaign

        names = ["pool-read-overlap-base-receipt", "local-v8", "read-issuer", "pool-read-overlap-async-receipt"]
        a = SimpleNamespace(cases=names, fixture=False, policy="exact", ablate=None, sequence="decode")
        variants = campaign._variants(a)
        self.assertTrue(set(names) <= campaign.cases().keys())
        first = variants[names[0]][1]
        self.assertEqual([first[k] for k in ("HISPARSE_LAB_QUEUE_NATIVE", "HISPARSE_LAB_QUEUE_EARLY",
                                           "HISPARSE_PRIVATE_DATA_RECEIPT", "HISPARSE_LAB_WRITE_BASE_BYTES")],
                         ["1", "1", "1", "37440"])
        self.assertNotIn("HISPARSE_PRIVATE_DATA_RECEIPT", variants["local-v8"][1])
        self.assertEqual(variants["read-issuer"][1]["HISPARSE_LAB_QUEUE_EARLY"], "0")
        self.assertNotIn("HISPARSE_LAB_WRITE_BASE_BYTES", variants[names[-1]][1])
        self.assertNotIn("HISPARSE_PRIVATE_DATA_RECEIPT", campaign.child_env(first))

    def test_data_receipt_audits_absent_third_key(self):
        from types import SimpleNamespace
        from . import lab_staged as lab

        sizes = [37440, 320, 0]*2
        client = SimpleNamespace(query_object_sizes=lambda keys: sizes)
        reader = lab.Reader.__new__(lab.Reader)
        reader.store = SimpleNamespace(_reader=client, _writer=client)
        reader.a = SimpleNamespace(verify_reclaim=True)
        reader.reclaim_keys = list(range(6))
        reader.source = SimpleNamespace(pages={}, retired=[])
        reader.data_receipt = True
        reader.check_live_keys()
        sizes[2] = 1
        with self.assertRaises(lab.ProbeError):
            reader.check_live_keys()
        sizes[:] = [0]*6
        self.assertEqual(reader.verify_reclaimed()["keys"], 4)
        sizes[5] = 1
        with self.assertRaises(lab.ProbeError):
            reader.verify_reclaimed()
