"""Source mapping lifetime, UMDK read-only permissions and registration diagnostics."""

import ctypes as C
from dataclasses import dataclass
import errno
import mmap
import os
from pathlib import Path
import shutil
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
import weakref

from hisparse_onload import DrainError
from hisparse_onload import lab_fabric as fabric
from hisparse_onload.lab_direct import Binding
from .test_lab_direct import mock_endpoint, setup_mock


@dataclass(frozen=True)
class Guard:
    base: int
    size: int


class PoolLifetime(unittest.TestCase):
    def setUp(self):
        self.endpoint = object.__new__(fabric.Endpoint)
        self.endpoint.ctx = C.c_void_p(1)
        self.endpoint.bonding_context = False
        self.endpoint._regions = {}
        self.endpoint.lib = SimpleNamespace(hso_lab_register=Mock(return_value=-errno.EPERM),
                                            hso_lab_release_segment=Mock(return_value=-errno.EBUSY))

    def test_exact_mapping_and_errno(self):
        page = mmap.PAGESIZE
        guard = Guard(page, 2 * page)
        for base, size in ((0, page), (True, page), (page, -page), (page + 1, page), (page, page + 1),
                           (page, page), (page * 2, page), (2**64 - page, page)):
            self.assertRaises(ValueError, self.endpoint.register_pool, base, size, guard)
        self.assertRaises(ValueError, self.endpoint.register_pool, page, 2 * page, None)
        self.endpoint.lib.hso_lab_register.assert_not_called()
        with self.assertRaises(OSError) as cm:
            self.endpoint.register_pool(guard.base, guard.size, guard)
        self.assertEqual(cm.exception.errno, errno.EPERM)
        self.assertEqual(self.endpoint.live, 0)
        self.endpoint.lib.hso_lab_release_segment.assert_not_called()

    def test_pool_slice_checks_bounds_before_registration(self):
        page = mmap.PAGESIZE
        guard = Guard(2 * page, 3 * page - 11)
        register = self.endpoint.register_pool_slice
        for base, size in ((page, page), (2 * page + 1, page - 1), (3 * page, page - 1),
                           (4 * page, page), (5 * page, page), (2 * page, 0), (2 * page, True)):
            self.assertRaises(ValueError, register, base, size, guard)
        for bad in (None, Guard(page + 1, 2 * page), Guard(2 * page, 1 << 64), Guard(True, page)):
            self.assertRaises(ValueError, register, 2 * page, page, bad)
        self.assertRaises(ValueError, self.endpoint.register_pool, 3 * page, page, guard)
        self.endpoint.lib.hso_lab_register.assert_not_called()
        for base, size in ((3 * page, page), (4 * page, page - 11)):
            with self.assertRaises(OSError):
                register(base, size, guard)
            args = self.endpoint.lib.hso_lab_register.call_args.args
            self.assertEqual((args[1], args[2], args[4]), (base, size, fabric.READ))

    def test_dedicated_pool_does_not_round_the_last_partial_page(self):
        size = 172074010
        guard = Guard(mmap.PAGESIZE, size)
        rounded = (size + mmap.PAGESIZE - 1) // mmap.PAGESIZE * mmap.PAGESIZE
        self.assertRaises(ValueError, self.endpoint.register_pool, guard.base, rounded, guard)
        self.endpoint.lib.hso_lab_register.assert_not_called()
        with self.assertRaises(OSError):
            self.endpoint.register_pool(guard.base, size, guard)
        self.assertEqual(self.endpoint.lib.hso_lab_register.call_args.args[2], size)

    def test_registration_rejected_with_unconfirmed_revoke(self):
        def mismatch(*args):
            args[-1]._obj.value = 9
            return -errno.EPROTO

        self.endpoint.lib.hso_lab_register = mismatch
        with patch.object(fabric, "_quarantined", []) as isolated:
            guard = Guard(mmap.PAGESIZE, mmap.PAGESIZE)
            with self.assertRaises(DrainError) as cm:
                self.endpoint.register_pool(guard.base, guard.size, guard)
            self.assertEqual(cm.exception.__cause__.errno, errno.EBUSY)
            region, = isolated
            self.assertIs(region.backing, guard)
            self.assertEqual(self.endpoint.live, 1)
            self.assertRaises(DrainError, region.close)
            self.endpoint.lib.hso_lab_release_segment.assert_called_once()

    def test_interrupted_registration_preserves_mapping(self):
        self.endpoint.lib.hso_lab_register.side_effect = InterruptedError()
        with patch.object(fabric, "_quarantined", []) as isolated:
            guard = Guard(mmap.PAGESIZE, mmap.PAGESIZE)
            self.assertRaises(DrainError, self.endpoint.register_pool, guard.base, guard.size, guard)
            region, = isolated
            self.assertIs(region.backing, guard)
            self.assertRaises(DrainError, region.close)


@unittest.skipUnless(os.getenv("HISPARSE_UMDK_INCLUDE_DIR") and shutil.which("openssl"), "UMDK headers + openssl")
class PoolProvider(unittest.TestCase):
    def test_pool_read_aliases_original_mapping(self):
        size = mmap.PAGESIZE * 2 - 29
        with tempfile.TemporaryDirectory() as tmp, mmap.mmap(-1, size) as source:
            cfg = setup_mock(Path(tmp), os.environ["HISPARSE_UMDK_INCLUDE_DIR"])
            a, b = mock_endpoint(cfg), mock_endpoint(dict(cfg, eid_index=1))
            a.connect(b.info)
            b.connect(a.info)
            base = C.addressof(C.c_byte.from_buffer(source))
            guard = Guard(base, size)
            ref = weakref.ref(guard)
            region = b.register_pool(base, size, guard)
            self.assertEqual(fabric._WIRE.unpack(bytes.fromhex(region.wire))[3:5], (base, size))
            tail = b.register_pool_slice(base + mmap.PAGESIZE, size - mmap.PAGESIZE, guard)
            self.assertEqual(fabric._WIRE.unpack(bytes.fromhex(tail.wire))[3:5],
                             (base + mmap.PAGESIZE, size - mmap.PAGESIZE))
            tail.close()
            del guard
            self.assertIsNotNone(ref())
            self.assertRaises(ValueError, a.imported, region.wire, size-1, fabric.READ)
            with self.assertRaises(OSError) as cm:
                a.imported(region.wire, size, fabric.WRITE)
            self.assertEqual(cm.exception.errno, errno.EACCES)
            imported = a.imported(region.wire, size, fabric.READ)
            result = bytearray(8)
            local = a.register(result, fabric.LOCAL)
            for data in (b"abcdefgh", b"ijklmnop"):
                source[-8:] = data
                stats = a.transfer(True, [Binding(1, imported, size-16, 16)], local, [(0, 8, 0, 8)])
                self.assertEqual(stats["bytes"], 8)
                self.assertEqual(result, data)
            with self.assertRaises(OSError):
                a.transfer(True, [Binding(1, imported, size-8, 16)], local, [(0, 8, 0, 8)])
            local.close()
            imported.close()
            region.close()
            self.assertIsNone(ref())
            self.assertIsNone(region.wire)
            a.close()
            b.close()
