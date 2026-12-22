"""Complete provider contexts over the real Lab mTLS protocol, using an in-process CPU provider."""

import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

from hisparse_onload import lab_control as control, lab_fabric as fabric
from . import test_lab_pool as pool
from .test_lab_direct import mock_endpoint, setup_mock


class BondWire(unittest.TestCase):
    def test_maximum_prepare_reply(self):
        page_count = 4096
        wire = "ff" * (fabric._WIRE.size + fabric._SEGMENT_LIMIT)
        desc = [[i, 2**48, wire] for i in range(1, page_count + 1)]
        links = [[2**64 - 1, 2**48, page_count]] * page_count
        reply = dict(segments=desc, bindings=links, pool_tails=[page_count] * page_count)
        self.assertLess(len(control.encode(reply)) + 4096, control._MAX)
        fabric.unpack_grant(wire, True)
        for bad, bonded in [(wire + "00", True), (wire, False), ("00" * 48, True), ("00" * 47, False)]:
            self.assertRaises(ValueError, fabric.unpack_grant, bad, bonded)


@unittest.skipUnless(os.getenv("HISPARSE_UMDK_INCLUDE_DIR") and shutil.which("openssl"), "UMDK headers + openssl")
class Bonding(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        root = Path(tmp.name)
        (root / "old").mkdir()
        include = os.environ["HISPARSE_UMDK_INCLUDE_DIR"]
        cls.cfg = dict(setup_mock(root, include, bonding=True), **pool.CONFIG,
                       bonding_context=True, tp_type="ctp", priority=0)
        cls.old = setup_mock(root / "old", include)

    def test_mixed_build_or_protocol_rejected(self):
        for option in (dict(priority=True), dict(priority=16), dict(tp_type="rtp"), dict(bonding_context=1)):
            self.assertRaises(ValueError, mock_endpoint, dict(self.cfg, **option))
        self.assertRaisesRegex(RuntimeError, "HISPARSE_WITH_LAB_BONDING", mock_endpoint,
                               dict(self.cfg, library=self.old["library"]))
        modern, old = mock_endpoint(self.cfg), mock_endpoint(dict(self.old, eid_index=1))
        self.addCleanup(old.close)
        self.addCleanup(modern.close)
        self.assertEqual(len(old.info), 256)
        self.assertEqual(old.bonding_stats, {})
        self.assertRaises(ValueError, modern.connect, old.info)
        self.assertRaises(ValueError, old.connect, modern.info)
        self.assertRaises(ValueError, modern.register, bytearray(128), fabric.WRITE)

    def test_enabled_library_preserves_plain_ctp(self):
        cfg = dict(self.old, tp_type="ctp")
        a = mock_endpoint(dict(cfg, library=self.cfg["library"]))
        b = mock_endpoint(dict(cfg, eid_index=1))
        self.addCleanup(b.close)
        self.addCleanup(a.close)
        a.connect(b.info)
        b.connect(a.info)
        self.assertEqual(len(a.info), 256)
        self.assertFalse(a.bonding_stats)
        for kind in (fabric.READ, fabric.WRITE):
            local = b.register(bytearray(4096), kind)
            try:
                self.assertEqual(len(local.wire), 96)
                remote = a.imported(local.wire, local.size, kind)
                remote.close()
            finally:
                local.close()

    def test_jetty_and_grant_integrity(self):
        a, b = mock_endpoint(self.cfg), mock_endpoint(dict(self.cfg, eid_index=1))
        self.addCleanup(b.close)
        self.addCleanup(a.close)
        hello = bytes.fromhex(b.info)
        self.assertEqual(len(hello), 128 + fabric._BOND_HEADER.size + 183)
        for index in (128, 132, 135):
            bad = bytearray(hello)
            bad[index] ^= 1
            self.assertRaises(ValueError, a.connect, bad.hex())
        self.assertRaises(OSError, a.connect, hello[:-1].hex())
        self.assertRaises(OSError, a.connect, a.info)
        a.connect(b.info)
        b.connect(a.info)
        with patch.object(fabric, "_SEGMENT_LIMIT", 106):
            self.assertRaises(OSError, b.register, bytearray(256 << 10), fabric.READ)
        self.assertEqual(b.live, 0)
        source = b.register(bytearray(256 << 10), fabric.READ)
        self.addCleanup(source.close)
        grant = bytes.fromhex(source.wire)
        self.assertEqual(len(grant), 48 + 107)
        self.assertRaises(ValueError, a.imported, source.wire, source.size, fabric.WRITE)
        self.assertRaises(OSError, a.imported, grant[:-1].hex(), source.size, fabric.READ)
        for index in (0, 19, 23, 31, 43):
            bad = bytearray(grant)
            bad[index] ^= 1
            self.assertRaises(OSError, a.imported, bad.hex(), source.size, fabric.READ)
        self.assertEqual(a.live, 0)
        remote = a.imported(source.wire, source.size, fabric.READ)
        remote.close()

    def pool_session(self):
        case = pool.PoolSession()
        case.cfg = self.cfg
        self.addCleanup(case.doCleanups)
        case.setUp()
        return case

    def test_pool_read_with_mtls(self):
        case = self.pool_session()
        with case.session() as session:
            session.prepare(case.pages)
            stats = session.stats()
            self.assertEqual(stats["direct_bonding_context"], 1)
            self.assertEqual(stats["direct_bonding_priority"], 0)
            self.assertEqual(stats["direct_bonding_jetty_bytes"], 183)
            self.assertEqual(stats["direct_bonding_peer_jetty_bytes"], 183)
            self.assertEqual(stats["direct_bonding_segments"], 2)
            self.assertEqual(stats["direct_bonding_segment_bytes"], 214)
            self.assertEqual(stats["direct_bonding_segment_max_bytes"], 107)
            self.assertEqual(stats["direct_source_copy_bytes"], 0)
            for _ in range(2):
                session.prepare(case.pages)
                self.assertEqual(session.transfer(case.refs, [(0, 0, 0, 2), (1, 3, 2, 1), (2, 0, 3, 2)]),
                                 bytes([1, 1, 2, 3, 3]))
                session.release_buffer()
            self.assertEqual(stats["direct_control_calls"], session.stats()["direct_control_calls"])
            self.assertEqual(stats["direct_bonding_segments"], session.stats()["direct_bonding_segments"])
        self.assertEqual(case.owner.window_used, 0)

    def test_pool_split_read_with_mtls(self):
        case = self.pool_session()
        with case.session(pool_chunk_bytes=pool.CHUNK, pool_split_bindings=True) as session:
            session.prepare(case.pages[:1])
            session.prepare(case.pages[1:2])
            binding = session.table[case.refs[1]]
            first, last = binding.parts
            self.assertNotEqual(first.region.handle.value, last.region.handle.value)
            self.assertEqual(session.transfer(case.refs[:2], [(1, first.size-5, 0, 8)]), b"\x02"*8)
            session.release_buffer()
            self.assertEqual(session.stats()["direct_pool_split_ranges"], 1)
            self.assertEqual(session.stats()["direct_bonding_segments"], 2)
        self.assertEqual(case.owner.window_used, 0)
