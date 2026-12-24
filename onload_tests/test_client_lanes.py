import ctypes as C
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from hisparse_onload import client_lanes as cl
from hisparse_onload.ops import DrainError
from hisparse_onload.pull_native import _validate_lanes
from hisparse_onload.registered_transport import BindRejected, BindUnsupported


def topology():
    devices, peers = {}, []
    for i in range(2):
        devices[f"r{i}"] = dict(device=f"udma{i}", eid_index=i + 1, eid=bytes([i + 1] * 16).hex())
        eid = bytes([21 + i] * 16)
        peers.append(dict(index=i, eid=eid, uasid=0, jetty_id=i + 3, jetty_token=41,
                          segment=cl._WIRE.pack(eid, 0, 31, 0x10000, 4096, 65, 17)))
    return dict(devices=devices, endpoints=peers, max_wr_bytes=4096, queue_depth=64, max_dst_sge=6, fill=True)


class LaneOptionsTest(unittest.TestCase):
    def test_reject_unpaired_or_mismatched_endpoints_before_open(self):
        for case in ("duplicate", "local", "wire", "reverse", "token", "depth", "sge", "callbacks"):
            with self.subTest(case=case):
                settings = topology()
                a, b = settings["endpoints"]
                if case == "duplicate":
                    settings["endpoints"][1] = dict(a, index=1)
                elif case == "local":
                    settings["devices"]["r1"]["device"] = "udma0"
                elif case == "wire":
                    b["segment"] = a["segment"]
                elif case == "reverse":
                    settings["endpoints"].reverse()
                elif case == "token":
                    b["jetty_token"] = 0
                elif case == "depth":
                    settings["queue_depth"] = True
                elif case == "sge":
                    settings["max_dst_sge"] = 7
                elif case == "callbacks":
                    settings["gpu_wait_reusable"] = Mock()
                lib = Mock()
                with self.assertRaises((BindRejected, ValueError)):
                    cl.ClientLanes(lib, **settings)
                lib.hso_urma_client_open.assert_not_called()

    def test_missing_abi_is_explicit(self):
        with self.assertRaises(BindUnsupported):
            cl.ClientLanes(object(), **topology())


_INCLUDE = os.getenv("HISPARSE_URMA_INCLUDE_DIR") or os.getenv("URMA_INCLUDE_DIR")


@unittest.skipUnless(_INCLUDE, "set HISPARSE_URMA_INCLUDE_DIR to a UMDK include directory")
class NativeRailTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        root = Path(__file__).parent
        native = root.parent / "hisparse_onload/native"
        tmp = TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        lib = Path(tmp.name) / "lanes.so"
        subprocess.run([os.getenv("CC", "cc"), "-shared", "-fPIC", "-std=gnu11", "-Wall", "-Wextra", "-Werror",
                        "-pthread", "-I", _INCLUDE, "-I", native,
                        native / "urma_client_lanes.c", root / "urma_client_lanes_fixture.c", "-o", lib], check=True)
        cls.lib = C.CDLL(str(lib))

    def setUp(self):
        self.lib.mock_configure(0, 0, 0, 0)
        self.settings = topology()

    def tearDown(self):
        self.assertEqual(self.lib.mock_live(), 0)

    def test_two_devices_with_distinct_fill_jetties_and_shared_runtime(self):
        self.settings["devices"] = dict(reversed(self.settings["devices"].items()))
        first = cl.ClientLanes(self.lib, **self.settings)
        second = cl.ClientLanes(self.lib, **dict(self.settings, fill=False))
        self.assertEqual(self.lib.mock_init(), 1)
        self.assertEqual(list(first.lanes), ["r0", "r1"])
        _validate_lanes(first.lanes, first.fill_lanes)
        self.assertIsNone(second.fill_lanes)
        endpoints = self.settings["endpoints"]
        self.assertTrue(first.matches(endpoints))
        endpoints[1]["jetty_token"] += 1
        self.assertFalse(first.matches(endpoints))
        first.confirm_drained(kind="staged", stream=None, target=object(), timeout_s=1)
        first.close()
        first.close()
        self.assertEqual(self.lib.mock_uninit(), 0)
        with self.assertRaises(DrainError):
            first.matches(endpoints)
        second.close()
        self.assertEqual(self.lib.mock_uninit(), 1)

    def test_existing_runtime_is_never_released(self):
        self.lib.mock_configure(0, 0, 1, 0)
        cl.ClientLanes(self.lib, **self.settings).close()
        cl.ClientLanes(self.lib, **dict(self.settings, init_urma=False)).close()
        self.assertEqual((self.lib.mock_init(), self.lib.mock_uninit()), (1, 0))

    def test_partial_construction_unwinds_both_devices_and_all_queues(self):
        for reject_at in range(1, 21):
            with self.subTest(step=reject_at):
                self.lib.mock_configure(reject_at, 0, 0, 0)
                with self.assertRaises(BindRejected):
                    cl.ClientLanes(self.lib, **self.settings)
                self.assertEqual(self.lib.mock_live(), 0)
                self.assertEqual(self.lib.mock_uninit(), 1)

    def test_failed_rollback_keeps_every_live_handle_without_retry(self):
        self.lib.mock_configure(7, 0, 0, 1)
        with patch.object(cl, "_quarantined", []) as held, self.assertRaises(DrainError):
            cl.ClientLanes(self.lib, **self.settings)
        self.assertEqual(len(held), 1)
        self.assertGreater(self.lib.mock_live(), 0)
        with self.assertRaises(DrainError):
            held[0].close()
        for rail in reversed(held[0]._handles):
            self.assertEqual(self.lib.hso_urma_client_close(C.byref(rail)), 0)

    def test_wrong_peer_eid_and_device_limits(self):
        self.lib.mock_configure(0, 1, 0, 0)
        with self.assertRaises(BindRejected):
            cl.ClientLanes(self.lib, **self.settings)
        self.lib.mock_configure(0, 0, 0, 0)
        with self.assertRaises(BindRejected):
            cl.ClientLanes(self.lib, **dict(self.settings, max_wr_bytes=4097))
        self.settings["devices"]["r1"]["eid"] = b"!" * 16
        with self.assertRaises(BindRejected):
            cl.ClientLanes(self.lib, **self.settings)

    def test_unresolved_gpu_or_native_shutdown_is_quarantined(self):
        for gpu in (True, False):
            with patch.object(cl, "_quarantined", []) as held:
                self.lib.mock_configure(0, 0, 0, int(not gpu))
                lanes = cl.ClientLanes(self.lib, **self.settings, gpu_wait_reusable=Mock(return_value=None),
                                       gpu_confirm_drained=Mock(return_value=False))
                if gpu:
                    with self.assertRaises(DrainError):
                        lanes.confirm_drained(kind="gpu", target=object(), stream=object(), timeout_s=1)
                with self.assertRaises(DrainError):
                    lanes.close()
                self.assertTrue(held)
                self.assertGreater(self.lib.mock_live(), 0)
                for rail in reversed(lanes._handles):
                    self.assertEqual(self.lib.hso_urma_client_close(C.byref(rail)), 0)


if __name__ == "__main__":
    unittest.main()
