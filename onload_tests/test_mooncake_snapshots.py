"""Check metadata coverage and race boundaries without requiring a device."""

from concurrent.futures import Future, ThreadPoolExecutor
from hashlib import sha256
import os
from pathlib import Path
import sys
from threading import Event
from types import SimpleNamespace
from unittest import skipUnless
from unittest.mock import Mock, patch

import numpy as np

from hisparse_onload import MissingRows, PageSchema, PageTransfer, ReadPolicy, RowLayout, ShardLayout, admit_prefix
from hisparse_onload.mooncake_transport import MooncakeDeviceProvider, MooncakeHostProvider
from .mooncake_snapshot_probe import probe
from .test_mooncake import MooncakeFixture


_MASTER = os.getenv("MOONCAKE_TEST_MASTER")
if _MASTER:
    import mooncake as _real_mooncake


class TestMooncakeSnapshots(MooncakeFixture):
    def test_bounded_admission_and_changing_working_set(self):
        store = self.open(snapshot_keys=4, snapshot_cover_factor=2)
        schema = PageSchema(sha256(b"r8").hexdigest(), 0, 1, 0, 1,
                            (ShardLayout("kv", "u8", (576,), RowLayout.linear(16, 576)),))
        tx = PageTransfer(store, profile=True, read_policy=ReadPolicy("sparse"))
        prefixes = ["a", "b", "c", "d"]
        for i, key in enumerate(prefixes):
            ref = store.put("op-" + key, bytes([i + 1]) * (576 * 16))
            store.publish_manifest(schema.page_key(key), {"kv": ref}, op_id="pub-" + key)
        with admit_prefix(tx, schema, schema, prefixes, device="cpu", warm_ranges=True) as session:
            self.assertEqual(session.prepared_keys, 4)
            self.assertFalse(self.native.calls)
            for left, right in ((3, 0), (1, 2), (2, 3)):
                dst = bytearray([21]) * (576 * 16)
                session.gather([MissingRows(left, "kv", [(0, 3)]), MissingRows(right, "kv", [(2, 8)])],
                               {"kv": dst})
                self.assertEqual((dst[3 * 576], dst[8 * 576], dst[4 * 576]), (left+1, right+1, 21))
            self.assertEqual(len(self.native.prepared), 1)
            self.assertEqual(store.profile_snapshot()["mooncake_snapshot_subset_hits"], 3)
            session.gather([MissingRows(0, "kv", [(0, 3)])], {"kv": dst})
            self.assertEqual(len(self.native.prepared), 2)
            self.assertEqual(store.profile_snapshot()["mooncake_snapshot_keys"], 1)
        store.close()

    def test_exact_default_no_cross_tenant_warm_and_budget(self):
        store = self.open(snapshot_keys=2)
        a, b, c = store.put_batch([("op-" + k, k.encode() * 1152) for k in "abc"])
        self.assertEqual(store.prepare_read_ranges([a, b, c]), 0)
        self.assertFalse(self.native.prepared)
        self.assertEqual(store.prepare_read_ranges([b, a, b]), 2)
        with store.acquire_sparse_reads([(a, [(0, 1)])])[0][0] as lease:
            self.assertEqual(lease.view, b"a" * 576)
        self.assertEqual(len(self.native.prepared), 2)
        with self.assertRaises(ValueError):
            store.prepare_read_ranges([self.sdk.HiSparseStore(store._reader, 65536, namespace="other").put("d", b"v")])
        for opts in (dict(snapshot_cover_factor=2), dict(snapshot_keys=3, snapshot_cover_factor=True),
                     dict(snapshot_keys=5, snapshot_cover_factor=0)):
            with self.assertRaises(ValueError):
                self.open(**opts)
        store.close()

    def test_invalidation_overlapping_groups_and_lru(self):
        client = self.open(snapshot_keys=8, snapshot_cover_factor=3)._reader
        self.native.objects.update({k: k.encode() for k in "abcdefgh"})
        for keys in ("abc", "bcd", "ef"):
            client.read_intervals([(k, 0, 1) for k in keys])
        client.delete(["b", "c"])
        self.assertEqual(client.stats()["mooncake_snapshot_invalidations"], 2)
        self.assertEqual(client.stats()["mooncake_snapshot_keys"], 2)
        for k in "ea":
            self.assertEqual(client.read_intervals([(k, 0, 1)])[0].immutable_data(), k.encode())
        self.assertEqual(self.native.prepared[-1], ("a",))
        self.assertEqual(len(self.native.prepared), 4)
        client.close()

    def test_concurrent_preparation_deduplicates_and_protects_sources(self):
        client = self.open(snapshot_keys=2)._reader
        self.native.objects.update(a=b"A", b=b"B", c=b"C")
        entered, release, joined = Event(), Event(), Event()

        class Waitable(Future):
            def result(self, *args, **kwargs):
                joined.set()
                return super().result(*args, **kwargs)

        def prepare(keys):
            entered.set()
            self.assertTrue(release.wait(5))
            return tuple(keys)

        self.native.prepare_get_into_ranges_snapshot = Mock(side_effect=prepare)
        with patch("hisparse_onload.mooncake_snapshots.Future", Waitable), ThreadPoolExecutor(2) as pool:
            first = pool.submit(client.read_intervals, [("a", 0, 1), ("b", 0, 1)])
            try:
                self.assertTrue(entered.wait(5))
                second = pool.submit(client.read_intervals, [("b", 0, 1), ("a", 0, 1)])
                self.assertTrue(joined.wait(5))
                with self.assertRaises(BufferError):
                    client.delete(["a"])
                self.assertEqual(client.read_intervals([("c", 0, 1)])[0].immutable_data(), b"C")
                client.delete(["c"])
                self.assertEqual(client.stats()["mooncake_snapshot_pending_keys"], 2)
            finally:
                release.set()
            for future, expected in ((first, b"AB"), (second, b"BA")):
                self.assertEqual(b"".join(r.immutable_data() for r in future.result()), expected)
        self.native.prepare_get_into_ranges_snapshot.assert_called_once_with(["a", "b"])
        self.assertEqual(client.stats()["mooncake_snapshot_joins"], 1)
        self.assertEqual(client.stats()["mooncake_snapshot_busy_bypass"], 1)
        self.assertFalse(client.stats()["mooncake_snapshot_pending_keys"])
        client.close()

    def test_failed_prepare_releases_budget_without_quarantining_unsubmitted_data(self):
        client = self.open(snapshot_keys=1)._reader
        self.native.objects.update(a=b"A")
        self.native.prepare_get_into_ranges_snapshot = Mock(side_effect=[TimeoutError, None, ("a",)])
        for error in (TimeoutError, RuntimeError):
            with self.assertRaises(error):
                client.read_intervals([("a", 0, 1)])
            self.assertFalse(client.stats()["mooncake_snapshot_pending_keys"])
            self.assertFalse(self.native.calls)
        self.assertEqual(client.read_intervals([("a", 0, 1)])[0].immutable_data(), b"A")
        client.close()

    def test_direct_device_lease_prevents_delete_until_release(self):
        client = self.open()._reader
        native_lease = SimpleNamespace(release=Mock())
        provider = MooncakeDeviceProvider(client, SimpleNamespace(acquire_verified_device_read=lambda *a: native_lease))
        lease = provider.acquire_verified_device_read("held", 10, "digest")
        with self.assertRaises(BufferError):
            client.delete(["held"])
        client.delete(["unrelated"])
        lease.release()
        lease.release()
        native_lease.release.assert_called_once()
        client.delete(["held"])
        client.close()

    def test_registered_host_overlap_and_unregistration_blocked_until_fill_completes(self):
        client = self.open()._reader
        data = np.zeros(64, dtype=np.uint8)
        slab = SimpleNamespace(data_ptr=lambda: data.ctypes.data)
        entered, release = Event(), Event()
        raw = self.native.get_into_ranges

        def get(*args):
            if args[1] == [["a"]]:
                entered.set()
                self.assertTrue(release.wait(5))
            return raw(*args)

        self.native.objects.update(a=b"AAA", b=b"BBB")
        self.native.get_into_ranges = get
        with patch("hisparse_onload.mooncake_transport.pinned_bytes", return_value=len(data)):
            reg = MooncakeHostProvider(client).register_host_cache(slab)
        with ThreadPoolExecutor(1) as pool:
            task = pool.submit(reg.fill, "a", 3, "", 0)
            try:
                self.assertTrue(entered.wait(5))
                with self.assertRaises(BufferError):
                    reg.close()
                with self.assertRaises(BufferError):
                    reg.fill("b", 3, "", 2)
                with self.assertRaises(BufferError):
                    client.delete(["a"])
                self.assertEqual(reg.fill("b", 3, "", 3), 3)
                self.native.unregister_buffer.assert_not_called()
            finally:
                release.set()
            self.assertEqual(task.result(), 3)
        self.assertEqual(bytes(data[:6]), b"AAABBB")
        reg.close()
        client.close()

    @skipUnless(_MASTER, "set MOONCAKE_TEST_MASTER for two real CPU clients")
    def test_real_native_subset_reads_across_lease_refresh(self):
        with patch.dict(sys.modules, mooncake=_real_mooncake):
            report = probe(Path(_MASTER), steps=16, warmup=2, rounds=1)
        uncached, exact, cover = report["reports"]
        self.assertEqual(cover["output_sha256"], uncached["output_sha256"])
        self.assertEqual(exact["with_warmup"]["mooncake_snapshot_prepares"], 18)
        self.assertEqual(cover["with_warmup"]["mooncake_snapshot_prepares"], 1)
        self.assertEqual(cover["with_warmup"]["mooncake_snapshot_subset_hits"], 18)
