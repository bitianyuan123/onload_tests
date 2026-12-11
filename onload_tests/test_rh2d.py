import hashlib
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import torch

from hisparse_onload import DrainError, PageTransfer, RowLayout, Segment
from hisparse_onload.providers import resolve_device_read_provider
from hisparse_onload.testing import NativeKVFixture, load_test_sdk
from onload_tests.two_host import benchmark, check, prepare, verify_direct_reads


class InMemoryDeviceRead:
    """The receiver sees new bytes only after the simulated consumer-stream fence."""

    def __init__(self, payload):
        self.payload = payload
        self.released = False

    def submit_gather(self, destination, spans, *, stream):
        self.stream = stream
        self.destination = destination
        self.spans = spans.copy()
        return self

    def wait_visible(self):
        copied = 0
        for src, dst, size in self.spans.tolist():
            self.destination[dst:dst + size] = torch.tensor(list(self.payload[src:src + size]))
            copied += size
        return copied

    def release(self):
        self.released = True


class OwnerProvider:
    def __init__(self, client):
        self.client = client
        self.leases = []

    def acquire_verified_device_read(self, key, size, digest):
        payload = self.client.objects[key]
        if len(payload) != size or hashlib.sha256(payload).hexdigest() != digest:
            raise ValueError("owner object failed integrity check")
        lease = InMemoryDeviceRead(payload)
        self.leases.append(lease)
        return lease


def cpu_destination(tensor, stream):
    return tensor.view(-1).view(torch.uint8), stream


class TestRH2D(unittest.TestCase):
    def setUp(self):
        self.client = NativeKVFixture()
        self.provider = OwnerProvider(self.client)
        self.store = load_test_sdk().HiSparseStore(
            self.client, 1024, rh2d_mode="auto", device_read_provider=self.provider, profile=True
        )
        self.transfer = PageTransfer(self.store, profile=True)
        self.ref = self.store.put("page", bytes(range(16)))
        self.rows = RowLayout.linear(4, 4)

    def test_sparse_layout_offset_padding_and_completion(self):
        src = RowLayout(2, 16, (Segment(0, 2, 2), Segment(8, 3, 1)))
        dst = RowLayout(2, 12, (Segment(3, 2, 2), Segment(0, 2, 1)))
        slab = torch.full((24,), 255, dtype=torch.uint8)
        view = slab[5:17]
        expected = slab.clone()
        expected[[5, 8, 9, 7, 10, 11]] = torch.tensor([11, 2, 3, 8, 0, 1], dtype=torch.uint8)
        stream = object()
        with patch("hisparse_onload.bridge._rh2d_destination", side_effect=cpu_destination):
            self.transfer.gather(self.ref, view, src, dst, [(1, 0), (0, 1), (1, 0)], stream=stream)
        self.assertTrue(torch.equal(slab, expected))
        self.assertIs(self.provider.leases[0].stream, stream)
        self.assertTrue(self.provider.leases[0].released)
        self.assertEqual(self.store.peak_window_bytes, 16)  # pre-existing write
        self.assertEqual(self.store.profile_snapshot().get("materializations", 0), 0)
        verify_direct_reads([self.transfer.stats()], pages=1, selected_bytes=6, materializations=0)

    def test_coalesce_only_consecutive_source_and_destination_bytes(self):
        dst = torch.full((24,), 255, dtype=torch.uint8)
        with patch("hisparse_onload.bridge._rh2d_destination", side_effect=cpu_destination):
            self.transfer.gather(self.ref, dst, self.rows, self.rows, [(0, 0), (1, 1), (3, 2), (3, 4)])
        self.assertEqual(self.provider.leases[0].spans.tolist(), [[0, 0, 8], [12, 8, 4], [12, 16, 4]])
        self.assertEqual(self.transfer.stats()["read_rh2d_spans"], 3)
        self.assertEqual(dst.tolist(), [*range(8), *range(12, 16), *[255] * 4, *range(12, 16), *[255] * 4])

    def test_invalid_plans_leave_destination_and_provider_untouched(self):
        view = torch.full((12,), 255, dtype=torch.uint8)
        with patch("hisparse_onload.bridge._rh2d_destination", side_effect=cpu_destination):
            for pairs in ([(0, 0), (1, 0)], [(0, 3)], [(4, 0)]):
                with self.subTest(pairs=pairs), self.assertRaises(ValueError):
                    self.transfer.gather(self.ref, view, self.rows, self.rows, pairs)
            self.transfer.gather(self.ref, view, self.rows, self.rows, [])
        self.assertFalse(self.provider.leases)
        self.assertTrue((view == 255).all())

    def test_owner_rejects_damaged_bytes_without_fallback(self):
        self.client.objects[self.ref.key] = bytes(16)
        dst = torch.full((4,), 255, dtype=torch.uint8)
        with (
            patch("hisparse_onload.bridge._rh2d_destination", side_effect=cpu_destination),
            self.assertRaisesRegex(ValueError, "integrity"),
        ):
            self.transfer.gather(self.ref, dst, self.rows, self.rows, [(0, 0)])
        self.assertTrue((dst == 255).all())
        self.assertEqual(self.store.profile_snapshot().get("materializations", 0), 0)

    def test_stock_sdk_falls_back_only_in_auto(self):
        dst = torch.zeros(4, dtype=torch.uint8)
        unavailable = load_test_sdk().HiSparseStore(self.client, 1024, rh2d_mode="auto")
        with patch("hisparse_onload.bridge._rh2d_destination", side_effect=cpu_destination):
            transfer = PageTransfer(unavailable, profile=True)
            transfer.gather(self.ref, dst, self.rows, self.rows, [(1, 0)])
            self.assertEqual(dst.tolist(), [4, 5, 6, 7])
            self.assertEqual(transfer.stats()["read_rh2d_fallback_pages"], 1)
            required = load_test_sdk().HiSparseStore(self.client, 1024, rh2d_mode="required")
            with self.assertRaises(NotImplementedError):
                PageTransfer(required).gather(self.ref, dst, self.rows, self.rows, [(0, 0)])
        self.assertEqual(required.peak_window_bytes, 0)

    def test_uncertain_submit_and_wait_quarantine_without_replay(self):
        for stage in ("submit_gather", "wait_visible"):
            lease = Mock()
            lease.submit_gather.return_value = lease
            getattr(lease, stage).side_effect = NotImplementedError("completion unknown")
            isolated = []
            with (
                self.subTest(stage=stage),
                patch("hisparse_onload.bridge._quarantined", isolated),
                patch("hisparse_onload.bridge._rh2d_destination", side_effect=cpu_destination),
                patch.object(self.provider, "acquire_verified_device_read", return_value=lease),
                patch.object(self.store, "acquire_read") as staged,
            ):
                with self.assertRaises(DrainError):
                    self.transfer.gather(self.ref, torch.zeros(4), self.rows, self.rows, [(1, 0)])
                staged.assert_not_called()
                lease.release.assert_not_called()
                self.assertTrue(isolated)

    def test_short_completed_write_is_not_replayed(self):
        lease = Mock()
        lease.submit_gather.return_value.wait_visible.return_value = 2
        with (
            patch("hisparse_onload.bridge._rh2d_destination", side_effect=cpu_destination),
            patch.object(self.provider, "acquire_verified_device_read", return_value=lease),
            patch.object(self.store, "acquire_read") as staged,
        ):
            with self.assertRaisesRegex(RuntimeError, "short"):
                self.transfer.gather(self.ref, torch.zeros(4), self.rows, self.rows, [(1, 0)])
            staged.assert_not_called()
            lease.release.assert_called_once()

    def test_destination_preflight_releases_before_optional_fallback(self):
        for error in (NotImplementedError("unsupported allocation"), PermissionError("denied")):
            lease = Mock()
            lease.prepare_destination.side_effect = error
            dst = torch.full((4,), 255, dtype=torch.uint8)
            acquire_read = self.store.acquire_read

            def staged(ref):
                lease.release.assert_called_once()
                return acquire_read(ref)

            with (
                self.subTest(error=type(error).__name__),
                patch("hisparse_onload.bridge._rh2d_destination", side_effect=cpu_destination),
                patch.object(self.provider, "acquire_verified_device_read", return_value=lease),
                patch.object(self.store, "acquire_read", side_effect=staged) as staged_read,
            ):
                if isinstance(error, NotImplementedError):
                    self.transfer.gather(self.ref, dst, self.rows, self.rows, [(1, 0)])
                    self.assertEqual(dst.tolist(), [4, 5, 6, 7])
                    staged_read.assert_called_once()
                else:
                    with self.assertRaises(PermissionError):
                        self.transfer.gather(self.ref, dst, self.rows, self.rows, [(1, 0)])
                    staged_read.assert_not_called()
                    self.assertTrue((dst == 255).all())
                lease.submit_gather.assert_not_called()
                lease.release.assert_called_once()

    def test_preflight_cleanup_failure_quarantines_allocation(self):
        lease = Mock()
        lease.prepare_destination.side_effect = NotImplementedError("unsupported allocation")
        lease.release.side_effect = OSError("unregister failed")
        dst = torch.zeros(4, dtype=torch.uint8)
        isolated = []
        with (
            patch("hisparse_onload.bridge._quarantined", isolated),
            patch("hisparse_onload.bridge._rh2d_destination", side_effect=cpu_destination),
            patch.object(self.provider, "acquire_verified_device_read", return_value=lease),
            patch.object(self.store, "acquire_read") as staged,
            self.assertRaisesRegex(RuntimeError, "lease release"),
        ):
            self.transfer.gather(self.ref, dst, self.rows, self.rows, [(1, 0)])
        lease.submit_gather.assert_not_called()
        staged.assert_not_called()
        self.assertIs(isolated[0][0], lease)
        self.assertEqual(isolated[0][1].data_ptr(), dst.data_ptr())

    def test_private_decode_and_cross_request_reuse_without_receiver_materialization(self):
        args = SimpleNamespace(
            rows=4, width=4, pages=3, device="cpu", require_rh2d=True,
            owner_id=None, consumer_id=None, verify_all_shards=False,
        )
        prepare(self.store, args, "rh2d")
        with patch("hisparse_onload.bridge._rh2d_destination", side_effect=cpu_destination):
            result = check(self.store, args, "rh2d")
        self.assertEqual(result["matched_tokens"], 12)
        self.assertEqual((result["selected_rows"], result["unique_rows"]), (4, 3))
        self.assertEqual(result["attention"], "passed")
        self.assertEqual(self.store.window_used, 0)
        self.assertTrue(all(lease.released for lease in self.provider.leases))
        self.assertEqual(self.store.profile_snapshot().get("materializations", 0), 0)

    def test_provider_factory_bound_to_selected_session(self):
        entry, owner = Mock(), Mock()
        entry.load.return_value.return_value = self.provider
        with patch("hisparse_onload.providers.entry_points", return_value=[entry]) as entries:
            self.assertIs(resolve_device_read_provider("registered", self.client, owner), self.provider)
            entries.assert_called_once_with(group="hisparse_onload.device_reads", name="registered")
            entry.load.return_value.assert_called_once_with(reader=self.client, owner=owner)
        for matches in ([], [entry, entry]):
            with patch("hisparse_onload.providers.entry_points", return_value=matches), self.assertRaises(RuntimeError):
                resolve_device_read_provider("registered", self.client, owner)

    def test_private_completion_error_survives_request_cleanup(self):
        args = SimpleNamespace(
            rows=4, width=4, pages=2, device="cpu", require_rh2d=True,
            owner_id=None, consumer_id=None, verify_all_shards=False,
        )
        prepare(self.store, args, "scope-cleanup")
        open_read = self.provider.acquire_verified_device_read
        isolated = []

        def fail_private_read(key, size, digest):
            lease = open_read(key, size, digest)
            if len(self.provider.leases) == 3:  # page 0, page 1, private tail
                lease.wait_visible = Mock(side_effect=OSError("completion was lost"))
            return lease

        with (
            patch("hisparse_onload.bridge._quarantined", isolated),
            patch("hisparse_onload.bridge._rh2d_destination", side_effect=cpu_destination),
            patch.object(self.provider, "acquire_verified_device_read", side_effect=fail_private_read),
            self.assertRaises(DrainError) as caught,
        ):
            check(self.store, args, "scope-cleanup")
        self.assertIsInstance(caught.exception.__cause__, OSError)
        self.assertEqual([lease.released for lease in self.provider.leases], [True, True, False])
        self.assertEqual(len(isolated), 1)

    def test_benchmark_reports_rows_and_excludes_warmup_from_direct_traffic(self):
        args = SimpleNamespace(
            device="cpu", source="pool", rows=4, width=4, pages=4, concurrency=1,
            require_rh2d=True, pattern="first-read", iterations=3, warmup=1,
            topk=3, pages_per_step=2, bench_workload="attention",
            owner_id=None, consumer_id=None, traffic_counter=None,
        )
        with patch("hisparse_onload.bridge._rh2d_destination", side_effect=cpu_destination):
            result = benchmark(self.store, args, "rh2d-measured")
        self.assertEqual(result["transfer_profile_measured"]["read_rh2d_pages"], 12)
        self.assertEqual(result["requested_row_bytes"], 288)
        self.assertEqual(result["referenced_page_bytes"], 768)
        self.assertEqual(result["leased_page_bytes"], 0)

    def test_acceptance_rejects_staging_or_incomplete_counters(self):
        profile = {"read_rh2d_pages": 2, "read_pages": 2, "read_selected_bytes": 16}
        for pages, size, count in ((3, 16, 0), (2, 12, 0), (2, 16, 1)):
            with self.assertRaises(AssertionError):
                verify_direct_reads([profile], pages=pages, selected_bytes=size, materializations=count)
        with self.assertRaises(AssertionError):
            verify_direct_reads([{}], pages=0, selected_bytes=0, materializations=0)


if __name__ == "__main__":
    unittest.main()
