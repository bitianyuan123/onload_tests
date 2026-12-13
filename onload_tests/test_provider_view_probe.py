import json
import unittest
from contextlib import nullcontext, redirect_stdout
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock, patch

import torch

from hisparse_onload import PageTransfer
from hisparse_onload.testing import load_test_sdk
from onload_tests import provider_view_probe as probe
from onload_tests.test_dual_mode_replay import PoolEndpoint
from onload_tests.test_rh2d import OwnerProvider, cpu_destination
from onload_tests.two_host import kv_page, verify_read_route


def cpu_snapshot(transfer, ref, run_id):
    slab = torch.empty((probe.LEFT_ROWS + probe.HOT_ROWS + probe.RIGHT_ROWS, probe.WIDTH), dtype=torch.float32)
    slab.view(torch.uint8).fill_(probe.SENTINEL)
    probe._gather(transfer, ref, slab, None, run_id)
    return slab.view(torch.uint8).bitwise_xor(probe.XOR_MASK)


class TestProviderViewProbe(unittest.TestCase):
    def session(self, mode):
        endpoint = PoolEndpoint()
        provider = OwnerProvider(endpoint)
        store = load_test_sdk().HiSparseStore(endpoint, 4096, rh2d_mode=mode, device_read_provider=provider,
                                              profile=True)
        args = SimpleNamespace(mode=mode, run_id="cpu-check", owner_id="B", consumer_id="A")
        return endpoint, provider, store, args

    def test_same_sparse_plan_and_resource_release_on_both_routes(self):
        for mode in ("staged", "required"):
            endpoint, provider, store, args = self.session(mode)
            with (self.subTest(mode=mode),
                  patch.object(probe, "_gpu_snapshot", cpu_snapshot),
                  patch("hisparse_onload.bridge._rh2d_destination", cpu_destination),
                  patch("onload_tests.two_host.verify_read_route",
                        side_effect=lambda m, d, *rest, **kw: verify_read_route(m, "cpu", *rest, **kw))):
                result = probe.check(store, args)
                self.assertEqual((result["selected_bytes"], result["distinct_source_rows"], result["subview_offset_bytes"]),
                                 (256, 3, 192))
                self.assertEqual((result["checked_guard_bytes"], result["window_bytes"], store.window_used), (320, 0, 0))
                self.assertEqual(result["materialized_bytes"], 1024 if mode == "staged" else 0)
                self.assertEqual(result["route_pages"]["rh2d"], int(mode == "required"))
                self.assertEqual(result["route_pages"]["rh2d_fallback"], 0)
                self.assertEqual(result["sampled_consumer_replica_after_read"], mode == "staged")
                self.assertEqual(len(provider.leases), int(mode == "required"))
                self.assertTrue(all(lease.released for lease in provider.leases))
                self.assertFalse(endpoint.objects)

    def test_consumes_on_requested_stream_before_first_host_wait(self):
        _, _, store, _ = self.session("staged")
        page = kv_page(1, probe.PAGE_ROWS, probe.WIDTH, 0)
        ref = store.put("stream-order", page.numpy())
        transfer = PageTransfer(store)
        ready, consumed = Mock(), Mock()
        producer, consumer = SimpleNamespace(device="cpu"), Mock(device="cpu")
        timeline = Mock()
        for name, obj in (("ready", ready), ("consumer", consumer), ("done", consumed)):
            timeline.attach_mock(obj, name)
        allocate, xor = torch.empty, torch.bitwise_xor

        def cpu_empty(*args, **kwargs):
            kwargs.pop("pin_memory", None)
            return allocate(*args, **kwargs)

        def gather(ref, view, src_layout, dst_layout, rows, *, stream, request_id):
            self.assertIs(stream, consumer)
            timeline.gather()
            transfer.gather(ref, view, src_layout, dst_layout, rows, request_id=request_id)

        def consume(*args, **kwargs):
            timeline.consume()
            return xor(*args, **kwargs)

        with (patch.object(torch.cuda, "Stream", side_effect=(producer, consumer)),
              patch.object(torch.cuda, "Event", side_effect=(ready, consumed)),
              patch.object(torch.cuda, "stream", side_effect=lambda _: nullcontext()),
              patch.object(torch.cuda, "synchronize", side_effect=AssertionError("global sync")),
              patch.object(torch.Tensor, "record_stream"), patch.object(torch, "empty", cpu_empty),
              patch.object(torch, "bitwise_xor", consume)):
            observed = probe._gpu_snapshot(SimpleNamespace(gather=gather), ref, "stream-order")
        probe._check_snapshot(observed, page)
        self.assertEqual([call[0] for call in timeline.mock_calls],
                         ["ready.record", "consumer.wait_event", "gather", "consume", "done.record", "done.synchronize"])
        ready.record.assert_called_once_with(producer)
        consumer.wait_event.assert_called_once_with(ready)
        consumed.record.assert_called_once_with(consumer)

    def test_detects_corrupt_guards_stale_selected_row_and_untouched_slot(self):
        page = kv_page(1, probe.PAGE_ROWS, probe.WIDTH, 0)
        _, _, store, _ = self.session("staged")
        ref = store.put("original", page.numpy())
        observed = cpu_snapshot(PageTransfer(store), ref, "test")
        for row, reason in ((0, "leading"), (-1, "trailing"), (probe.LEFT_ROWS, "selected"),
                            (probe.LEFT_ROWS + 1, "untouched")):
            with self.subTest(row=row), self.assertRaisesRegex(probe.ProbeFailure, reason):
                modified = observed.clone()
                modified[row, 0] ^= 1
                probe._check_snapshot(modified, page)

    def test_rejects_consumer_replica_before_submission(self):
        endpoint, _, store, args = self.session("required")
        with (patch.object(endpoint, "get_object_locations", return_value=[(1024, ["B", "A"])]),
              patch.object(probe, "_gpu_snapshot") as submit,
              self.assertRaisesRegex(probe.ProbeFailure, "absent from A")):
            probe.check(store, args)
        submit.assert_not_called()
        self.assertFalse(endpoint.objects)

    def test_no_cuda_is_blocked_before_opening_either_mode(self):
        for mode in ("staged", "required"):
            out = StringIO()
            with (self.subTest(mode=mode), redirect_stdout(out), patch.object(torch.cuda, "is_available", return_value=False),
                  patch.object(probe, "open_store") as session):
                rc = probe.main(["--config", "unused", "--mode", mode, "--owner-id", "B", "--consumer-id", "A",
                                 "--run-id", "check"])
            self.assertEqual(rc, 77)
            self.assertEqual(json.loads(out.getvalue())["status"], "BLOCKED")
            session.assert_not_called()


if __name__ == "__main__":
    unittest.main()
