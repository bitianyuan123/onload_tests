from contextlib import redirect_stdout
from hashlib import sha256
import io
import json
from pathlib import Path
import tempfile
import unittest

from .rail_overlap import main


class TestRailOverlap(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.owner = self.root / "owner.log"
        self.activity = self.root / "device.log"
        self.owner.write_text("synthetic posted WR and polled CQE events")
        self.activity.write_text("synthetic payload counter intervals")
        self.rails = ["red", "blue"]
        view = dict(source_key_id="c" * 64, destination_view_id="d" * 64, subview_offset_bytes=64, subview_bytes=8,
                    read_rh2d_pages=1, fallback_pages=0, materialized_bytes=0, window_bytes=0,
                    owner_only_before_and_after=True, consumer_kernel_checked=True, checked_guard_bytes=128,
                    guard_bytes_each=64, expected_bytes_by_rail=dict(red=4, blue=4))
        result = dict(single_gpu_view=view, message_bytes=8, requested_row_bytes=8, rail_profile_measured={},
                      port_counters=[])
        self.smoke = dict(target="gpu", status="GPU_VIEW_VERIFIED", iterations=1, warmup=0, concurrency=1,
                          run_id="r1", rails=self.rails, result=result, physical_counters_requested=True)
        hw = dict(kind="payload_active", clock_domain="both-devices", max_timestamp_error_ns=1,
                  log_sha256=sha256(self.activity.read_bytes()).hexdigest(), intervals=[])
        self.evidence = dict(schema=1, run_id="r1", group_id="group", source_key_id="c" * 64, owner_monotonic_clock="owner",
                             view=dict(kind="device_local", destination_view_id="d" * 64, offset_bytes=64, length_bytes=8),
                             owner_log_sha256=sha256(self.owner.read_bytes()).hexdigest(), rails={}, writes=[], device_trace=hw)
        for i, rail in enumerate(self.rails):
            stats = dict(start=9, end=13, unit_bytes=1)
            self.evidence["rails"][rail] = dict(owner=dict(device=f"B{i}", port="p", tx_counter=f"tx{i}", tx_sample=stats),
                                                consumer=dict(device=f"A{i}", port="p", rx_counter=f"rx{i}"))
            self.evidence["writes"].append(dict(wr_id=5+i, group_id="group", rail=rail, cqe_status="success",
                                                 dst_offset=4*i, nbytes=4, accepted_ns=i, cqe_observed_ns=10+i))
            hw["intervals"].append(dict(wr_id=5+i, rail=rail, group_id="group", clock_domain="both-devices",
                                        active_start_ns=100+i, active_end_ns=110+i))
            result["rail_profile_measured"][rail] = dict(posted_wrs=1, completed_wrs=1, posted_bytes=4, completed_bytes=4)
            result["port_counters"].append(dict(path=f"rx{i}", bytes=4, **stats))

    def run_cli(self, *extra):
        smoke, evidence = self.root / "smoke.json", self.root / "evidence.json"
        smoke.write_text(json.dumps(self.smoke))
        evidence.write_text(json.dumps(self.evidence))
        args = ["--smoke", str(smoke), "--evidence", str(evidence), "--owner-log", str(self.owner), *extra]
        if "device_trace" in self.evidence:
            args += ["--device-log", str(self.activity)]
        with redirect_stdout(io.StringIO()) as out:
            rc = main(args)
        return rc, json.loads(out.getvalue())

    def test_independent_device_intervals_confirm_overlap_adjusted_for_uncertainty(self):
        self.evidence["writes"].reverse()
        code, info = self.run_cli("--require-distinct-devices")
        self.assertEqual((code, info["status"], info["max_device_payload_overlap_lower_bound_ns"]),
                         (0, "DEVICE_PAYLOAD_OVERLAP", 7))

    def test_polled_completions_are_only_software_evidence(self):
        del self.evidence["device_trace"]
        code, info = self.run_cli()
        self.assertEqual((code, info["status"], info["max_owner_accepted_to_observed_overlap_ns"]),
                         (77, "OWNER_OUTSTANDING_OVERLAP", 9))
        self.evidence["writes"][1]["accepted_ns"] = 10
        self.assertEqual(self.run_cli()[1]["status"], "DUAL_PORT_GPU_DELIVERY")

    def test_hardware_error_bounds_and_device_identity(self):
        self.evidence["device_trace"]["max_timestamp_error_ns"] = 5
        self.assertEqual(self.run_cli()[1]["status"], "OWNER_OUTSTANDING_OVERLAP")
        self.evidence["device_trace"]["max_timestamp_error_ns"] = 0
        self.evidence["rails"]["blue"]["owner"].update(device="B0", port="q")
        self.assertEqual(self.run_cli()[0], 0)
        self.assertEqual(self.run_cli("--require-distinct-devices")[0], 77)

    def test_receipt_coverage_must_match_counters_and_owner_destination(self):
        for key, bad in (("dst_offset", 3), ("nbytes", 3), ("wr_id", 5), ("cqe_status", "error")):
            wr = self.evidence["writes"][1]
            old, wr[key] = wr[key], bad
            with self.subTest(key=key):
                self.assertEqual(self.run_cli()[0], 2)
            wr[key] = old
        self.evidence["view"]["destination_view_id"] = "a" * 64
        self.assertEqual(self.run_cli()[0], 2)

    def test_no_promotion_for_missing_counters_or_mixed_clocks(self):
        self.evidence["rails"]["blue"]["owner"].pop("tx_sample")
        self.assertEqual(self.run_cli()[0], 77)
        self.evidence["device_trace"]["intervals"][1]["clock_domain"] = "other-device"
        self.assertEqual(self.run_cli()[0], 2)

    def test_interchanged_equal_size_stripes_rejected(self):
        left, right = self.evidence["writes"]
        left["dst_offset"], right["dst_offset"] = right["dst_offset"], left["dst_offset"]
        rc, result = self.run_cli()
        self.assertEqual(rc, 2)
        self.assertIn("planned stripe", result["reason"])

    def test_source_log_digest_must_match(self):
        self.owner.write_text("changed")
        self.assertEqual(self.run_cli()[0], 2)
