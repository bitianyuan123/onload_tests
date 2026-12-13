import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from . import rail_probe_campaign as campaign


class TestProbeCampaign(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        cfg = root / "cfg.json"
        cfg.write_text(json.dumps(dict(rh2d_mode="required", rh2d_provider="multirail",
                                       rh2d_multirail=dict(rails=["p0", "p1"], queue_depth=4))))
        self.args = SimpleNamespace(config=cfg, out=root / "new", owner_id="B", consumer_id="A", run_id="probe1",
                                    rail=["p0", "p1"], traffic_counter=[root / "rx0", root / "rx1"],
                                    endpoint_only=False, total_depth=2, message_bytes=1 << 20,
                                    counter_unit_bytes=1, min_traffic_bytes=1)
        self.jobs = campaign.probe_plan(self.args)

    def simulate(self, *, blocked=(), failed=(), inconsistent=()):
        invoked = []
        def child(command, *, stdout, stderr):
            arg = lambda name: command[command.index("--" + name) + 1]
            name = arg("run-id").removeprefix("probe1-")
            invoked.append(name)
            rc = 77 if name in blocked else 1 if name in failed else 0
            status = ("BLOCKED" if rc == 77 else "FAIL" if rc else
                      "GPU_VIEW_VERIFIED" if arg("target") == "gpu" else "MEASURED")
            rails = [v for i, v in enumerate(command) if i and command[i-1] == "--rail"]
            json.dump(dict(run_id=arg("run-id"), status=status, target=arg("target"), rails=rails,
                           physical_counters_requested=True, iterations=1, concurrency=1, warmup=0,
                           result={"single_gpu_view": name not in inconsistent}), stdout)
            return SimpleNamespace(returncode=rc)
        with patch.object(campaign.subprocess, "run", side_effect=child):
            result = campaign.run(self.args, self.jobs)
        self.assertEqual(result, json.loads((self.args.out / "summary.json").read_bytes()))
        return result, invoked

    def test_order_isolation_and_plan_rejects_invalid_controls(self):
        self.assertFalse(self.args.out.exists())
        self.assertEqual([j["name"] for j in self.jobs],
                         ["dram-first","dram-second","dram-both","gpu-first","gpu-second","gpu-both"])
        for job in self.jobs:
            self.assertEqual("--single-gpu-view" in job["command"], job["target"] == "gpu")
        for key, value in (("traffic_counter", [Path("rx"), Path("rx")]), ("message_bytes", 4096),
                           ("rail", ["p0", "p0"]), ("total_depth", 3)):
            with self.subTest(key=key), patch.object(self.args, key, value), self.assertRaises(ValueError):
                campaign.probe_plan(self.args)

    def test_optional_host_registration_and_no_overlap_promotion(self):
        report, invoked = self.simulate(blocked=["dram-first","dram-second"])
        self.assertEqual(report["status"], "GPU_VIEW_PROBES_COMPLETE")
        self.assertEqual(report["device_payload_overlap"], "UNASSESSED")
        self.assertNotIn("dram-both", invoked)
        with self.assertRaises(FileExistsError):
            campaign.run(self.args, self.jobs)

    def test_keep_good_single_route_when_other_gpu_endpoint_missing(self):
        report, invoked = self.simulate(blocked=["gpu-second"])
        self.assertEqual(report["probes"]["gpu-first"]["status"], "VERIFIED")
        self.assertNotIn("gpu-both", invoked)
        self.assertEqual(report["status"], "BLOCKED")

    def test_stop_after_error_or_contradictory_result(self):
        for name, settings in (("dram-first", dict(failed=["dram-first"])),
                               ("gpu-first", dict(inconsistent=["gpu-first"]))):
            self.args.out = self.args.out.parent / name
            report, invoked = self.simulate(**settings)
            self.assertEqual(report["status"], "FAILED")
            self.assertEqual(invoked[-1], name)
