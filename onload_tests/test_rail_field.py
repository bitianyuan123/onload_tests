import hashlib
import io
import json
import tempfile
import unittest
from contextlib import nullcontext, redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from hisparse_onload.multirail import MultiRailProvider
from hisparse_onload.testing import NativeKVFixture, load_test_sdk
from onload_tests import rail_field
from onload_tests.test_multirail import MemorySource, MemoryTransport


class TensorSource(MemorySource):
    def prepare_group(self, destination, *, stream, rails):
        return super().prepare_group(memoryview(destination.numpy()), stream=stream, rails=rails)


class ObjectTransport(MemoryTransport):
    def __init__(self, client):
        super().__init__()
        self.client = client

    def acquire_verified_source(self, key, size, digest):
        self.data = self.client.objects[key]
        if len(self.data) != size or hashlib.sha256(self.data).hexdigest() != digest:
            raise ValueError("bad source")
        return TensorSource(self)


class TestRailField(unittest.TestCase):
    def setUp(self):
        self.config = {"rh2d_mode": "required", "rh2d_provider": "multirail",
                       "rh2d_multirail": {"transport": "field", "rails": ["A", "B"], "queue_depth": 8}}

    def test_config_selects_only_allowed_paths_with_fixed_total_depth(self):
        scoped = rail_field.select_config(self.config, ["B"], 8)
        self.assertEqual(scoped["rh2d_multirail"]["rails"], ["B"])
        self.assertEqual(rail_field.select_config(self.config, ["A", "B"], 8)["rh2d_multirail"]["queue_depth"], 4)
        self.assertEqual(self.config["rh2d_multirail"]["rails"], ["A", "B"])
        for names, depth in ((["missing"], 8), (["A", "A"], 8), (["A", "B"], 3), (["A"], 9)):
            with self.subTest(names=names, depth=depth), self.assertRaises(ValueError):
                rail_field.select_config(self.config, names, depth)

    def test_two_paths_require_two_physical_counters(self):
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
            rail_field.main(["--target", "dram", "--rail", "A", "--rail", "B",
                             "--traffic-counter", "/one", "--run-id", "incomplete", "--config", "/unused",
                             "--owner-id", "pool", "--consumer-id", "reader"])
        self.assertEqual(error.exception.code, 2)

    def test_bulk_cpu_exercises_real_planner_and_requires_each_counter(self):
        client = NativeKVFixture()
        client.get_object_locations = lambda keys: [(len(client.objects[k]), ["owner"]) for k in keys]
        transport = ObjectTransport(client)
        provider = MultiRailProvider(transport, ["A", "B"], stripe_threshold_bytes=8,
                                     max_wr_bytes=32, max_src_sge=2, queue_depth=2, profile=True)
        store = load_test_sdk().HiSparseStore(client, 8192, rh2d_mode="required",
                                               device_read_provider=provider, profile=True)
        with tempfile.TemporaryDirectory() as tmp:
            counters = {rail: Path(tmp, rail) for rail in provider.rails}
            for path in counters.values():
                path.write_text("0")

            def count(_group, rail, _wr_id):
                path = counters[rail]
                path.write_text(str(int(path.read_text()) + 1))

            transport.post_hook = count
            args = SimpleNamespace(target="dram", message_bytes=72, iterations=3, warmup=1, concurrency=1,
                                   run_id="unit-data", owner_id="owner", consumer_id="reader",
                                   traffic_counter=list(counters.values()), min_traffic_bytes=1, counter_unit_bytes=1)
            result = rail_field.bulk_write(store, args)
        self.assertEqual(result["requested_row_bytes"], 216)
        self.assertEqual(store.window_used, 0)
        self.assertEqual(store.profile_snapshot().get("materializations", 0), 0)
        self.assertTrue(all(item["start"] > 0 for item in result["port_counters"]))
        profile = result["rail_profile_measured"]
        rail_field.check_rails(profile, ["A", "B"], 216)
        with self.assertRaisesRegex(AssertionError, "multiple source SGEs"):
            rail_field.check_rails(profile, ["A", "B"], 216, require_sge=True)
        for key in ("posted_bytes", "completed_wrs", "completed_bytes"):
            with self.subTest(key=key), self.assertRaises(AssertionError):
                rail_field.check_rails({**profile, "B": {**profile["B"], key: 0}}, ["A", "B"], 216)

    def test_isolated_view_uses_one_gather_and_exact_stripes(self):
        client = NativeKVFixture()
        client.get_object_locations = lambda keys: [(len(client.objects[k]), ["owner"]) for k in keys]
        transport = ObjectTransport(client)
        provider = MultiRailProvider(transport, ["A", "B"], stripe_threshold_bytes=8,
                                     max_wr_bytes=32, max_src_sge=2, queue_depth=2, profile=True)
        store = load_test_sdk().HiSparseStore(client, 8192, rh2d_mode="required",
                                               device_read_provider=provider, profile=True)
        args = SimpleNamespace(message_bytes=73, rail=["A", "B"], run_id="unit-one-view", owner_id="owner",
                               traffic_counter=[], min_traffic_bytes=1, counter_unit_bytes=1)
        with (patch.object(rail_field.torch.cuda, "Stream", return_value=SimpleNamespace(device="cpu")),
              patch.object(rail_field.torch.cuda, "stream", side_effect=lambda _: nullcontext()),
              patch("hisparse_onload.bridge._rh2d_destination", side_effect=lambda dst, stream: (dst, stream)),
              patch.object(transport, "acquire_verified_source", wraps=transport.acquire_verified_source) as reads):
            result = rail_field.single_gpu_view(store, args)
            reads.assert_called_once()
            proof = result["single_gpu_view"]
            self.assertEqual(proof["expected_bytes_by_rail"], {"A": 37, "B": 36})
            self.assertEqual(proof["read_rh2d_pages"], 1)
            self.assertEqual(proof["checked_guard_bytes"], 128)
            self.assertEqual((proof["window_bytes"], proof["materialized_bytes"], proof["fallback_pages"]), (0, 0, 0))
            self.assertEqual([result["rail_profile_measured"][r]["completed_bytes"] for r in args.rail], [37, 36])
            self.assertNotIn("latency_us", result)
            original = rail_field._gpu_readback

            def corrupt(*args):
                snapshot, view_id = original(*args)
                snapshot[0] = 1
                return snapshot, view_id

            with patch.object(rail_field, "_gpu_readback", side_effect=corrupt), self.assertRaisesRegex(
                AssertionError, "guard was overwritten"
            ):
                rail_field.single_gpu_view(store, args)
            with patch.object(provider, "_routes", return_value=(0,)), self.assertRaisesRegex(
                AssertionError, "incomplete WRITE accounting for B"
            ):
                rail_field.single_gpu_view(store, args)

    def test_single_gpu_view_rejects_unstriped_size_or_multi_request_accounting(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp, "config.json")
            cfg.write_text(json.dumps(self.config))
            argv = ["--target", "gpu", "--rail", "A", "--rail", "B", "--single-gpu-view", "--config", str(cfg),
                    "--owner-id", "pool", "--consumer-id", "reader", "--run-id", "test", "--endpoint-only"]
            out = io.StringIO()
            with patch.object(rail_field, "open_store") as opened, redirect_stdout(out):
                self.assertEqual(rail_field.main(argv + ["--message-bytes", "32"]), 1)
                self.assertEqual(json.loads(out.getvalue())["status"], "FAIL")
                opened.assert_not_called()
            for flag, value in (("--iterations", "2"), ("--warmup", "1"), ("--concurrency", "2")):
                with self.subTest(flag=flag), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    rail_field.main(argv + [flag, value])

    def test_endpoint_only_requires_correct_logical_counters_without_a_port_verdict(self):
        with tempfile.TemporaryDirectory() as work:
            config = Path(work, "config.json")
            config.write_text(json.dumps(self.config))
            stats = dict(posted_bytes=8, completed_bytes=8, posted_wrs=1, completed_wrs=1)
            result = {"requested_row_bytes": 16, "rail_profile_measured": {"A": stats, "B": stats}}
            out = io.StringIO()
            with (patch.object(rail_field, "entry_points", return_value=["site"]),
                  patch.object(rail_field, "open_store", return_value=Mock()),
                  patch.object(rail_field, "bulk_write", return_value=result), redirect_stdout(out)):
                code = rail_field.main(["--target", "dram", "--rail", "A", "--rail", "B",
                                        "--owner-id", "pool", "--consumer-id", "reader", "--run-id", "diagnose",
                                        "--endpoint-only", "--config", str(config)])
            self.assertEqual(code, 0)
            record = json.loads(out.getvalue())
            self.assertEqual(record["status"], "FUNCTIONAL_ONLY")
            self.assertFalse(record["physical_counters_requested"])

    def test_absent_transport_exits_blocked_before_reading_payloads(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp, "config.json")
            cfg.write_text(json.dumps(self.config))
            output = io.StringIO()
            with (patch.object(rail_field, "entry_points", return_value=[]), redirect_stdout(output),
                  patch.object(rail_field, "open_store") as opened):
                code = rail_field.main(["--target", "gpu", "--rail", "A", "--run-id", "unit-none",
                                        "--owner-id", "pool", "--consumer-id", "local",
                                        "--traffic-counter", "/unused", "--config", str(cfg)])
            self.assertEqual(code, 77)
            self.assertEqual(json.loads(output.getvalue())["status"], "BLOCKED")
            opened.assert_not_called()

    def test_field_errors_are_failures(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp, "config.json")
            cfg.write_text(json.dumps(self.config))
            argv = ["--target", "dram", "--rail", "A", "--run-id", "unit-fail", "--owner-id", "pool",
                    "--consumer-id", "local", "--traffic-counter", "/unused", "--config", str(cfg)]
            out = io.StringIO()
            with (redirect_stdout(out), patch.object(rail_field, "entry_points", return_value=["registered"]),
                  patch.object(rail_field, "open_store", side_effect=rail_field.MissingProviderEntry("owner missing"))):
                self.assertEqual(rail_field.main(argv), 77)
            self.assertEqual(json.loads(out.getvalue())["status"], "BLOCKED")
            for error in (PermissionError("denied"), ValueError("invalid source"),
                          AssertionError("wrong contents"), OSError("WR failed")):
                output = io.StringIO()
                with (self.subTest(error=error), redirect_stdout(output),
                      patch.object(rail_field, "entry_points", return_value=["transport"]),
                      patch.object(rail_field, "open_store", return_value=Mock()),
                      patch.object(rail_field, "bulk_write", side_effect=error)):
                    self.assertEqual(rail_field.main(argv), 1)
                self.assertEqual(json.loads(output.getvalue())["status"], "FAIL")


if __name__ == "__main__":
    unittest.main()
