from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hisparse_onload.testing import load_test_sdk
from . import r9_worker_probe as probe
from .test_exact_interval_probe import _Reader
from .test_packed_interval_probe import _PackedClient


class _WorkerReader(_Reader):
    ack = True

    def __init__(self):
        super().__init__()
        self.events = []

    def supports_worker_read(self):
        return True

    def prepare_worker_intervals(self, keys):
        self.events.append(("prepare", tuple(keys)))

    def read_worker_intervals(self, requests):
        self.events.append(("read", tuple(requests)))
        buffers = super().read_intervals(requests)
        buffers.worker_read = self.ack
        return buffers

    def release_worker_intervals(self, keys):
        self.events.append(("release", tuple(keys)))

    def read_intervals(self, requests):
        raise AssertionError("ordinary packed READ")

    def get_read_only_buffers(self, keys):
        raise AssertionError("ordinary full-page Get")


def _trace(tag, index):
    keys, acquired, count, size = {1: (2, 2, 6, 86), 5: (2, 0, 2, 73728), 6: (1, 1, 1, 1)}.get(
        index, (2, 0, 6, 3456))
    return (f"date | I | private-source | pid | tid | {tag};child |  | HiSparse worker_read "
            f"keys={keys} acquired={acquired} intervals={count} bytes={size} events={count} "
            f"grant_us=0.1 alloc_us=2e-1 elapsed_us={index}\n")


class WorkerProbeTest(unittest.TestCase):
    def setUp(self):
        self.reader, self.writer = _WorkerReader(), _PackedClient()
        self.reader.objects = self.writer.objects
        self.config = dict(local=dict(host="private-read", port=1), owner=dict(host="private-write", port=2),
                           namespace="protected", durable=True, window_bytes=73728)
        clients = {"private-read": self.reader, "private-write": self.writer}
        modules = {"yr.datasystem.hisparse": load_test_sdk(),
                   "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: clients[kw["host"]])}
        for change in (patch.dict(sys.modules, modules),
                       patch.dict(os.environ, HISPARSE_SPARSE_CHUNK_BYTES="0", HISPARSE_CHUNK_INDEX_MAX_BPS="0",
                                  HISPARSE_PACKED_SINGLETONS="0", HISPARSE_INTEGRITY_MODE="strict")):
            change.start()
            self.addCleanup(change.stop)

    def tearDown(self):
        self.assertEqual(self.writer.objects, {"unrelated": b"preserve"})
        self.assertEqual(self.config["namespace"], "protected")
        self.assertTrue(self.config["durable"])

    def run_probe(self, **options):
        return probe.probe(self.config, "B", "A", **dict(dict(warmup=1, iterations=3), **options))

    def test_prepared_history_has_no_payload_before_read(self):
        with patch.dict(self.config, worker_read=dict(preauthorize=True)):
            report = self.run_probe()
        self.assertTrue(report["preauthorized"])
        self.assertEqual(self.reader.events[0][0], "prepare")
        self.assertEqual(len(self.reader.events[0][1]), 2)
        self.assertEqual(report["client_inventory"]["first_touches"], 3)

    def test_exact_full_singleton_and_retirement(self):
        report = self.run_probe()
        self.assertEqual(report["status"], "VERIFIED")
        self.assertEqual(report["placement_checks"], 5)
        self.assertEqual(report["timed_bytes"], 3 * 6 * 576)
        self.assertEqual(report["elapsed"]["steady"]["wall_ns"]["samples"], 3)
        self.assertEqual(report["client_inventory"]["confirmed"], 7)
        self.assertEqual(report["client_inventory"]["data_bytes"], 86 + 4 * 6 * 576 + 73728 + 1)
        self.assertEqual(report["client_inventory"]["live_bytes"], 0)
        self.assertEqual(report["window_used"], 0)
        events = self.reader.events
        self.assertEqual([op for op, _ in events], ["read"] * 6 + ["release", "read", "release"])
        self.assertEqual([len(v) for _, v in events], [6] * 5 + [2, 2, 1, 1])
        self.assertNotEqual(events[1][1][0][0], events[2][1][0][0])
        self.assertEqual(events[-2][1][0][1:], (36863, 1))
        self.assertEqual(events[-2][1][0][0], events[-1][1][0])

    def test_old_client_and_unsafe_configuration_are_rejected_before_publication(self):
        with patch.object(_WorkerReader, "supports_worker_read", return_value=False), self.assertRaises(probe.Unsupported):
            self.run_probe()
        for params in (dict(owner=self.config["local"]), dict(window_bytes=73727), dict(backend="plugin"),
                       dict(row_cache={}), dict(read_transport={}), dict(rh2d_provider="custom"),
                       dict(worker_read=None), dict(worker_read={"max_bytes": 0})):
            with patch.dict(self.config, params), self.assertRaises((probe.ProbeError, ValueError)):
                self.run_probe()
        for params in (dict(iterations=False), dict(warmup=-1), dict(iterations=0)):
            with self.assertRaises(probe.ProbeError):
                self.run_probe(**params)
        self.assertFalse(self.reader.events)

    def test_wrong_ack_data_placement_and_unexpected_native_calls_are_failures(self):
        for damage in ("corrupt", "replica", "calls", "missing"):
            with self.subTest(damage=damage), patch.object(self.reader, "damage", damage):
                with self.assertRaises((RuntimeError, ValueError)):
                    self.run_probe()
                self.assertEqual(self.reader.events[-1][0], "release")
                self.assertEqual(self.writer.objects, {"unrelated": b"preserve"})
        with patch.object(self.reader, "ack", False), self.assertRaisesRegex(RuntimeError, "confirmation"):
            self.run_probe()
        self.assertEqual(self.reader.events[-1][0], "release")

    def test_failed_release_never_deletes_the_payload(self):
        with patch.object(_WorkerReader, "release_worker_intervals", side_effect=RuntimeError("uncertain")), \
                patch.object(self.writer, "delete", wraps=self.writer.delete) as delete:
            with self.assertRaisesRegex(RuntimeError, "uncertain"):
                self.run_probe()
            delete.assert_not_called()
            self.assertEqual(sum(".m.data3." in key for key in self.writer.objects), 2)
        self.writer.objects = {"unrelated": b"preserve"}

    def test_worker_trace_matches_this_run_and_excludes_warmup_and_unrelated_calls(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "INFO"
            path.write_text("private-old-record\n")
            tags = []

            def mark(tag):
                tags.append(tag)
                i = len(tags)
                with path.open("a") as log:
                    log.write(_trace("private-unrelated", 1))
                    log.write(_trace(tag, i))

            module = SimpleNamespace(Context=SimpleNamespace(set_trace_id=mark))
            with patch.dict(sys.modules, {"yr.datasystem.util": module}):
                report = probe._traced_probe(path, self.config, owner_id="B", consumer_id="A",
                                              warmup=1, iterations=2)
            worker = report["worker"]
            self.assertEqual(worker["matched_calls"], 6)
            self.assertEqual(worker["acquired_keys"], 3)
            self.assertEqual(worker["steady_acquired_keys"], 0)
            self.assertEqual(worker["steady"]["elapsed_us"], dict(samples=2, mean=3.5, p50=3, p95=4, p99=4))
            self.assertNotIn("private", json.dumps(report))
            self.assertNotIn(tags[-1], json.dumps(report))

    def test_worker_log_rotation_truncation_missing_duplicate_or_inconsistent_evidence(self):
        with TemporaryDirectory() as directory, patch.object(probe, "_WAIT_SECONDS", 0):
            path = Path(directory) / "INFO"
            tags = [f"tag{i}".encode() for i in range(1, 7)]
            lines = [_trace(tag.decode(), i) for i, tag in enumerate(tags, 1)]
            anchor = b"private-old-tail\n"
            for case in ("rotate", "truncate", "missing", "duplicate", "wrong-trace", "acquire", "bytes",
                         "events", "timing", "partial", "bad-format"):
                with self.subTest(case=case):
                    path.write_bytes(anchor)
                    records = lines.copy()
                    with path.open("rb") as stream:
                        start = stream.seek(0, os.SEEK_END)
                        if case == "rotate":
                            path.rename(path.with_suffix(".old"))
                            path.write_bytes(anchor)
                        elif case == "truncate":
                            path.write_bytes(b"X" * len(anchor))
                        elif case == "missing":
                            records.pop()
                        elif case == "duplicate":
                            records.append(records[-1])
                        elif case == "partial":
                            records[-1] = records[-1].rstrip()
                        else:
                            changes = {"wrong-trace": ("tag3", "other"), "acquire": ("acquired=0", "acquired=1"),
                                       "bytes": ("bytes=3456", "bytes=1"), "events": ("events=6", "events=0"),
                                       "timing": ("grant_us=0.1", "grant_us=inf"), "bad-format": ("keys=", "oops=")}
                            records[2] = records[2].replace(*changes[case])
                        with path.open("a") as out:
                            out.writelines(records)
                        with self.assertRaises(probe.ProbeError):
                            probe._worker_evidence(path, stream, start, anchor, tags, dict(warmup=1, iterations=2))

    def test_cli_exposes_no_keys_endpoints_or_exceptions_and_never_overwrites(self):
        with TemporaryDirectory() as directory:
            config, output = Path(directory) / "input.json", Path(directory) / "report.json"
            config.write_text(json.dumps(self.config))
            args = ["--config", str(config), "--owner-id", "B", "--consumer-id", "A", "--iterations", "1"]
            for method, result, code in (("supports_worker_read", False, 77),
                                         ("read_worker_intervals", RuntimeError("private-error"), 1)):
                out = StringIO()
                option = dict(side_effect=result) if isinstance(result, Exception) else dict(return_value=result)
                with patch.object(_WorkerReader, method, **option), redirect_stdout(out):
                    self.assertEqual(probe.main(args), code)
                self.assertNotIn("private", out.getvalue())
            args += ["--output", str(output)]
            self.assertEqual(probe.main(args), 0)
            report = output.read_text()
            self.assertEqual(json.loads(report)["status"], "VERIFIED")
            for token in ("private", "protected", "hs1."):
                self.assertNotIn(token, report)
            with patch("sys.stderr", StringIO()), self.assertRaises(SystemExit):
                probe.main(args)
            self.assertEqual(output.read_text(), report)


if __name__ == "__main__":
    unittest.main()
