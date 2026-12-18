from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hisparse_onload.testing import Buffer, NativeKVFixture, load_test_sdk
from . import worker_metadata_probe as probe


class _Intervals(list):
    pass


class _Client(NativeKVFixture):
    def __init__(self):
        super().__init__()
        self.objects["unrelated"] = b"preserve"
        self.pages = set()
        self.exact = 0

    def init(self):
        pass

    def get_object_locations(self, keys):
        return [(len(self.objects[key]), ["B", "A"] if key in self.pages else ["B"]) for key in keys]

    def supports_read_intervals(self):
        return True

    def read_intervals(self, items):
        self.exact += len(items)
        result = _Intervals(Buffer(self.objects[k][s:s+n]) for k, s, n in items)
        result.native_calls = len(items)
        return result

    def get_read_only_buffers(self, keys):
        self.pages.update(keys)
        return super().get_read_only_buffers(keys)


class WorkerMetadataProbeTest(unittest.TestCase):
    def setUp(self):
        self.client = _Client()
        self.config = dict(local=dict(host="read", port=1), owner=dict(host="write", port=2),
                           window_bytes=262144, namespace="existing", durable=True, rh2d_mode="required")
        self.traces = []
        mocks = {
            "yr.datasystem.hisparse": load_test_sdk(),
            "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: self.client),
            "yr.datasystem.util": SimpleNamespace(Context=SimpleNamespace(set_trace_id=self.traces.append)),
        }
        change = patch.dict(sys.modules, mocks)
        change.start()
        self.addCleanup(change.stop)

    def tearDown(self):
        self.assertEqual(self.client.objects, {"unrelated": b"preserve"})

    def test_operational_counts_and_cleanup(self):
        out = probe.probe(self.config, "B", "A")
        self.assertEqual(out["native_gets"], dict(intervals=5, disjoint=3, first_page=1, repeat_page=4,
                                                 interval_after_page=3))
        self.assertEqual(sum(out["native_gets"].values()), 16)
        self.assertEqual(self.client.exact, 13)
        self.assertEqual(set(self.traces), set(probe._tags(out["run_id"]).values()))
        self.assertEqual(out["consumer_replicas_final"], 1)
        self.assertEqual(self.config["namespace"], "existing")
        self.assertEqual(out["page_bytes"], 9216)
        self.assertNotIn("query_meta_events", json.dumps(out))

    def test_failure_closes_only_private_request(self):
        with patch.object(self.client, "read_intervals", side_effect=RuntimeError("private address")):
            with self.assertRaises(RuntimeError):
                probe.probe(self.config, "B", "A")

    def test_missing_binding_or_wrong_worker(self):
        self.client.supports_read_intervals = lambda: False
        with self.assertRaises(probe.Unsupported):
            probe.probe(self.config, "B", "A")
        with self.assertRaises(probe.ProbeError):
            probe.probe(self.config, "B", "B")


class MetadataEvidenceTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.run_id = "a" * 32
        self.access, self.a, self.b = [self.root / name for name in ("access", "a", "b")]
        self.consumer = dict(a_access=[self.access], a_info=[self.a])
        self.owner = dict(b_info=[self.b])
        self.tags = probe._tags(self.run_id)
        events, query, pulls = [], [], []
        for name, tag in self.tags.items():
            for i in range(3 if name == "three_disjoint" else 1):
                prefix = f"2026 | I | source |   | tid | {tag};child{i} |  | "
                events.append(prefix + "0 | DS_POSIX_GET | 15 | 9216 | private-object\n")
                if name in probe._COLD:
                    query.append(prefix + "Query metadata from master: private-address, object_count: 1, request id: x\n")
                    if name != "page_cold":
                        query.append(prefix + "Remote get request:[private-request] object:[private-object]\n")
                        pulls.append(prefix + f"Processing pull object[private-object] offset[{i*576}] size[576]\n")
                    else:
                        pulls.append(prefix + "Processing pull obj[private-object] offset[0] size[0], cost: 0.1ms\n")
        self.access.write_text("".join(events))
        self.a.write_text("".join(query))
        self.b.write_text("".join(pulls))

    def test_split_and_combined_aggregate_only(self):
        a = probe.scan(self.run_id, **self.consumer)
        b = probe.scan(self.run_id, **self.owner)
        self.assertEqual(a["consumer_cold_trace_sha256"], b["owner_cold_trace_sha256"])
        self.assertNotIn("pull_events", a["phases"]["intervals"])
        self.assertNotIn("query_meta_events", b["phases"]["intervals"])
        both = probe.scan(self.run_id, **self.consumer, **self.owner)
        self.assertEqual(both["status"], "OBSERVED")
        self.assertEqual([s["query_meta_events"] for s in both["phases"].values()], [5, 3, 1, 0, 0])
        self.assertEqual(both["phases"]["disjoint"]["explicit_pull_bytes"], 1728)
        self.assertIsNone(both["phases"]["first_page"]["explicit_pull_bytes"])
        self.assertEqual(both["phases"]["first_page"]["remote_get_events"], 0)
        self.assertNotIn("private-", json.dumps(both))
        self.assertNotIn(self.tags["page_cold"], json.dumps(both))

    def test_missing_control_or_get_never_implies_zero(self):
        self.a.write_text(self.a.read_text().replace(self.tags["guard_after"], "unrelated"))
        out = probe.scan(self.run_id, **self.consumer)
        self.assertEqual(out["status"], "INCOMPLETE")
        self.assertIsNone(out["phases"]["repeat_page"]["query_meta_events"])
        self.access.write_text("")
        self.assertIsNone(probe.scan(self.run_id, **self.consumer)["phases"]["intervals"]["get_events"])
        self.b.write_text("")
        owner = probe.scan(self.run_id, **self.owner)
        self.assertEqual(owner["status"], "INCOMPLETE")
        self.assertIsNone(owner["phases"]["intervals"]["pull_events"])

    def test_suffix_mismatch_and_duplicate_trace_detected(self):
        self.b.write_text(self.b.read_text().replace(";child2", ";child0"))
        out = probe.scan(self.run_id, **self.consumer, **self.owner)
        self.assertFalse(out["owner_controls_complete"])
        self.assertEqual(out["status"], "INCOMPLETE")
        self.access.write_text(self.access.read_text() * 2)
        self.assertEqual(probe.scan(self.run_id, **self.consumer)["status"], "INCOMPLETE")

    def test_rotation_and_redacted_cli(self):
        older, lines = self.root / "before", self.a.read_text().splitlines(keepends=True)
        older.write_text("".join(lines[:7]))
        self.a.write_text("".join(lines[7:]))
        args = ["scan", "--run-id", self.run_id, "--a-access", str(self.access), "--a-info", str(older),
                "--a-info", str(self.a)]
        report = io.StringIO()
        with redirect_stdout(report):
            self.assertEqual(probe.main(args), 0)
        self.assertEqual(json.loads(report.getvalue())["status"], "OBSERVED")
        older.write_text("")
        with redirect_stdout(io.StringIO()):
            self.assertEqual(probe.main(args), 77)
        with self.assertRaises(probe.ProbeError):
            probe.scan(self.run_id, a_access=[self.access])
