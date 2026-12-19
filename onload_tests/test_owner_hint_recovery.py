from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hisparse_onload.testing import load_test_sdk
from . import owner_hint_recovery as recovery
from .test_worker_metadata_probe import _Client


class RecoveryProbeTest(unittest.TestCase):
    def setUp(self):
        self.config = dict(local=dict(host="read", port=1), owner=dict(host="write", port=2),
                           window_bytes=16384, namespace="untouched", durable=True)
        self.client = _Client()
        self.traces = []
        fixtures = {
            "yr.datasystem.hisparse": load_test_sdk(),
            "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: self.client),
            "yr.datasystem.util": SimpleNamespace(Context=SimpleNamespace(set_trace_id=self.traces.append)),
        }
        module_patch = patch.dict(sys.modules, fixtures)
        module_patch.start()
        self.addCleanup(module_patch.stop)

    def tearDown(self):
        self.assertEqual(self.client.objects, {"unrelated": b"preserve"})

    def test_explicit_disposable_authorization_and_validation(self):
        for value in (False, "true", 1):
            with self.assertRaises(recovery.ProbeError):
                recovery.probe(self.config, "B", "A", allow_ephemeral_purge=value)
        with self.assertRaises(recovery.ProbeError):
            recovery.probe(self.config, "B", "A", allow_ephemeral_purge=True, ttl_ms=0)
        with self.assertRaises(recovery.ProbeError):
            recovery.probe(dict(self.config, backend="mooncake"), "B", "A", allow_ephemeral_purge=True)

    def test_six_native_reads_reuse_identity_and_isolate_namespaces(self):
        read = self.client.read_intervals

        def one_get(items):
            buffers = read(items)
            buffers.native_calls = 1
            return buffers

        with patch.object(self.client, "read_intervals", side_effect=one_get), patch.object(recovery.time, "sleep") as wait:
            for _ in range(2):
                result = recovery.probe(self.config, "B", "A", allow_ephemeral_purge=True)
                self.assertEqual(result["evidence"], "functional_only")
                self.assertEqual((result["native_gets"], result["verified_ranges"], result["purged_writes"]), (6, 8, 3))
                self.assertEqual(self.traces[-6:], list(recovery._tags(result["run_id"]).values()))
                self.assertEqual(self.client.intervals[-8], self.client.intervals[-1])
            self.assertEqual([c.args[0] for c in wait.call_args_list], [0.02, 2.2] * 2)
        self.assertEqual(len(set(self.client.intervals)), 4)
        self.assertEqual(self.config["namespace"], "untouched")
        self.assertTrue(self.config["durable"])

    def test_failed_mixed_read_still_cleans_only_own_confirmed_objects(self):
        with self.assertRaisesRegex(recovery.ProbeError, "native call count"):
            recovery.probe(self.config, "B", "A", allow_ephemeral_purge=True)
        self.assertEqual(len(self.traces), 2)


class RecoveryLogsTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.access, self.a, self.b = [Path(tmp.name) / name for name in ("access", "a", "b")]
        self.consumer = dict(a_access=[self.access], a_info=[self.a])
        self.owner = dict(b_info=[self.b])
        self.run_id = "b" * 32

    def test_packed_trace_needs_acknowledged_retry_and_matching_route(self):
        access, a, b = [], [], []
        for phase, tag in recovery._tags(self.run_id).items():
            prefix = f"2026 | I | source |   | tid | {tag};child |  | "
            access.append(prefix + "0 | DS_POSIX_GET | 15 | 9216 | private-object\n")
            n = len(recovery._READS[phase])
            for hits, cold in recovery._HINTS[phase]:
                if cold:
                    a.append(prefix + f"Query metadata from master: private, object_count: {cold}\n")
                a.append(prefix + f"HiSparse packed keys={n} intervals={2*n} hits={hits} cold={cold} owners=1\n")
            if phase == "recreated":
                b.append(prefix + "HiSparse packed rejected code=2005\n")
            b.append(prefix + f"HiSparse packed source keys={n} intervals={2*n} dma=1 pin_us=1\n")
        for path, lines in zip((self.access, self.a, self.b), (access, a, b)):
            path.write_text("".join(lines))
        def scan(dma):
            return recovery.scan(self.run_id, **self.consumer, **self.owner, packed=True, expect_dma=dma)["status"]
        self.assertEqual(scan(True), "OBSERVED")
        self.assertEqual(scan(False), "INCOMPLETE")
        self.b.write_text("".join(line for line in b if "rejected" not in line))
        self.assertEqual(scan(True), "INCOMPLETE")

    def build(self, batch=False):
        tags = recovery._tags(self.run_id)
        access, a, b = [], [], []
        for name, sequence, rows in (
            ("cold", [(0, 1)], [0]), ("mixed", [(1, 1)], [1, 12]), ("hot", [(2, 0)], [4, 6]),
            ("recreated", [(1, 0), (0, 1)], [7]), ("new_hint", [(1, 0)], [1]), ("expired", [(0, 1)], [10]),
        ):
            prefix = f"2026 | I | source |   | tid | {tags[name]};child |  | "
            access.append(prefix + "0 | DS_POSIX_GET | 15 | 9216 | private-object\n")
            for i, (hit, miss) in enumerate(sequence):
                a.append(prefix + f"HiSparse owner hints: hits={hit}, misses={miss}\n")
                if miss:
                    a.append(prefix + "Query metadata from master: private-address, object_count: 1\n")
                if batch:
                    a.append(prefix + f"[Get] Remote pull, count: {len(rows)}, path: TCP\n")
                else:
                    a.extend([prefix + "Remote get request:[private-request]\n"] * len(rows))
                for row in rows:
                    b.append(prefix + f"Processing pull object[private-object] offset[{row*576}] size[576]\n")
                if name == "recreated" and i == 0:
                    b.append(prefix + "Remote failed. Indexed object version changed before remote read\n")
        for path, lines in ((self.access, access), (self.a, a), (self.b, b)):
            path.write_text("".join(lines))

    def test_split_and_combined_proof(self):
        for batch in (False, True):
            self.build(batch)
            a = recovery.scan(self.run_id, expect_batch=batch, **self.consumer)
            b = recovery.scan(self.run_id, expect_batch=batch, **self.owner)
            self.assertEqual(a["consumer_trace_sha256"], b["owner_trace_sha256"])
            out = recovery.scan(self.run_id, expect_batch=batch, **self.consumer, **self.owner)
            self.assertEqual(out["status"], "OBSERVED")
            self.assertEqual([row["query_meta_events"] for row in out["phases"].values()], [1, 1, 0, 1, 0, 1])
            self.assertTrue(out["phases"]["recreated"]["rejected_old_version"])
            self.assertNotIn("private-", json.dumps(out))
            self.assertNotIn(";child", json.dumps(out))
            self.assertEqual(recovery.scan(self.run_id, expect_batch=not batch, **self.consumer)["status"], "INCOMPLETE")

    def test_missing_or_wrong_order_rebuild_is_not_a_hit(self):
        self.build()
        lines = self.b.read_text().splitlines(keepends=True)
        stale = next(i for i, line in enumerate(lines) if recovery._VERSION_ERROR in line)
        self.b.write_text("".join(lines[:stale-1] + lines[stale:]))
        self.assertEqual(recovery.scan(self.run_id, **self.owner)["status"], "OBSERVED")
        for modified in (lines[:stale] + lines[stale+1:], lines[:stale] + lines[stale+1:stale+2] + lines[stale:]):
            self.b.write_text("".join(modified))
            self.assertEqual(recovery.scan(self.run_id, **self.owner)["status"], "INCOMPLETE")
        self.build()
        self.a.write_text(self.a.read_text().replace("hits=1, misses=0", "hits=0, misses=1", 1))
        self.assertEqual(recovery.scan(self.run_id, **self.consumer)["status"], "INCOMPLETE")

    def test_missing_query_wrong_suffix_partial_logs_and_duplicates_block_proof(self):
        self.build()
        for path, altered in ((self.b, self.b.read_text().replace(";child", ";other", 1)),
                              (self.b, self.b.read_text().replace("offset[576]", "offset[0]", 1)),
                              (self.a, self.a.read_text().replace("object_count: 1", "object_count: 2", 1)),
                              (self.a, self.a.read_text().replace("Query metadata", "lost", 1)),
                              (self.access, ""), (self.access, self.access.read_text() * 2)):
            path.write_text(altered)
            self.assertEqual(recovery.scan(self.run_id, **self.consumer, **self.owner)["status"], "INCOMPLETE")
            self.build()

    def test_cli_incomplete_returns_77(self):
        self.build()
        self.b.write_text("")
        report = io.StringIO()
        with redirect_stdout(report):
            self.assertEqual(recovery.main(["scan", "--run-id", self.run_id, "--b-info", str(self.b)]), 77)
        self.assertEqual(json.loads(report.getvalue())["status"], "INCOMPLETE")
