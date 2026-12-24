from contextlib import redirect_stderr
import io
import json
from mmap import PAGESIZE
from pathlib import Path
import tempfile
import unittest

from .r9_export_evidence import main, mark, summarize


def _row(op=4, *, changed=2, source="partition", prepared=1, total=10, old=False):
    acquire = op == 4
    logical = changed * 576 if acquire else 0
    copied = logical if source == "snapshot" else 0
    pre = prepared if acquire and not old and source == "partition" else 0
    registered = (changed - pre) * 2 if acquire else 0
    charged = changed * 2 * PAGESIZE if acquire else 0
    line = (f"worker | private-trace | HiSparse direct_export mode={op} keys=2 changed={changed} rails=2"
            f" copied={copied} charged={charged} lock_us=1e-1 copy_us={int(bool(copied))}"
            f" register_us={int(bool(registered))} revoke_us={int(not acquire)} total_us={total}")
    if not old:
        line += (f" source={source} prepared={pre} registered={registered}"
                 f" revoked={0 if acquire else changed} logical={logical}")
    return line + " | private-endpoint\n"


class ExportEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.log = Path(self.folder.name) / "private-server"
        self.log.write_text(_row(source="snapshot"))
        self.start = mark(self.log)
        self.args = dict(expect="partition", rails=2, grants=2)

    def append(self, text):
        with self.log.open("a") as out:
            out.write(text)
        return mark(self.log)

    def scan(self, end, **options):
        return summarize(self.log, self.start, end, **{**self.args, **options})

    def test_fresh_window_includes_publish_cost(self):
        line = (f"worker | HiSparse direct_preregister ready=1 rails=2 logical=576 charged={PAGESIZE * 2}"
                " total_us=3.5 | private-id\n")
        end = self.append(line * 2 + _row(prepared=2) + _row(5))
        record = self.scan(end, preregistered=2, fresh=True)
        self.assertEqual(record["preregistration"]["per_object_us"]["p99"], 3.5)
        self.assertEqual(record["preregistration"]["registered"], 4)
        self.assertEqual(record["prepare"]["registered"], 0)
        with self.assertRaises(ValueError):
            self.scan(end, preregistered=1)
        end = self.append(line.replace("ready=1", "ready=0"))
        with self.assertRaises(ValueError):
            self.scan(end, fresh=True)
        self.assertEqual(self.scan(end)["preregistration"]["failed"], 1)

    def test_matched_window_preregistration_and_retry(self):
        end = self.append(_row() + "private line\n" + _row(changed=0, prepared=0) +
                          _row(5) + _row(5, changed=0))
        self.append(_row(source="snapshot"))
        result = self.scan(end, require_reuse=True, logical_bytes=1152, charged_bytes=4 * PAGESIZE)
        self.assertNotIn("private", json.dumps(result))
        self.assertEqual(result["schema"], "v15")
        self.assertEqual(result["prepare"]["registered"], 2)
        self.assertEqual(result["prepare"]["prepared"], 1)
        self.assertEqual(result["prepare"]["prepared_fraction"], 0.5)
        self.assertEqual(result["prepare"]["registered_mr_per_grant"], 1)
        self.assertEqual(result["prepare"]["keys"], 4)
        self.assertEqual(result["prepare"]["copied_bytes"], 0)
        self.assertEqual(result["release"]["revoked"], 2)
        for args in (dict(expect="snapshot"), dict(rails=1), dict(grants=3), dict(logical_bytes=575),
                     dict(charged_bytes=2 * PAGESIZE), dict(require_full_reuse=True)):
            with self.assertRaises(ValueError):
                self.scan(end, **args)

    def test_snapshot_schemas_and_mixed_window(self):
        for old in (True, False):
            self.start = mark(self.log)
            end = self.append(_row(source="snapshot", old=old) + _row(5, source="snapshot", old=old))
            result = self.scan(end, expect="snapshot")
            self.assertEqual(result["schema"], "v14" if old else "v15")
            self.assertEqual(result["prepare"]["copied_bytes"], 1152)
            self.assertEqual("revoked" in result["release"], not old)
            with self.assertRaises(ValueError):
                self.scan(end, expect="snapshot", require_reuse=True)
            with self.assertRaises(ValueError):
                self.scan(end)
        end = self.append(_row(source="snapshot", old=True) + _row(5, source="snapshot", old=True))
        with self.assertRaises(ValueError):
            self.scan(end, expect="snapshot", grants=4)

    def test_batch_latency_and_full_reuse(self):
        end = self.append("".join(_row(total=n, prepared=2) + _row(5) for n in range(1, 101)))
        row = self.scan(end, grants=200, require_full_reuse=True)["prepare"]
        self.assertEqual(row["registered"], 0)
        self.assertEqual(row["per_rpc"]["total_us"], dict(samples=100, mean=50.5, max=100, p50=50, p95=95, p99=99))

    def test_missing_inconsistent_or_corrupt_rows(self):
        valid = _row() + _row(5)
        for text in (_row(5), _row(), "private\n", valid * 2, valid.replace("copied=0", "copied=5", 1),
                     valid.replace("registered=2", "registered=4"),
                     valid.replace("logical=1152", f"logical={2 * PAGESIZE + 1}"),
                     valid.replace("revoked=2", "revoked=1"), valid.replace("prepared=1", "prepared=0"),
                     valid.replace("source=partition", "source=unknown"), valid.replace("prepared=1", ""),
                     valid.replace(f"charged={4 * PAGESIZE}", "charged=0"),
                     valid.replace(f"charged={4 * PAGESIZE}", f"charged={4 * PAGESIZE + 2}"),
                     valid.replace("keys=2", "keys=1"),
                     valid.replace("keys=2", "keys=2 keys=2"), valid.replace("mode=4", "mode=3"),
                     valid.replace("lock_us=1e-1", "lock_us=13"), valid.replace("lock_us=1e-1", "lock_us=-1"),
                     valid.replace("lock_us=1e-1", "lock_us=NaN"), valid.replace("total_us=10", "total_us=inf")):
            self.start = mark(self.log)
            with self.assertRaises(ValueError):
                self.scan(self.append(text))

    def test_window_integrity(self):
        end = self.append(_row() + _row(5))
        with self.assertRaises(ValueError):
            self.scan(self.start)
        self.log.rename(self.log.with_name("rotated"))
        self.log.write_bytes(self.log.with_name("rotated").read_bytes())
        with self.assertRaises(ValueError):
            self.scan(end)
        self.start = mark(self.log)
        end = self.append(_row() + _row(5))
        self.log.write_text(self.log.read_text().replace("private", "changed"))
        with self.assertRaises(ValueError):
            self.scan(end)
        self.log.write_bytes(b"")
        with self.assertRaises(ValueError):
            self.scan(end)
        with self.assertRaises(ValueError):
            self.append("partial")

    def test_cli_reports_only_safe_fields(self):
        start, end, out = (str(self.log.with_name(k + ".json")) for k in ("start", "end", "out"))
        log = ["--log", str(self.log)]
        scan = ["summarize", *log, "--start", start, "--end", end, "--expect", "partition", "--rails", "2",
                "--grants", "2", "--out", out]
        self.assertEqual(main(["mark", *log, "--out", start]), 0)
        self.append(_row() + _row(5))
        self.assertEqual(main(["mark", *log, "--out", end]), 0)
        self.assertEqual(main(scan), 0)
        report = Path(out).read_text()
        self.assertEqual(json.loads(report)["status"], "VERIFIED")
        with redirect_stderr(io.StringIO()) as stream:
            self.assertEqual(main(scan), 1)
            self.assertEqual(main(scan + ["--require-full-reuse"]), 1)
            self.assertEqual(main(scan + ["--log", str(self.log) + "-external"]), 1)
        self.assertNotIn("private", stream.getvalue() + report + Path(start).read_text())
        self.assertEqual(Path(out).read_text(), report)
