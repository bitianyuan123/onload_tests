"""Linux HugeTLB probe tests. No real HugeTLB pool, UMMU, or privileges required."""

from contextlib import redirect_stderr, redirect_stdout
import io
import json
import mmap
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from hugepage_probe import inventory, main, options, read_process, summarize


def mapping(name="/memfd:datasystem (deleted)", perms="rw-s", page=2048, size=1048576, huge=True):
    flags = "rd wr sh mr mw me ms" + (" ht" if huge else "")
    return f"""deadbeef0000-deadbeefabcd {perms} 00000000 00:01 394812 {name}
Size: {size} kB
Rss: 0 kB
KernelPageSize: {page} kB
MMUPageSize: {page} kB
AnonHugePages: 0 kB
Shared_Hugetlb: {page if huge else 0} kB
Private_Hugetlb: 0 kB
VmFlags: {flags}
"""


class HugepageProbeTest(unittest.TestCase):
    def test_memfd_aggregates_and_excludes_unrelated_vmas(self):
        text = (mapping() + mapping("/memfd:datasystem") + mapping("/memfd:datasystem-secret (deleted)")
                + mapping("/tmp/private-name") + mapping("/memfd:datasystem", "rw-p"))
        result = summarize(io.StringIO(text), require_memfd_mib=2)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(len(result["groups"]), 1)
        group, = result["groups"]
        self.assertEqual(group["mappings"], 2)
        self.assertEqual(group["totals_kib"]["Shared_Hugetlb"], 4096)
        self.assertIsNone(group["totals_kib"]["ShmemPmdMapped"])
        self.assertEqual(group["totals_kib"]["Rss"], 0)
        for raw in ("deadbeef", "394812", "private-name", "/memfd:", "secret"):
            self.assertNotIn(raw, json.dumps(result))

    def test_require_actual_hugetlb_and_no_mixed_memfd_pages(self):
        gib = mapping(page=1048576)
        thp = mapping(huge=False, page=4).replace("AnonHugePages: 0", "AnonHugePages: 2048")
        for text in (thp, gib + mapping(), mapping(huge=False, page=1048576)):
            self.assertEqual(summarize(io.StringIO(text), require_memfd_mib=1024)["status"], "memfd_page_mismatch")
        self.assertEqual(summarize(io.StringIO(gib), require_memfd_mib=1024)["status"], "ok")
        no_fd = mapping("/anon_hugepage (deleted)", "rw-p", 1048576)
        self.assertEqual(summarize(io.StringIO(no_fd), require_memfd_mib=1024)["status"], "memfd_absent")

    def test_anonymous_pool_candidates_and_ambiguity(self):
        text = (mapping("/anon_hugepage (deleted)", "rw-p", 1048576)
                + mapping("", "rw-p", 4, 2097152, False)
                + mapping("[anon:do-not-emit]", "rw-p", 4, 1048576, False)
                + mapping("[heap]", "rw-p") + mapping("", "r--p") + mapping("", "rw-p", 4, 32, False))
        result = summarize(io.StringIO(text), pool_mib=1024)
        self.assertEqual([g["kind"] for g in result["groups"]],
                         ["anonymous_exact", "anonymous_larger", "anonymous_exact"])
        self.assertNotIn("do-not-emit", json.dumps(result))
        group, = summarize(io.StringIO(text))["groups"]
        self.assertEqual(group["kind"], "anonymous_hugetlb")

    def test_free_and_reserved_remain_separate_and_pmu_is_optional(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            system = root / "kernel/mm/hugepages/hugepages-1048576kB"
            node = root / "devices/system/node/node1/hugepages/hugepages-2048kB"
            pmu = root / "bus/event_source/devices/ummu_pmcg_2/events"
            for path in (system, node, pmu):
                path.mkdir(parents=True)
            (system / "free_hugepages").write_text("4\n")
            (system / "resv_hugepages").write_text("3\n")
            (node / "free_hugepages").write_text("2\n")
            (node / "nr_hugepages").write_text("unknown")
            (pmu / "tbu_tlb_cache_hit_rate").touch()
            (pmu / "private").touch()
            self.assertNotIn("ummu_advertised_events", inventory(root))
            report = inventory(root, True)
            self.assertEqual(report["system"][0], dict(free=4, reserved=3, total=None, surplus=None, page_kib=1048576))
            self.assertEqual(report["nodes"]["node1"], [dict(free=2, total=None, surplus=None, page_kib=2048)])
            self.assertEqual(report["ummu_advertised_events"], {"ummu_pmcg_2": ["tbu_tlb_cache_hit_rate"]})

    def test_unavailable_smaps_never_leaks_pid_or_path(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertEqual(read_process(root, "34782"), {"status": "process_or_smaps_unavailable"})
            (root / "34782").mkdir()
            (root / "34782/smaps").write_text(mapping().split("Size:")[0])
            self.assertEqual(read_process(root, "34782"), {"status": "unreadable_or_incomplete"})
        with patch.object(Path, "open", side_effect=PermissionError("/proc/34782")):
            self.assertEqual(read_process(Path("/proc"), "34782"), {"status": "permission_denied"})

    def test_invalid_arguments_are_redacted(self):
        for args in (["--process", "D=../34782"], ["--process", "D=34782", "--process", "D=3"],
                     ["--pool-mib", "D=34782"], ["--process", "10.1.2.3=34782"], ["--invalid", "34782"]):
            err = io.StringIO()
            with self.assertRaises(SystemExit), redirect_stderr(err):
                options(args)
            self.assertNotIn("34782", err.getvalue())
            self.assertNotIn("10.1.2.3", err.getvalue())

    @unittest.skipUnless(hasattr(os, "memfd_create") and Path("/proc/self/smaps").is_file(), "Linux memfd")
    def test_real_unprivileged_memfd_and_cli(self):
        fd = os.memfd_create("datasystem")
        try:
            os.ftruncate(fd, mmap.PAGESIZE)
            with mmap.mmap(fd, mmap.PAGESIZE, flags=mmap.MAP_SHARED) as view:
                view[0] = 1
                out = io.StringIO()
                with redirect_stdout(out):
                    self.assertEqual(main(["--process", "D=self", "--require-memfd-mib", "D=1024"]), 1)
                report = json.loads(out.getvalue())
                self.assertEqual(report["processes"]["D"]["status"], "memfd_page_mismatch")
        finally:
            os.close(fd)


if __name__ == "__main__":
    unittest.main()
