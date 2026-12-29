import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import bw18_pool as pool
from bw18_ummu import report
from bw18_ummu.test_report import G, M, shared, trace


def ds_log(role="worker", huge=1024, base=4, thp=False):
    p = huge * 1024 or base
    count = min(256, G // (p * 1024))
    anon = (1 << 20) if thp and role == "client" else 0
    shmem = (1 << 20) if thp and role == "worker" else 0
    identity = f"role={role} bytes={G} "
    return [
        "prefix [URMA_POOL_INIT] " + identity + "bind_ns=10 prefault_ns=20 verify_ns=30 register_ns=40",
        "prefix [URMA_PAGE_AUDIT] " + identity + f"status=ok regions=1 kernel_kib={p} mmu_kib={p} "
        f"rss_kib={0 if huge else 1<<20} anon_huge_kib={anon} shmem_pmd_kib={shmem} file_pmd_kib=0 "
        f"hugetlb_kib={1<<20 if huge else 0} ht={int(bool(huge))} hg={int(thp)} nh={int(not (huge or thp))}",
        "prefix [URMA_NUMA_AUDIT] " + identity + f"registered_bytes={G} page_bytes={huge * M} "
        f"aligned_1g=1 aligned_512m=1 target=3 samples={count} on_target={count} unknown=0 "
        "min_node=3 max_node=3 status=ok query_errno=0",
    ]


def mapping(text=None):
    return json.loads(json.dumps(report.decode(text or trace(), G)))


def verify(lines, **options):
    return pool.verify(lines, "worker", G, "huge:1024", 3, 4, **options)


class Pools(unittest.TestCase):
    def test_base_thp_explicit(self):
        for role in ("worker", "client"):
            for huge, base, thp in ((0, 4, False), (0, 4, True), (2, 4, False),
                                    (512, 64, False), (1024, 4, False)):
                with self.subTest(role=role, huge=huge, base=base, thp=thp):
                    expect = f"huge:{huge}" if huge else "thp" if thp else "base"
                    data = pool.verify(ds_log(role, huge, base, thp), role, G, expect, 3, base)
                    self.assertTrue(data["valid"])
                    self.assertFalse(data["ummu"]["leaf_verified"])

    def test_isolation(self):
        lines = ds_log()
        self.assertTrue(verify(ds_log("client") + lines)["valid"])
        for data in ([], lines[1:], lines[:-1], lines[::-1], lines * 2, ds_log("client")):
            with self.assertRaises(ValueError):
                verify(data)

    def test_missing_or_inconsistent(self):
        for key, value in (("register_ns=40", "register_ns=0"), ("verify_ns=30", "verify_ns=2x"),
                           ("bind_ns=10", "bind_ns=10 bind_ns=20"), ("samples=1", "samples=2"),
                           ("target=3", "target=-1"), ("on_target=1", "on_target=0"), ("unknown=0", "unknown=1"),
                           ("min_node=3", "min_node=1"), ("query_errno=0", "query_errno=38"),
                           ("mmu_kib=1048576", "mmu_kib=4"), ("hugetlb_kib=1048576", "hugetlb_kib=524288"),
                           ("aligned_1g=1", "aligned_1g=0"), (f"page_bytes={G}", "page_bytes=0"),
                           (f"registered_bytes={G}", "registered_bytes=0"), ("status=ok", "status=mismatch")):
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify([line.replace(key, value) for line in ds_log()])

    def test_shared_context_does_not_claim_private_leaf(self):
        data = verify(ds_log(), mapping=mapping(shared()), domain="remote")
        self.assertFalse(data["ummu"]["leaf_verified"])
        for kwargs in ({}, dict(mapping=mapping(shared()), domain="remote")):
            with self.assertRaises(ValueError):
                verify(ds_log(), require_leaf=True, **kwargs)

    def test_separate_leaf_and_contiguous_group(self):
        for probe in (trace(), trace(16384+32*M+G, G, 2, 1, 32)):
            data = verify(ds_log(), mapping=mapping(probe), domain="remote", require_leaf=True)
            self.assertTrue(data["ummu"]["leaf_verified"])

    def test_bad_domains(self):
        for mutate in (lambda m: m.update(segment_bytes=G-1), lambda m: m.update(roles_seen=False),
                       lambda m: m["registrations"][0].update(va_aligned_1GiB=False),
                       lambda m: m["registrations"][0]["domains"][0].update(role="local"),
                       lambda m: m["registrations"][0]["domains"][0].update(mapped_bytes_by_unit={"4096": 4096}),
                       lambda m: m["registrations"][0]["domains"][0]["observed_leaves"][0].update(entries=2)):
            doc = mapping()
            mutate(doc)
            with self.assertRaises(ValueError):
                verify(ds_log(), mapping=doc, domain="remote")
        with self.assertRaises(ValueError):
            verify(ds_log(), mapping=mapping(), domain="remote", expected=2)

    def test_cli(self):
        with tempfile.TemporaryDirectory() as root:
            log, doc = Path(root)/"log", Path(root)/"mapping"
            log.write_text("\n".join(ds_log()))
            doc.write_text(json.dumps(mapping()))
            args = [sys.executable, "-B", pool.__file__, "--log", str(log), "--role", "worker", "--bytes", str(G),
                    "--expect", "huge:1024", "--node", "3", "--base-kib", "4", "--domain", "remote",
                    "--mapping-file", str(doc), "--require-leaf"]
            data = json.loads(subprocess.check_output(args))
            self.assertEqual(len(data["ummu"]["mapping_sha256"]), 64)
            doc.write_text("{}")
            err = subprocess.run(args, capture_output=True)
            self.assertEqual(err.returncode, 1)
            self.assertFalse(json.loads(err.stdout)["valid"])


if __name__ == "__main__":
    unittest.main()
