"""Run with python3 -B test_bw17_ds_pages.py."""
import unittest

from bw17_ds_pages import verify


def record(**changes):
    d = dict(role="worker", bytes=1 << 30, status="ok", regions=1, kernel_kib=64, mmu_kib=64,
             rss_kib=1 << 20, anon_huge_kib=0, shmem_pmd_kib=0, file_pmd_kib=0,
             hugetlb_kib=0, ht=0, hg=0, nh=0)
    d.update(changes)
    return "prefix [URMA_PAGE_AUDIT] " + " ".join(f"{k}={v}" for k, v in d.items())


class PageAudit(unittest.TestCase):
    def test_huge(self):
        for size in (2, 32, 512, 1024):
            line = record(kernel_kib=size * 1024, ht=1)
            self.assertTrue(verify([line], "worker", 1 << 30, f"huge:{size}")["valid"])
            self.assertFalse(verify([line], "worker", 1 << 30, f"huge:{size}", True)["valid"])
            used = record(kernel_kib=size*1024, ht=1, hugetlb_kib=1<<20)
            self.assertTrue(verify([used], "worker", 1 << 30, f"huge:{size}", True)["valid"])
            self.assertFalse(verify([line], "worker", 1 << 30, "base")["valid"])
        self.assertFalse(verify([line], "worker", 1 << 30, "huge:2")["valid"])

    def test_thp(self):
        line = record(hg=1, shmem_pmd_kib=524288)
        check = verify([line], "worker", 1 << 30, "thp")
        self.assertTrue(check["valid"])
        self.assertEqual(check["pools"][0]["observed_thp_fraction"], 0.5)
        self.assertFalse(verify([line], "worker", 1 << 30, "thp", True)["valid"])
        self.assertTrue(verify([record(hg=1,shmem_pmd_kib=1<<20)], "worker", 1 << 30, "thp", True)["valid"])
        for bad in (record(hg=1), record(hg=1, anon_huge_kib=1024), record(status="ambiguous"),
                    record(hg=1, shmem_pmd_kib=1 << 21), record(hg=1, shmem_pmd_kib="-15")):
            self.assertFalse(verify([line, bad], "worker", 1 << 30, "thp")["valid"])
        client = record(role="client", hg=1, anon_huge_kib=1024)
        self.assertTrue(verify([client], "client", 1 << 30, "thp")["valid"])

    def test_base(self):
        good = record(nh=1)
        self.assertTrue(verify([good], "worker", 1 << 30, "base")["valid"])
        self.assertFalse(verify([good], "worker", 1 << 29, "base")["valid"])
        self.assertFalse(verify([good], "client", 1 << 30, "base")["valid"])
        self.assertFalse(verify([good, record()], "worker", 1 << 30, "base")["valid"])


if __name__ == "__main__":
    unittest.main()
