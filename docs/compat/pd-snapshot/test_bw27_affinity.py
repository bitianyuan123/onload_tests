from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from bw27_affinity import cpulist, plan


class ClusterPlan(TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        (self.root / "online").write_text("0-23")
        for cpu in range(24):
            folder = self.root / f"cpu{cpu}"
            (folder / f"node{cpu // 16}").mkdir(parents=True)
            top = folder / "topology"
            top.mkdir()
            (top / "physical_package_id").write_text("0")
            (top / "cluster_id").write_text(str(cpu // 8))
            start = cpu // 8 * 8
            (top / "cluster_cpus_list").write_text(f"{start}-{start + 7}")
            (top / "thread_siblings_list").write_text(f"{cpu & ~1},{cpu | 1}")

    def run_plan(self, **kwargs):
        args = dict(
            root=self.root, allowed=cpulist("0-23"), requested=None, exclude=set(), anchor=1, widths={1, 2, 4}
        )
        return plan(**dict(args, **kwargs))

    def test_anchor_and_no_smt_duplication(self):
        result = self.run_plan()
        self.assertEqual(result["anchor"], 1)
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["missing_widths"], [4])
        self.assertEqual(result["pairs"][-1], dict(width=2, same_cluster=[2, 4], other_cluster=[8, 10]))

    def test_exclusion_and_cpuset(self):
        result = self.run_plan(exclude={3, 8}, allowed=cpulist("0-5,8-18"))
        self.assertEqual(result["pairs"], [dict(width=1, same_cluster=[4], other_cluster=[10])])
        self.assertIn(2, result["omitted"]["excluded_smt_sibling"])
        self.assertEqual(self.run_plan(exclude={0})["status"], "gap")
        self.assertEqual(
            self.run_plan(anchor=None, requested={1, 2, 4, 8, 10}, widths={2})["status"], "ready"
        )

    def test_no_guessing_unknown_or_other_node(self):
        self.assertEqual(self.run_plan(node=1, anchor=None)["status"], "gap")
        self.assertEqual(self.run_plan(requested=cpulist("0-7,16-23"))["status"], "gap")
        (self.root / "cpu1/topology/cluster_id").write_text("65535")
        self.assertEqual(self.run_plan()["status"], "gap")
        (self.root / "cpu1/topology/cluster_id").unlink()
        self.assertEqual(self.run_plan()["status"], "gap")

    def test_reject_bad_masks(self):
        for mask in ("1-0", "-1", "0,"):
            with self.assertRaises(ValueError):
                cpulist(mask)
        (self.root / "cpu1/topology/cluster_cpus_list").write_text("0-3")
        self.assertEqual(self.run_plan()["reason"], "inconsistent_topology")
