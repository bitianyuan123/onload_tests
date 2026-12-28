"""Synthetic checks for locality, source scheduling and BW9 evidence."""
import unittest
from unittest.mock import patch

import bw5_native as native
import bw8_provider
from bw7_abba import analyze
from test_bw5_native import CFG, params
from test_bw7_native import continuous, stream_log

LOCAL = CFG | dict(path_cpus={"p0":[2,4,6,8],"p1":[10,12,14,16]}, path_nodes={"p0":0, "p1":3})


def placement(node, cpu=2):
    return dict(mode="bind", cpu=cpu, cpus=[cpu], page_bytes=65536, pages=3328,
                target_node=node, observed_node=node, query_errno=0)


def abba(node_factor):
    rows = []
    for i, arm in enumerate("ABBAABBA"):
        cfg = dict(trial=i+1, memory=True, op="read", pattern="strided", source_seed=1337,
                   replay=True, placement="bind")
        if not node_factor and arm == "B":
            cfg["source_order"] = "mapped"
        flow = dict(begin_monotonic_ns=10*i, end_monotonic_ns=10*i+8, actual_priority=1,
                    enabled_ports=0, active_ports=0)
        row = dict(config=cfg, coverage=dict(sustained=True),
                   aggregate=dict(series_GBps=10, cpu_ns_per_wr=40, series_million_wrs_per_second=20,
                                  duty=.99, lane_overlap_fraction=.99))
        for side in ("A","B"):
            n = int(node_factor and arm == "B" and side == "B")
            mem = dict(kernel_kib=64, mmu_kib=64, hugetlb=0, vma_anon_huge_kib=0, placement=placement(n))
            row[side] = dict(binary_sha256="fixed", results=[flow | dict(memory=mem)])
        rows.append(row)
    return rows


class ProbeControls(unittest.TestCase):
    def test_owner_names(self):
        name = "umdk-25.12.0-B089.oe.src.rpm"
        with patch.object(bw8_provider,"run",return_value=name+"\n"+name) as rpm:
            self.assertEqual(bw8_provider.source_rpm("provider"),name)
            self.assertEqual(rpm.call_args.args[-2],"%{SOURCERPM}\n")
        for names in ("", "(none)", name+"\nother.src.rpm"):
            with patch.object(bw8_provider,"run",return_value=names), self.assertRaises(ValueError):
                bw8_provider.source_rpm("provider")

    def test_per_path_cpus_and_binding(self):
        a = params("--paths","p1,p0,p1","--start","123","--placement","bind",
                   "--jettys","4","--issuers","2")
        a.bw9_sync = True
        _, streams = native.prepare(a, LOCAL)
        self.assertEqual([cmd[2] for cmd,_ in streams],["10,12","2,4","14,16"])
        self.assertEqual([env["HS_NUMA_NODE"] for _,env in streams],["3","0","3"])
        self.assertEqual([env["HS_PLACE_CPU"] for _,env in streams],["10","2","14"])
        self.assertEqual([env["HS_CPUS"] for _,env in streams],["10,12","2,4","14,16"])
        shape = native.signature(a)
        self.assertTrue(shape["bw9_sync"])
        a.side = "B"
        _, streams = native.prepare(a, LOCAL | dict(path_nodes={"p0":4,"p1":6}))
        self.assertEqual([cmd[2] for cmd,_ in streams],["10","2","12"])
        self.assertEqual([env["HS_NUMA_NODE"] for _,env in streams],["6","4","6"])
        self.assertEqual(native.signature(a), shape)
        for bad in (dict(path_cpus={"p0":[2],"p1":[2,3]}),dict(path_nodes={"p0":2}),dict(path_cpus={})):
            with self.assertRaises(ValueError):
                native.prepare(a, LOCAL | bad)

    def test_placement_check(self):
        args,r,w,mem = continuous()
        args.placement = "bind"
        loc = placement(2)
        self.assertEqual(native.validate(args,stream_log(r,w,mem | dict(placement=loc)),True)[0]["memory"]["placement"],loc)
        for bad in (dict(observed_node=3),dict(query_errno=13),dict(pages=3),dict(cpus=[1])):
            with self.assertRaises(ValueError):
                native.validate(args,stream_log(r,w,mem | dict(placement=loc | bad)),True)
        args.placement = "first-touch"
        loc.update(mode=args.placement,target_node=-1,observed_node=-1,query_errno=13)
        native.validate(args,stream_log(r,w,mem | dict(placement=loc)),True)

    def test_permutation(self):
        options = ["--pattern","strided","--source-seed","19","--source-order","mapped","--replay"]
        args = params(*options)
        self.assertEqual(native.prepare(args,LOCAL)[1][0][1]["HS_SOURCE_ORDER"],"2")
        self.assertEqual(native.signature(args)["source_order"],"mapped")
        for flags in (["--source-seed","0"],["--op","write"],["--split"],["--pattern","sorted"]):
            with self.assertRaises(ValueError):
                native.prepare(params(*options,*flags),LOCAL)
        with self.assertRaises(ValueError):
            native.prepare(params(*options[:-1]),LOCAL)

    def test_isolated_factor(self):
        for node,factor in ((False,"source_order"),(True,"source_node")):
            rows = abba(node)
            self.assertEqual(len(analyze(rows, factor)["blocks"]),2)
            rows[1]["A"]["results"][0]["memory"]["placement"] = placement(1)
            with self.assertRaises(ValueError):
                analyze(rows,factor)


if __name__ == "__main__":
    unittest.main()
