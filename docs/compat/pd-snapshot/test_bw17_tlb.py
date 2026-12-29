import unittest

from bw17_pages import parser, plans
from bw17_tlb import mappings, model, warm_misses
from test_bw14_memory import document
import bw14_memory as mem


class TlbTest(unittest.TestCase):
    def test_map_histogram(self):
        report = """:BW17_MAP_READY:
:BW17_MAP_END:
@calls[4096]: 2
@mapped_bytes[4096]: 40960
@successful[4096]: 2
@registrations: 2
@finished: 2
"""
        self.assertEqual(mappings(report)["mapped_units"],{4096:10})
        for bad in (report+"@invalid: 1",report+"Lost 1 events",report.replace("40960","1"),
                    report.replace("@finished: 2","@finished: 0"),report.replace("@calls[4096]: 2","@calls[4096]: 1")):
            with self.assertRaises(ValueError):
                mappings(bad)

    def test_lru(self):
        self.assertEqual(warm_misses([1,2,3],2),3)
        self.assertEqual(warm_misses([1,2,3],3),0)
        args=parser().parse_args("u0 1 bucket --page-kib 4 --span-mib 1024 --reg-mib 2048".split())
        random,bucket = [model(r["argv"]) for r in list(plans(args))[:2]]
        self.assertEqual(random["by_page_kib"][1048576]["distinct"],1)
        self.assertEqual(bucket["by_page_kib"][4]["serial_lru_misses"][1024],2048)
        self.assertGreater(random["by_page_kib"][4]["serial_lru_misses"][1024],2048)

    def test_thp_coverage(self):
        def pair(i,n):
            a,b=document("A",i),document("B",i)
            for r in a,b:
                r["run"]["config"]["source_thp"]="on" if n else "off"
            b["run"]["memory"][0].update(vma_kib=1<<18,vma_anon_huge_kib=n,has_anon_huge=1,
                thp_coverage="none" if not n else "full",thp_policy=2 if n else 1)
            return mem.pair(a,b,1)
        self.assertEqual(mem.compare(pair(1,0),pair(2,1<<18),"source_thp")["levels"],["off","on"])
        with self.assertRaises(ValueError):
            mem.compare(pair(1,0),pair(2,1<<17),"source_thp")

class SysfsTest(unittest.TestCase):
    def test_policy(self):
        from pathlib import Path
        import tempfile
        import bw17_vm as vm
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as tmp:
            d=Path(tmp)
            original=Path.write_text
            knob=vm.policy_path(d,"shmem_enabled")
            knob.parent.mkdir(parents=True)
            knob.write_text("always advise [never]")
            boot=d/"sys/kernel/random/boot_id"
            boot.parent.mkdir(parents=True)
            boot.write_text("boot")
            def apply(self,text):
                assert self==knob
                return original(self," ".join("["+k+"]" if k==text.strip() else k for k in ("always","advise","never")))
            rec=d/"state"
            with patch.object(Path,"write_text",apply):
                plan=vm.set_thp("shmem_enabled","advise",None,d,d)
                self.assertFalse(rec.exists())
                self.assertEqual(vm.set_thp("shmem_enabled","advise",rec,d,d),plan)
                self.assertEqual(vm.policy(d,"shmem_enabled","never"),"advise")
                with self.assertRaises(FileExistsError):
                    vm.set_thp("shmem_enabled","never",rec,d,d)
                knob.write_text("always")
                with self.assertRaises(ValueError):
                    vm.restore(plan,d,d)
                knob.write_text("advise")
                self.assertEqual(vm.restore(plan,d,d),{"shmem_enabled":"never"})
                with self.assertRaises(ValueError):
                    vm.set_thp("enabled","always",rec,d,d)
