"""No hardware or perf privileges required."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import bw11_counters as bc


UB = """ubctl_id: 0
chip_id: 1
die_id: 1
port_count: 1
port_id: 0x4
port_type: ub
link_status: up
ubctl_id: 1
chip_id: 0
die_id: 1
port_count: 2
port_id: 0x4
port_type: ub
link_status: up
port_id: 0x6
port_type: ub
link_status: down
total ubctl count: 2
"""
NL = """ub_umoc_ctph_cnt(TX): 0x1a
ub_umoc_ntph_cnt(TX): 0x0
ub_umoc_ctph_cnt(RX): 0xA1
ub_umoc_ntph_cnt(RX): 9
"""
EVENT = "ummu_pmcg_0/tbu_tlb_cache_hit_rate/"
REQUESTED = {EVENT: 0x20}


def sample(begin, end, count):
    values = bc.read_stat(f"{count};;{EVENT};4;100.00;;", REQUESTED)
    return dict(begin=[begin,begin+1000],end=[end,end+1000],values=values)


def report(side, mode="clear"):
    p = bc.port_options(bc.parse_ubctl(UB), "nl", False)
    doc = dict(schema=1, side=side, status="complete", trial=61002, session="session", module="nl",
               port_options=p, semantics=mode, snapshots=[], begin=[150,1150], end=[290,1290],
               workload=dict(issuer=side=="A", shape_sha256="ok",log_sha256="test"), pmu={})
    if side == "A":
        doc["workload"]["windows"]=[dict(begin=[175,1175],end=[265,1265]),dict(begin=[180,1180],end=[250,1250])]
    for i,v in enumerate((99999,10,500,20) if mode=="clear" else (100,110,610,630)):
        t = [0,100,300,400][i]
        doc["snapshots"].append({k:dict(begin=[t,t+1000], end=[t,t+1000],
                                        values={field:v for field in bc.FIELDS["nl"]}) for k in p})
    return doc


class CounterTests(unittest.TestCase):
    def test_user_ubctl_format(self):
        p = bc.port_options(bc.parse_ubctl(UB), "nl", False)
        self.assertEqual(p["0/1/4"], ["-c","0","-d","1","-m","nl","-p","4","-f","pkt_stats"])
        self.assertEqual(len(p),2)
        self.assertNotIn("-f",bc.port_options(bc.parse_ubctl(UB),"nl",True)["1/1/4"])
        self.assertEqual(bc.counters(NL,bc.labels("nl")),dict(rx_ctph=161,tx_ctph=26,rx_ntph=9,tx_ntph=0))
        for bad in [NL.replace("0x1a","<hex>"),NL+NL,NL.replace("0xA1","-1")]:
            with self.assertRaises(ValueError):
                bc.counters(bad,bc.labels("nl"))

    def test_explicit_selector_subset(self):
        up = bc.parse_ubctl(UB)
        key = "1/1/4"
        self.assertEqual(bc.port_options(up, "nl", False)[key][3], "0")
        self.assertEqual(bc.port_options(up, "nl", False, "die")[key][3], "1")
        for selected in ([], [key,key], ["0/1/6"], ["0/0/4"], ["-1"]):
            with self.assertRaises(ValueError):
                bc.port_options(up, "nl", False, "die", selected)
        a,b = report("A"), report("B")
        for doc in (a, b):
            doc.update(schema=2, up_ports={k:up[k] for k in bc.active(up)}, ubctl_d="die", full_nl=True,
                       port_options=bc.port_options(up, "nl", True, "die", [key]))
            for snap in doc["snapshots"]:
                del snap["0/1/4"]
        result = bc.compare(a,b)
        self.assertEqual(result["coverage"]["A"],dict(selected=[key],excluded=["0/1/4"],scope="partial",ubctl_d="die"))
        self.assertEqual(result["observed"]["B"][key]["tx_ctph"],[460,480])
        self.assertEqual(result["counts"],{})
        self.assertEqual(set(bc.compare(a,b,links={key:key})["counts"]),{key+"="+key})
        b["ubctl_d"]="controller"
        with self.assertRaises(ValueError):
            bc.compare(a,b)

    def test_issued_wr_denominator(self):
        flow = dict(wrs=536870912,completed=536870912,steps=65536,warmup_steps=4,postflight_steps=1)
        self.assertEqual(bc.posted_wrs([flow])["full"],536911872)
        self.assertEqual(bc.posted_wrs([flow|dict(bank_validation_steps=2)])["full"],536928256)
        resident = dict(wrs=4194304,completed=4194304,steps=128,warmup_steps=4,postflight_steps=4)
        totals = bc.posted_wrs([resident]*4)
        self.assertEqual(totals,dict(timed=16777216, warmup=524288, postflight=524288,
                                     bank_validation=0, full=17825792))
        for bad in (dict(steps=0),dict(steps=7),dict(warmup_steps=-1),dict(completed=1)):
            with self.assertRaises(ValueError):
                bc.posted_wrs([flow|bad])

    def test_custom_labels(self):
        layout=dict(tx_pkt="data_pkt(TX)",rx_pkt="data_pkt(RX)",tx_flit="f_tx",rx_flit="f_rx")
        values=bc.counters("data_pkt(TX): 12\ndata_pkt(RX): 100\nf_tx=0x15\nf_rx=22\n",bc.labels("dl",layout))
        self.assertEqual(values["tx_flit"],21)
        with self.assertRaises(ValueError):
            bc.labels("dl",layout|dict(tx_pkt="data_pkt_rx"))

    def test_clear_and_cumulative(self):
        for mode in ("clear","cumulative"):
            rates=bc.port_report(report("A",mode))["0/1/4"]["rx_ctph"]
            self.assertEqual((rates["workload"]["count"],rates["net_min"],rates["net_max"]),(500,460,480))
        with self.assertRaises(ValueError):
            bc.port_report(report("B")|dict(semantics="cumulative"))

    def test_filtered_coverage(self):
        for issue in ("snap","port","interval","mode","trial","shape"):
            with self.subTest(issue=issue), self.assertRaises(ValueError):
                a,b=report("A"),report("B")
                if issue=="snap":
                    b["snapshots"].pop(0)
                elif issue=="port":
                    b["snapshots"][2].pop("0/1/4")
                elif issue=="interval":
                    a["begin"][0]=50
                elif issue=="mode":
                    a["semantics"]="unknown"
                elif issue=="trial":
                    a["trial"]=5
                else:
                    b["workload"]["shape_sha256"]="bad"
                bc.compare(a,b)

    def test_calibrated_mapping_only(self):
        a,b=report("A"),report("B")
        b["snapshots"][2]["1/1/4"]["values"]["tx_ctph"]+=150
        result=bc.compare(a,b)
        self.assertEqual(set(result["counts"]),{"all"})
        self.assertEqual(result["counts"]["all"]["rx_ctph"]["gap"],110)
        mapping={"0/1/4":"1/1/4","1/1/4":"0/1/4"}
        result=bc.compare(a,b,links=mapping)
        self.assertEqual(result["counts"]["0/1/4=1/1/4"]["rx_ctph"]["gap"],130)
        with self.assertRaises(ValueError):
            bc.compare(a,b,links={"0/1/4":"1/1/4"})

    def test_hit_rate_and_multiplexing(self):
        raw=f"99;;{EVENT};1000000;100.00;;\n"
        self.assertEqual(bc.read_stat(raw, REQUESTED)[EVENT]["hit_pct"],99)
        self.assertIsNone(bc.read_stat("0"+raw[2:],REQUESTED)[EVENT]["hit_pct"])
        for corrupt in (raw+raw,"",raw.replace("100.00","99.92"),"101"+raw[2:],"<not counted>"+raw[2:]):
            with self.assertRaises(ValueError):
                bc.read_stat(corrupt,REQUESTED)
        with TemporaryDirectory() as tmp:
            event=Path(tmp)/"ummu_pmcg_0/events/tbu_tlb_cache_hit_rate"
            event.parent.mkdir(parents=True)
            event.write_text("event=0x00000020\n")
            self.assertEqual(bc.events("0","tbu_tlb_cache_hit_rate",Path(tmp)), REQUESTED)

    def test_pmgs_require_containment(self):
        a,b=report("A"),report("B")
        pmu=dict(events=REQUESTED, idle_before=sample(30,70,0),idle_after=sample(370,390,0),
                 samples=[sample(177,190,32),sample(193,232,44),sample(237,255,63)])
        a["pmu"]=b["pmu"]=pmu
        r=bc.compare(a,b)["ummu"]
        self.assertEqual(r["A"]["hit_pct"][EVENT],[44])
        self.assertEqual(r["B"]["status"],"clock_bound_required")
        self.assertEqual(bc.compare(a,b,.00001)["ummu"]["B"]["eligible"],[1])
        self.assertEqual(bc.compare(a,b,.00002)["ummu"]["B"]["eligible"],[])
        pmu["samples"][1]["end"][1]+=2000000
        self.assertEqual(bc.compare(a,b,0)["ummu"]["B"]["status"],"clock_discontinuity")

    def test_no_reads_without_authority(self):
        with TemporaryDirectory() as tmp, patch.object(bc,"query") as run:
            local=Path(tmp)/"inventory"
            local.write_text(UB)
            args=["capture","--side","A","--session","session","--trial","123","--module","nl","--semantics","clear"]
            with redirect_stdout(io.StringIO()) as out:
                bc.main(args+["--inventory",str(local),"--","false"])
            self.assertEqual(json.loads(out.getvalue())["status"],"preview")
            with redirect_stdout(io.StringIO()) as out:
                bc.main(args+["--inventory",str(local),"--ubctl-d","die","--ports","1/1/4","--","false"])
            preview = json.loads(out.getvalue())
            self.assertEqual(preview["coverage"]["scope"],"partial")
            self.assertEqual(preview["port_options"]["1/1/4"][3],"1")
            with self.assertRaises(ValueError):
                bc.main(args+["--run","--","false"])
            run.assert_not_called()

    def test_paired_replay(self):
        with TemporaryDirectory() as tmp, patch.object(bc,"events",return_value=REQUESTED),redirect_stdout(io.StringIO()):
            root=Path(tmp)
            ub=root/"ubctl"
            ub.write_text('#!/bin/sh\nif [ "$1" = ls ]; then cat <<EOF\n'+UB+'EOF\nelse cat <<EOF\n'+NL+'EOF\nfi\n')
            perf=root/"perf"
            perf.write_text('#!/bin/sh\nsleep .04\necho "99;;'+EVENT+';40000000;100.00;;" >&2\n')
            ub.chmod(0o700)
            perf.chmod(0o700)
            cfg=dict(trial=42,op="read",paths="u0",tool="sparse",bytes=584)
            import textwrap
            emit=textwrap.dedent("""
                import json,pathlib,time,sys
                dest=pathlib.Path(sys.argv[1])
                d=json.loads(sys.argv[2])
                dest.mkdir()
                row=d['results'][0]
                row.update(begin_monotonic_ns=time.monotonic_ns(),begin_wall_ns=time.time_ns())
                time.sleep(.19)
                row.update(end_monotonic_ns=time.monotonic_ns(),end_wall_ns=time.time_ns())
                (dest/'summary.json').write_text(json.dumps(d))
            """)
            for side in ("A","B"):
                summary=dict(config=cfg,shape_sha256=bc.digest(cfg),issuer=side=="A",status="local_complete",
                             flows=1,side=side,results=[dict(final_verified=True,backend="urma",trial=42,
                                                            wrs=128,completed=128,steps=8,warmup_steps=4,postflight_steps=1)])
                bc.main(["capture","--side",side,"--session","e","--trial","42","--idle",".1","--module","nl",
                         "--semantics","clear","--out",str(root/side),"--run","--exclusive-counters",
                         "--perf",str(perf),"--ubctl",str(ub),"--raw-root",str(root),"--",sys.executable,
                         "-c",emit,str(root/("t42-"+side)),json.dumps(summary)])
            response=bc.compare(*[json.loads((root/s).read_text()) for s in ("A","B")])
            self.assertEqual(response["posted_wrs"]["full"],208)
            self.assertEqual(response["coverage"]["A"]["scope"],"all")
            self.assertEqual(set(response["counts"]),{"all"})
            self.assertEqual(response["ummu"]["A"]["status"],"contained")
            self.assertEqual(response["ummu"]["B"]["status"],"clock_bound_required")


if __name__ == "__main__":
    unittest.main()
