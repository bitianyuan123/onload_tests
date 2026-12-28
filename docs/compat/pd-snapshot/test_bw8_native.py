"""Protocol and accounting tests. No performance numbers are measured here."""
import copy
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import bw5_native as n
from bw7_abba import analyze
from test_bw5_native import CFG, params
from test_bw7_native import continuous, stream_log


def fixture(tail=2, order=0, template=True, db=2):
    a, r, w, mem = continuous()
    a.exclusive = True
    a.cqe_group, a.order_group, a.wqe_replay = tail, order, template
    a.private_provider, a.db_group = True, db
    r.update(exclusive=True, private_provider=True, order_group=order, cqe_group=tail,
             db_group=db, per_wr_status=not tail, wqe_replay=template)
    cqes = r["posts"]//tail if tail else r["wrs"]
    for data in (r,w):
        data.update(submit_calls=1024//db, cqes=cqes, inferred_wrs=r["wrs"]-cqes, lane_cqes=[cqes])
    r["encode_ns"] = int(template)
    if template:
        r.update(wqe_stats=dict(prepared=16384, wrs=114688, posts=3584//db, doorbells=3584//db,
                                wraps=112, rejected=0, deferred=0))
    return a,r,w,mem


class Exclusive(unittest.TestCase):
    def test_mode_gates(self):
        opts = ["--exclusive","--stream","--burst","4"]
        for flags in ("--cqe-group 2 --order-group 2","--cqe-group 32","--provider-perf",
                      "--route rtp","--op write","--dispatch provider","--split",
                      "--route port --paths b","--wqe-replay --db-group 8 --depth 64"):
            with self.subTest(flags=flags),self.assertRaises(ValueError):
                n.prepare(params(*opts,*flags.split()),CFG)
        for flags in ("--cqe-group 1","--order-group 4","--wqe-replay","--private-provider","--db-group 4"):
            with self.subTest(flags=flags),self.assertRaises(ValueError):
                n.prepare(params(*opts[1:],*flags.split()),CFG)
        a=params(*opts,"--chain","128","--cqe-group","2","--wqe-replay","--db-group","2")
        cfg=n.signature(a)
        for side in ("A","B"):
            a.side=side
            _,[(_,env)]=n.prepare(a,CFG)
            self.assertEqual((env["HS_WQE_REPLAY"],env["HS_BW8_EXCLUSIVE"],env["HS_DB_GROUP"],
                              env["HS_CQE_GROUP"]),("1","1","2","2"))
            self.assertNotIn("HS_BW8_PROVIDER_SO",env)
            self.assertEqual(cfg,n.signature(a))

    def test_private_library(self):
        with TemporaryDirectory() as folder,patch.object(n.subprocess,"run") as run:
            root=Path(folder)
            so=root/"lib/urma/liburma-udma.so"
            so.parent.mkdir(parents=True)
            so.write_bytes(b"fixture")
            record={name+"_sha256":hashlib.sha256(b"fixture").hexdigest()
                    for name in ("core","provider","stock_provider","patch")}
            (root/"manifest.json").write_text(json.dumps(record))
            env,identity=n.private_env(dict(bw8_provider=folder))
            self.assertTrue(run.call_args.kwargs["check"])
            self.assertIn("check",run.call_args.args[0])
            self.assertEqual(env["HS_BW8_PROVIDER_SO"],str(so))
            self.assertEqual(identity,record)
            so.write_bytes(b"other")
            with self.assertRaises(ValueError):
                n.private_env(dict(bw8_provider=folder))

    def test_exact_counts_and_rejections(self):
        a,r,w,m=fixture()
        logs=stream_log(r,w,m).replace("SPARSE_CONFIG ","SPARSE_CONFIG pt_version=131 ")
        rec=n.validate(a,logs,True)
        ag=n.combined([rec])
        self.assertEqual((ag["observed_cr"],ag["inferred_wrs"],ag["timed_template_doorbells"],
                          ag["wrs_per_doorbell"],ag["wrs_per_cr"]),(512,32256,512,64,64))
        for changes in (dict(cqes=511),dict(completed=511),dict(inferred_wrs=0),dict(lane_cqes=[511]),
                        dict(encode_ns=0),dict(submit_calls=1024),dict(private_provider=False),dict(exclusive=False),dict(per_wr_status=True),
                        dict(wqe_stats=None),dict(cqe_group=1),dict(wqe_replay=False)):
            with self.subTest(changes=changes),self.assertRaises(ValueError):
                n.validate(a,stream_log(r|changes,w,m),True)
        for key in ("prepared","doorbells","wrs","deferred","rejected","posts"):
            bad=copy.deepcopy(r)
            bad["wqe_stats"][key]+=1
            with self.assertRaises(ValueError):
                n.validate(a,stream_log(bad,w,m),True)
        with self.assertRaises(ValueError):
            n.validate(a,stream_log(r,w|dict(cqes=32768),m),True)
        with self.assertRaises(ValueError):
            n.validate(continuous()[0],logs,True)

    def test_order_and_template_controls(self):
        for tail,order,template,db in ((0,0,False,1),(2,0,False,4),(0,2,False,1),(2,0,False,1),(0,0,True,8),(0,2,True,4)):
            a,r,w,m=fixture(tail,order,template,db)
            actual=n.combined([n.validate(a,stream_log(r,w,m),True)])
            self.assertEqual("timed_template_doorbells" in actual,template)
            self.assertEqual(actual["wrs_per_cr"],64 if tail else 1)

    def test_abba_checks_library_and_order(self):
        rows=[]
        for i,arm in enumerate("ABBAABBA"):
            a,r,w,m=fixture(0,2) if arm=="A" else fixture()
            result=dict(r,memory=m,begin_monotonic_ns=i*500,end_monotonic_ns=i*500+120,active_ports=0,enabled_ports=0)
            peer=dict(binary_sha256="b",results=[result])
            rows.append(dict(config=n.signature(a)|dict(trial=i+1),aggregate=n.combined([(r,[w])]),
                             coverage=dict(sustained=True),A=peer|dict(private_build={"hash":"same"}),B=peer))
        self.assertEqual(analyze(rows,"notification")["settings"],dict(A="each",B="tail"))
        with self.assertRaises(ValueError):
            analyze(rows,"cqe_group")
        bad=copy.deepcopy(rows)
        bad[1]["config"]["cqe_group"]=4
        with self.assertRaises(ValueError):
            analyze(bad,"notification")
        rows[1]["A"]["private_build"]["hash"]="other"
        with self.assertRaises(ValueError):
            analyze(rows,"notification")


if __name__=="__main__":
    unittest.main()
