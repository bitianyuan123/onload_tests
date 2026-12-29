"""Check the same probe in a single thread group and independent processes."""
import contextlib
import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

import bw14_multi as multi
from bw9_sync import aligned_windows, configure


class Plans(unittest.TestCase):
    def test_preview(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = root/"paths.json"
            cfg.write_text(json.dumps(dict(paths=dict(u0=["udma0",0],u1=["udma0",1],u2=["udma1",0]),
                                            path_cpus=dict(u0=[0,1],u1=[2,3],u2=[4,5]))))
            cfg.chmod(0o600)
            for paths in ("u0,u1","u0,u2"):
                stamps = set()
                for side in ("A","B"):
                    for workers in ("single","split"):
                        opts = ["--root",tmp,"--config",str(cfg),"--probe","/bin/true","--trial","77","--paths",
                                paths,"--mode","stream","--threads","4","--queues","8","--depth","4096",
                                "--port","28701","--priority","0","--workers",workers,"--side",side,"--plan-only"]
                        out = io.StringIO()
                        with contextlib.redirect_stdout(out):
                            multi.main(opts)
                        row = json.loads(out.getvalue())
                        stamps.add(row["shape_sha256"])
                        self.assertEqual(row["local_processes"],1 if workers=="single" else 2)
                        self.assertEqual(row["device_groups"],[0,int(paths=="u0,u2")])
                        self.assertEqual(row["buffer_per_process"]*row["local_processes"],row["total_registered_bytes"])
                self.assertEqual(len(stamps),1)
            for more in (["--no-align"],["--op","write"],["--perf","record"]):
                with self.assertRaises(ValueError):
                    multi.main(opts + more)
            self.assertEqual(list(root.iterdir()),[cfg])

    def test_no_double_count(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for i in range(2):
                (root/f"local-{i}.log").write_text(
                    f"SPARSE_CONTEXT pid=80 tid={i+1} cpu_begin={10+i} cpu_end={110+i} device={i}\n")
            info = multi.identify(root,2,True)
            self.assertEqual(info["joint_process_cpu_ns"],101)
            with self.assertRaises(ValueError):
                multi.confirm(root,dict(info,local_processes=2,issuer=True,flows=2))
            (root/"local-1.log").write_text((root/"local-0.log").read_text())
            with self.assertRaises(ValueError):
                multi.identify(root,2,True)


@unittest.skipUnless(os.environ.get("HS_BW14_MOCK"),"needs compiled BW14 mock")
class NativeContexts(unittest.TestCase):
    def execute(self,workers,fault="ok",shared=False,template=False):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            cpus = sorted(os.sched_getaffinity(0))
            streams = []
            args = SimpleNamespace(out=root,tool="sparse",op="read")
            env = dict(HS_JETTYS="2",HS_ISSUERS="1",HS_STEPS="16",HS_BURST="2",HS_REPLAY="1",
                       HS_STREAM="1",HS_REUSE="1",HS_ROWS="1024",HS_DEPTH="512",HS_CHAIN="128",
                       HS_WINDOWS="1",HS_MEMORY="1",HS_SLOTS="4096",HS_STRIDE="584",HS_SOURCE_SEED="2027",
                       HS_POLL="64",HS_BW8_EXCLUSIVE="1",HS_CQE_GROUP="2",HS_QUEUE_STATS="1")
            if shared:
                env.update(HS_SHARED_JFC="1",HS_SCHEDULE="1",HS_DEPTH="1024")
            if template:
                env.update(HS_WQE_REPLAY="1",HS_DB_GROUP="2")
            for i in range(2):
                cmd = ["taskset","-c",str(cpus[i%len(cpus)]),os.environ["HS_BW14_MOCK"],"read",fault if i else "ok"]
                streams.append((cmd,env.copy()))
            configure(args,streams,True)
            runner = multi.Launcher(workers)
            runner.devices = [0,1]
            procs = []
            paths = [root/f"local-{i}.log" for i in range(2)]
            try:
                runner.launch(args,streams,paths,procs)
                for i,p in enumerate(procs):
                    rc = p.wait(timeout=20)
                    if fault!="ok":
                        self.assertNotEqual(rc,0)
                        self.assertIn("SPARSE_FAILURE",(root/f"native-{i}.log").read_text())
                        return
                    self.assertEqual(rc,0,(root/f"native-{i}.log").read_text())
            finally:
                for p in procs:
                    if p.poll() is None:
                        p.kill()
                        p.wait()
            info = multi.identify(root,2,True)
            self.assertEqual(info["local_processes"],len(procs))
            self.assertEqual(info["process_model"],workers)
            for path in paths:
                rows = [json.loads(line.split(" ",1)[1]) for line in path.read_text().splitlines()
                        if line.startswith("SPARSE_RESULT ")]
                self.assertEqual(len(rows),1)
                r, = rows
                self.assertEqual(r["backend"],"cpu_mock")
                self.assertEqual(r["wrs"],32768)
                self.assertTrue(r["final_verified"])
                self.assertEqual(r["cqes"],128)
                self.assertEqual(r["shared_jfc"],shared)
                self.assertEqual(r["wqe_replay"],template)
            timed = aligned_windows(root,dict(stream=True,rows=1024,steps=16,burst=2,bytes=584),2,True)
            if len(cpus)>1:
                self.assertGreater(timed["overlap"],0)
            self.assertEqual(timed["useful_bytes"],38273024)

    def test_native(self):
        self.execute("single")
        self.execute("split")
        self.execute("single",shared=True)
        self.execute("single",template=True)

    def test_abort_whole_group(self):
        self.execute("single","partial")
        self.execute("single","error")


if __name__ == "__main__":
    unittest.main()
