"""Exercise all BW14 floor arms, checking WR/doorbell geometry and both endpoints."""
import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

import bw5_native as native
from bw9_matrix import plan
from bw14_floor import ARMS, options, parser
import bw14_multi


def cases():
    for name in ARMS:
        yield [name]
        if name.startswith(("aiv", "pull")):
            yield [name,"--tail-only"]


class Floor(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cfg = dict(paths=dict(u0=["udma0",0],u2=["udma2",0]),
                        path_cpus=dict(u0=[0,1],u2=[2,3]))
        path = Path(tmp.name)/"test.json"
        path.write_text(json.dumps(self.cfg))
        self.env = dict(PROBE="/bin/probe",RAW=tmp.name,CFG_RAW=str(path),PORT="31001",PRIORITY="6",SIDE="A")

    def args(self, paths, arm, *flags):
        return parser().parse_args([paths, arm[0], "1", *arm[1:], *flags])

    def test_preview(self):
        for paths in ("u0","u0,u2"):
            for arm in cases():
                with self.subTest(paths=paths,arm=arm):
                    a = self.args(paths,arm)
                    records = []
                    for side in ("A","B"):
                        text = io.StringIO()
                        with contextlib.redirect_stdout(text):
                            bw14_multi.main(options(a,self.env | dict(SIDE=side)))
                        records.append(json.loads(text.getvalue()))
                    self.assertEqual(records[0]["shape_sha256"],records[1]["shape_sha256"])
                    self.assertEqual(records[0]["global_shape"]["rows"],8192)
                    self.assertEqual(records[0]["config"]["depth"],4096)
                    if arm[0].startswith("db"):
                        self.assertEqual(records[0]["config"]["db_group"],int(arm[0][-1]))

    def test_reject_partial(self):
        for params in (["--depth","2048"],["--rows","4096"],["--tail-only"]):
            with self.assertRaises(ValueError):
                options(self.args("u0,u2",["db8"],*params),self.env)

    @unittest.skipUnless(os.getenv("HS_BW10_TEST_BIN"),"compiled RAM probe required")
    def test_probe(self):
        for paths in ("u0","u0,u2"):
            for arm in cases():
                with self.subTest(paths=paths,arm=arm):
                    opts = options(self.args(paths,arm,"--slots","32768","--steps","3"),self.env)
                    args = plan(opts[:opts.index("--workers")] + opts[opts.index("--workers")+2:])
                    _, streams = native.prepare(args,self.cfg)
                    env = streams[0][1]
                    env.pop("HS_CPUS",None)
                    env.pop("HS_PLACE_CPU",None)
                    env["HS_CHAIN"] = str(args.chain)
                    if args.private_provider:
                        env["HS_BW8_PROVIDER_SO"] = "/mock"
                    output = subprocess.check_output([os.environ["HS_BW10_TEST_BIN"],"read","ok"],env=env,text=True,timeout=15)
                    result, = [json.loads(l.split(" ",1)[1]) for l in output.splitlines() if l.startswith("SPARSE_RESULT ")]
                    native.verification(result,args)
                    self.assertEqual(result["wrs"],args.steps*args.rows*args.burst)
                    if args.exclusive:
                        windows = [json.loads(l.split(" ",1)[1]) for l in output.splitlines() if l.startswith("SPARSE_STREAM ")]
                        native.group_accounting(args,result,windows,
                                                [args.rows*i//args.jettys//args.chain for i in range(args.jettys+1)])


if __name__ == "__main__":
    unittest.main()
