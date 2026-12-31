import csv
import json
from pathlib import Path
import tempfile
from unittest import TestCase
from unittest.mock import patch

from bw31_steps import CORE, digest, export, series


def fixture(i):
    doc = dict(label=i, drain_ns=13, samples=[
        dict(wall_ns=10, prepare_ns=1, onload_ns=3, write_ns=4, finish_ns=2, step=n,
             misses=n, omitted="private") for n in range(128)])
    row = dict(sha=digest(doc), wall_ns=1280, drain_ns=13, evidence=dict(inactive=[]))
    return doc, row


class TimeSeries(TestCase):
    def test_order_and_wait(self):
        d, r = fixture(1)
        values = list(series(d, r, 0))
        self.assertEqual([x[-1] for x in values], [None]*127 + [13])
        self.assertEqual(values[63][4], "seal")
        self.assertNotIn("private", str(values))
        d["samples"][5]["step"] = 4
        r["sha"] = digest(d)
        with self.assertRaisesRegex(Exception, "order"):
            list(series(d, r, 0))
        d["samples"][5]["step"] = 5
        with self.assertRaisesRegex(Exception, "source changed"):
            list(series(d, r, 0))

    def test_full_matrix(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rows = []
            for g in CORE:
                (root/g).mkdir()
            for i in range(54):
                d, r = fixture(i)
                (root/CORE[i % 5]/f"{i}.json").write_text(json.dumps(d))
                rows.append(r)
            with patch("bw31_steps.matrix", return_value=dict(rows=rows, missing_core=[])):
                export(root, root/"out", None)
            sizes = []
            for f in sorted((root/"out").glob("*.csv")):
                with f.open() as stream:
                    sizes.append(len(list(csv.DictReader(stream))))
            self.assertEqual(sizes, [4096, 2816])
