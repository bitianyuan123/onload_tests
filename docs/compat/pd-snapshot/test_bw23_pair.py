import csv
import json
import tempfile
import unittest
from dataclasses import asdict
from pathlib import Path
from unittest.mock import patch

import bw23_review as review
from bw20_linear import Shape, window_signatures
from bw20_runtime import Case
from test_bw20 import fixture


def identity(leg):
    arm = "abba"[leg]
    builds = {name: arm * 40 for name in ("DS_B089", "ONLOAD", "VLLM")}
    builds.update({k + "_diff": "c" * 64 for k in list(builds)})
    return dict(start=leg * 1000 + 1, stop=(leg + 1) * 1000, observed=False, builds=builds)


def runtime(leg):
    export = "packed" if leg in (0, 3) else "uva"
    doc = fixture(Case("hbm", 1, 16384, 64, 64, "fixed", 2027, 0, export=export))
    doc.update(identity(leg))
    return doc


def sdk(leg):
    threaded = leg in (1, 2)
    shape = Shape(4, 16384, 2027, 128, 128 if threaded else 256)
    k, n = len(shape.slices), shape.rows
    sample = dict(
        calls=[
            dict(rows=s, ns=600, cpu_ns=200, verify_ns=2, release_ns=0 if threaded else 2)
            for s in shape.slices
        ],
        waves=[dict(count=2, ns=800, cpu_ns=500, release_ns=5, peak=2, jobs=[[0, 600], [100, 700]])]
        if threaded
        else [],
        native=dict(
            batches=k,
            compact_plan_batches=k,
            completed=n,
            wrs=n,
            posts=k,
            rail_0_bytes=n * 656,
            bytes=n * 656,
            physical_index_batches=k,
            linear_plan_batches=k,
        ),
        sdk=dict(
            read_index_batches=k,
            read_index_pages=n,
            read_index_misses=n,
            read_index_bytes=n * 656,
            read_index_plan_ns=100,
            read_index_native_ns=400,
        ),
    )
    return dict(
        schema="bw20-linear-656",
        shape=asdict(shape),
        pid=leg + 1,
        admit_ns=1,
        build_ns=1,
        retire_ns=1,
        series_ns=900 * shape.windows,
        index_bytes=128,
        trace=window_signatures(shape)[0],
        diag_seconds=0,
        settings=dict(rails=1, PHYSICAL_INDEX=1, LINEAR_PLAN=1, PLAN_THREADS=1, WAVE=k, CONCURRENCY=2),
        samples=[sample] * shape.windows,
        session_peaks={"peak_active_reads": k},
        **identity(leg),
    )


class PairTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.paths = [self.root / name for name in ("A1", "B1", "B2", "A2")]
        for directory in self.paths:
            directory.mkdir()

    def write(self, docs, prefix="run"):
        for i, (leg, doc) in enumerate(zip(self.paths, docs, strict=True)):
            (leg / f"{prefix}-{i}.json").write_text(json.dumps(doc))

    def invoke(self, out, *options):
        with patch("sys.argv", ["review", *map(str, self.paths), "--out", str(self.root / out), *options]):
            review.main()

    def test_different_export_and_overlapping_windows(self):
        self.write(map(runtime, range(4)))
        self.write(map(sdk, range(4)), "linear")
        self.invoke("scores", "--score")
        with (self.root / "scores/trials.csv").open() as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 8)
        self.assertEqual(len({r["case"] for r in rows}), 2)
        row = next(r for r in rows if r["wave"] == "2")
        self.assertEqual(int(row["wall_ns"]), 800 * 128)
        self.assertEqual(int(row["summed_call_ns"]), 1200 * 128)
        self.assertEqual(float(row["cpu_us"]), 0.5)
        self.assertEqual(float(row["call_GBps"]), 256 * 656 / 800)
        with (self.root / "scores/abba.csv").open() as f:
            scored = list(csv.DictReader(f))
        data = next(r for r in scored if r["metric"] == "mean_us" and r["case"] == row["case"])
        self.assertAlmostEqual(float(data["median_B_over_A"]), 800 / 600)

    def test_require_four_aligned_independent_legs(self):
        docs = list(map(runtime, range(4)))
        self.write(docs)
        for legs in (self.paths[:3], [*self.paths[:3], self.paths[0]], self.paths[::-1]):
            with self.assertRaises(RuntimeError):
                review.collect(legs, True)
        for field, bad in (
            ("settings", {"HISPARSE_ASYNC_SEAL_DEPTH": "2"}),
            ("runtime_sha", "e" * 64),
            ("budget", {"gpu_mib": 1024}),
            ("builds", identity(0)["builds"]),
            ("case", dict(docs[2]["case"], export="auto")),
            ("observed", True),
            ("builds", {}),
        ):
            with self.subTest(field=field):
                self.write([*docs[:2], dict(docs[2], **{field: bad}), docs[3]])
                with self.assertRaises(RuntimeError):
                    review.collect(self.paths, True)
        self.write(docs)
        self.write(docs, "duplicate")
        with self.assertRaisesRegex(RuntimeError, "duplicate workload"):
            review.collect(self.paths, True)

    def test_diagnostics_stay_out_of_score(self):
        for k in (
            "HISPARSE_BW23_PROFILE",
            "DS_NATIVE_READ_PLAN_TRACE",
            "DS_NATIVE_READ_TRACE",
            "DS_URMA_POLL_STATS",
            "HISPARSE_BW23_DIAGNOSTIC",
            "DS_NATIVE_READ_QUEUE_STATS",
        ):
            with self.assertRaisesRegex(RuntimeError, "diagnostics"):
                review.inspect_runtime(dict(runtime(0), settings={k: "1"}), True)
        for key in ("pairs_digest", "post_drain"):
            with self.assertRaisesRegex(RuntimeError, "diagnostics"):
                review.inspect_runtime(dict(runtime(0), info={key: {}}), True)
        rec = sdk(1)
        for k in ("PROFILE", "TRACE", "PLAN_TRACE", "SCOPE", "POLL_STATS"):
            with self.assertRaisesRegex(RuntimeError, "diagnostics"):
                review.inspect_sdk(dict(rec, settings=dict(rec["settings"], **{k: 1})), True)
        rec["samples"][0]["native"]["profile_batches"] = 1
        with self.assertRaisesRegex(RuntimeError, "profiled"):
            review.inspect_sdk(rec, True)
        docs = [dict(runtime(i), observed=True) for i in range(4)]
        for doc in docs:
            doc["case"]["export"] = "packed"
        self.write(docs)
        self.invoke("inspection")
        self.assertFalse((self.root / "inspection/abba.csv").exists())

    def test_unproven_overlap_and_invalid_wave(self):
        doc = sdk(1)
        doc["session_peaks"]["peak_active_reads"] = 1
        with self.assertWarnsRegex(RuntimeWarning, "unproven"):
            self.assertEqual(review.inspect_sdk(doc, True)[0]["overlap_unproven"], 1)
        doc["samples"][0]["waves"][0]["ns"] = 599
        with self.assertRaisesRegex(RuntimeError, "concurrent timings"):
            review.inspect_sdk(doc, True)
