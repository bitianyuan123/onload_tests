import dataclasses
import json
import unittest
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
from hisparse_onload import ops, row_batch
from hisparse_onload.layout import RowLayout
from hisparse_onload.resident import ResidentSource

import bw20_sdk
from bw20_report import audit, metrics
from bw20_runtime import GROUPS, cases, trace
from bw20_sources import placement


class IndexedPipeline(unittest.TestCase):
    def issue(self, fail=None, dup=False, workers=0):
        record = []
        layout = RowLayout.linear(64, 1)
        releases = []

        class Job:
            def __init__(self, n):
                self.n = n

            def wait(self):
                record.append(("wait", self.n))
                if fail == "drain" and self.n == 0:
                    raise ops.DrainError("stream")

        def read(tx, slots, *args):
            n = int(slots[0, 0])
            record.append(("read", n))
            if fail == "read" and n == 300:
                raise TimeoutError()
            if fail == "decline" and n >= 300:
                return None
            if fail == "limit" and len(slots) > 256:
                return None
            return SimpleNamespace(
                n=n,
                view=b"x" * len(slots),
                indexed_count=len(slots),
                indexed_pages=1,
                copied=len(slots),
                spans=np.zeros((len(slots), 3), np.int64),
            )

        tx = SimpleNamespace(
            profile=False,
            native_index=True,
            indexed_pairs=True,
            ds_map_bytes=0,
            ds_map_required=False,
            mapped=False,
            store=SimpleNamespace(window_bytes=10000),
            index_chunk=300,
            index_stages=2,
            _release_read=lambda lease: releases.append(lease.n),
        )
        if workers:
            from concurrent.futures import ThreadPoolExecutor

            tx.index_readers = ThreadPoolExecutor(workers)
            self.addCleanup(tx.index_readers.shutdown)
            tx.index_min_windows = 2
        rows = np.repeat(np.arange(700, dtype=np.int32)[:, None], 2, axis=1)
        if dup:
            rows[-1, 1] = rows[0, 1]

        def copy(view, target, src, dst, pairs, **kwargs):
            return Job(int(pairs[0, 0]))

        self.record, self.releases = record, releases
        with patch.object(row_batch, "_indexed", read), patch.object(ops, "gather_rows", copy):
            self.assertTrue(row_batch.gather(tx, rows, [(bytearray(768), layout)], None, None, layout, [{}]))

    def test_pipeline_and_split(self):
        self.issue()
        self.assertEqual(
            self.record,
            [("read", 0), ("read", 300), ("wait", 0), ("read", 600), ("wait", 300), ("wait", 600)],
        )
        self.assertEqual(self.releases, [0, 300, 600])
        self.issue("limit")
        self.assertEqual(self.releases, [0, 150, 300, 450, 600])

    def test_read_error_and_decline(self):
        for why, error in (("read", TimeoutError), ("decline", RuntimeError)):
            with self.assertRaises(error):
                self.issue(why)
            self.assertEqual(self.releases, [0])
        with self.assertRaises(ValueError):
            self.issue(dup=True)
        self.assertEqual(self.record, [])

    def test_quarantine_does_not_skip_sibling(self):
        with patch.object(ops, "_quarantined", []):
            with self.assertRaises(ops.DrainError):
                self.issue("drain")
            self.assertEqual(self.releases, [300])
            self.assertEqual([v.n for v in ops._quarantined], [0])

    def test_concurrent_order_release_and_faults(self):
        self.issue(workers=2)
        self.assertEqual([v for stage, v in self.record if stage == "wait"], [0, 300, 600])
        self.assertCountEqual(self.releases, [0, 300, 600])
        self.issue("limit", workers=2)
        self.assertCountEqual(self.releases, [0, 150, 300, 450, 600])
        with self.assertRaises(TimeoutError):
            self.issue("read", workers=2)
        self.assertIn(0, self.releases)
        self.assertCountEqual(self.releases, [n for task, n in self.record if task == "read" and n != 300])
        with patch.object(ops, "_quarantined", []):
            with self.assertRaises(ops.DrainError):
                self.issue("drain", workers=2)
            self.assertCountEqual(self.releases, [n for task, n in self.record if task == "read" and n != 0])
            self.assertEqual([v.n for v in ops._quarantined], [0])
        with self.assertRaises(ValueError):
            self.issue(dup=True, workers=2)
        self.assertFalse(self.record)

    def test_stripe_covers_tail(self):
        for count in (257, 511, 513, 777, 10002, 20000):
            rows = np.arange(count * 2).reshape(-1, 2)
            for chunk in (128, 257, 4096):
                for width in (1, 16, 61, 128):
                    result, limit = row_batch._stripe(rows, chunk, width)
                    self.assertTrue(0 < limit <= chunk)
                    self.assertTrue(np.array_equal(result[np.argsort(result[:, 0])], rows))


class Residency(unittest.TestCase):
    def test_route_and_unpublished_rows(self):
        fake = SimpleNamespace(page_rows=64, row_bytes=656, num_pages=9, layout="linear", guard=object())
        source = ResidentSource(
            fake,
            fake,
            local_blocks=[False] + [True] * 4 + [False] * 4,
            cache=SimpleNamespace(nbytes=64 * 656),
        )
        parent = type("Parent", (), {"size": 64 * 656})()
        refs = [SimpleNamespace(parent=parent, offset=0, size=64 * 656)]
        with self.assertRaises(ValueError):
            source.bind(1, refs, SimpleNamespace(addresses=[4096], closed=False, refs=("q",)))
        source.bind(1, refs, SimpleNamespace(addresses=[4096], closed=False, refs=(parent,)))
        source.bind_cache(5, 0, 1)
        shm, cached, local, remote = source.split([[65, 1], [258, 2], [323, 3], [512, 4]], 8)
        self.assertEqual(shm.tolist(), [[4096 + 656, 656, 656]])
        self.assertEqual(cached.tolist(), [[3 * 656, 3 * 656, 656]])
        self.assertEqual(local.tolist(), [[258, 2]])
        self.assertEqual(remote.tolist(), [[512, 4]])
        with self.assertRaises(ValueError):
            source.mirror(None, [(0, 64, 1)])
        for rows in ([[65, 4], [321, 4]], [[9 * 64, 0]], [[-1, 0]], [[64, 9]]):
            with self.assertRaises(ValueError):
                source.split(rows, 8)

    def test_matrix(self):
        for name in GROUPS:
            grid = cases(name)
            self.assertTrue(grid)
            for trial in grid:
                self.assertGreater(trial.footprint()["hbm"], 0)
            for trial in {r.pattern: r for r in grid}.values():
                for i, batch in enumerate(trace(dataclasses.replace(trial, batch=4))):
                    self.assertTrue(np.min(batch) >= 0 and np.max(batch) <= trial.context + i)
                    self.assertTrue(np.diff(np.sort(batch), axis=1).all())
                self.assertEqual(i, 127)
        self.assertEqual([len(placement(256, p, 1)) for p in (0, 25, 50, 75, 100)], [0, 64, 128, 192, 256])
        self.assertTrue(placement(256, 25, 1) < placement(256, 50, 1))

    def test_pairing(self):
        from bw20_review import paired

        pair = [{"settings": dict(bw20_sdk.ARMS[k], CHAIN=64), "trace": 123} for k in ("base", "full")]
        paired(pair, ["base", "full"], ["trace"])
        for item in ({"CHAIN": 128}, {"CQ_FOLD": 0}):
            trial = [pair[0], dict(pair[1], settings=dict(pair[1]["settings"], **item))]
            with self.assertRaises(ValueError):
                paired(trial, ["base", "full"], ["trace"])
        with self.assertRaises(ValueError):
            paired([pair[0], dict(pair[1], trace=45)], ["base", "full"], ["trace"])

    def test_ledger(self):
        c = cases("smoke")[0]
        doc = fixture(c)
        self.assertEqual(metrics(doc, c)["hits"], 1)
        doc["samples"][27]["wall_ns"] += 1
        with self.assertRaises(ValueError):
            metrics(doc, c)
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaisesRegex(ValueError, "missing"):
                audit([c], root, "batch")
            (root / (c.key() + ".json")).write_text(json.dumps(fixture(c)))
            audit([c], root, "batch")
            self.assertIn("<svg", (root / "batch.html").read_text())

    def test_sdk_arms(self):
        for group in bw20_sdk.GRIDS:
            rows = []
            for i, t in enumerate(bw20_sdk.matrix(group, "full", 128)):
                rows.append(
                    dict(
                        dataclasses.asdict(t),
                        settings="x",
                        trace=t.shape,
                        start=i * 2,
                        end=i * 2 + 1,
                        wr=1,
                        posts=1,
                        p50_us=1,
                        p99_us=2,
                        cpu_us=3,
                        plan_us=4,
                        native_us=5,
                        logical_GBps=6,
                    )
                )
            bw20_sdk.compare(rows, group)
            rows[1]["trace"] = "changed"
            with self.assertRaises(ValueError):
                bw20_sdk.compare(rows, group)


def fixture(c):
    digest = sha256()
    samples = []
    for i, batch in enumerate(trace(c)):
        digest.update(batch)
        samples.append(
            {
                "step": i,
                "wall_ns": 4,
                "cpu_ns": 2,
                "process_cpu_ns": 2,
                "prepare_ns": 1,
                "onload_ns": 1,
                "write_ns": 1,
                "finish_ns": 1,
                "gpu_prepare_ns": 1,
                "gpu_onload_ns": 1,
                "gpu_write_ns": 1,
                "gpu_span_ns": 3,
                "verify_ns": 1,
                "misses": 0,
                "misses_by_request": [0] * c.batch,
                "verified_rows": c.topk * c.batch,
            }
        )
    return {
        "schema": 20,
        "group": "batch",
        "builds": {k: "a" * 40 for k in ("VLLM", "DS_B089", "ONLOAD")},
        "case": dataclasses.asdict(c),
        "trace": digest.hexdigest(),
        "samples": samples,
        "settings": {},
        "budget": {},
        "start": 1,
        "stop": 1000,
        "device": "fixture",
        "torch": "test",
        "runtime_sha": "a" * 64,
        "replay_ns": 900,
        "drain_ns": 2,
        "info": {},
        "actual_gpu_peak_bytes": c.footprint()["hbm"],
    }
