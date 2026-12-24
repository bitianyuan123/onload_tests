"""Verify both SDK routes with deterministic C4 bytes. Transport only is simulated."""

import multiprocessing as mp
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from hisparse_onload.testing import load_test_sdk

import extent_decode
from compare_extents import require_pairs, summarize
from extent_decode import child, decode, producer, publish
from test_cold_decode import GrantEndpoint


class LocalEndpoint(GrantEndpoint):
    def native_read_intervals(self, mode, intervals, *, trusted):
        self.stats["read_ns"] += 1
        return super().native_read_intervals(mode, intervals, trusted=trusted)

    def native_read_recovery_ticket(self, *, anchor_key):
        assert anchor_key in self.objects
        return b"test-credential"


def local_store(cfg):
    opts = dict(cfg)
    shared = opts.pop("shared")
    return load_test_sdk().HiSparseStore(LocalEndpoint(shared), 8 << 20, **opts)


def decoder(*args):
    with patch.object(extent_decode, "open_store", local_store):
        child(*args)


def publisher(*args):
    with patch.object(extent_decode, "open_store", local_store):
        producer(*args)


class Processes(unittest.TestCase):
    def test_cohort(self):
        with TemporaryDirectory() as tmp, mp.get_context("spawn").Manager() as manager:
            paired = []
            reference = {}
            for mode, parallel, fmt in (
                ("worker", False, "hsp4"),
                ("worker", True, "hsp3"),
                ("worker", True, "hsp4"),
                ("client", True, "hsp3"),
                ("client", True, "hsp4"),
            ):
                shared = manager.dict()
                cfg = {
                    "shared": shared,
                    "namespace": "isolated",
                    "native_read_mode": mode,
                    "native_read_trusted": mode == "client",
                    "integrity_mode": "standard",
                    "extent_pages": 32,
                    "request_index_format": "compact" if fmt == "hsp4" else "hsp3",
                    "native_read_prebind": "all",
                    "profile": True,
                }
                out = {"publish": [], "retire_ns": [], "decode": []}
                args = SimpleNamespace(
                    steps=64,
                    pages=129,
                    parallel_publish=parallel,
                    index_format=fmt,
                    timeout=90,
                    output=Path(tmp) / "bench.json",
                    policy="all",
                    extent_pages=32,
                    concurrency=2,
                    mode=mode,
                    commit_bind=False,
                    pattern="mixed",
                )
                with (
                    patch.object(extent_decode, "open_store", local_store),
                    patch.object(extent_decode, "child", decoder),
                    patch.object(extent_decode, "producer", publisher),
                ):
                    extent_decode.run(args, cfg, out)
                self.assertFalse(list(Path(tmp).iterdir()))
                self.assertFalse(dict(shared))
                self.assertEqual(out["decode"][0]["samples"][0]["native"]["read_ns"], 1)
                self.assertEqual(len({d["digest"] for d in out["decode"]}), 2)
                trial = dict(
                    vars(args), **out, status="pass", live_bytes=130 * 2 * 37440
                )
                row = summarize(trial, reference)
                self.assertEqual(
                    row["extent_page_hashes"]["p50"], 128 if fmt == "hsp3" else 0
                )
                self.assertGreater(row["publish_written_VmRSS_kib"]["p50"], 0)
                self.assertGreater(row["handoff_ns"]["p50"], 0)
                self.assertEqual(len(out["purge_ns"]), 2)
                if parallel:
                    self.assertGreater(row["publish_cohort_ns"], 0)
                    paired.append(dict(trial=mode + fmt, **row))
                trial["publish"][0]["profile"]["extent_page_hashes"] = 1
                with self.assertRaisesRegex(RuntimeError, "unexpected slice hash"):
                    summarize(trial, reference)
            require_pairs(paired)
            self.assertEqual(paired[0]["paired_trial"], "workerhsp4")
            self.assertEqual(
                paired[1]["hsp4_minus_hsp3"]["index_bytes"]["p50"], -128 * 32
            )
            self.assertIn("decode_adopted_VmRSS_kib_delta", paired[1])
            with self.assertRaisesRegex(RuntimeError, "unbalanced"):
                require_pairs(paired[:-1])
            paired[0]["index_bytes"]["p99"] += 1
            with self.assertRaisesRegex(RuntimeError, "size difference"):
                require_pairs(paired)


class ExtentDecode(unittest.TestCase):
    def test_routes(self):
        for pattern in ("mixed", "adjacent", "scatter"):
            digests = set()
            reference = {}
            for mode, width in (
                ("worker", 1),
                ("worker", 16),
                ("client", 32),
                ("client", 64),
            ):
                storage = {}
                a, b = GrantEndpoint(storage), GrantEndpoint(storage)
                settings = {
                    "owner_client": b,
                    "integrity_mode": "standard",
                    "native_read_mode": mode,
                    "profile": True,
                    "native_read_trusted": mode == "client",
                    "extent_pages": width,
                }
                store = load_test_sdk().HiSparseStore
                p = store(a, 8 << 20, **settings)
                d = store(
                    a,
                    8 << 20,
                    **settings,
                    native_read_prebind="all",
                    native_commit_bind=mode == "client",
                )
                args = SimpleNamespace(
                    steps=128,
                    pages=257,
                    policy="all",
                    extent_pages=width,
                    mode=mode,
                    commit_bind=mode == "client",
                    pattern=pattern,
                )
                writes = publish(p, "ab", 0, args.pages, width)
                result = decode(d, "ab", 0, args, lambda p=p: p.finish_request("ab"))
                self.assertEqual(writes["objects"], result["prepared"])
                self.assertEqual(result["profile"]["pd_logical_holds"], 1)
                trial = dict(
                    vars(args),
                    publish=[writes],
                    decode=[result],
                    status="pass",
                    cohort_ns=100,
                    retire_ns=[1],
                    live_bytes=259 * 37440,
                    concurrency=1,
                )
                summary = summarize(trial, reference)
                self.assertEqual(summary["samples"], 128)
                digests.add(result["digest"])
                result["digest"] = "bad"
                with self.assertRaises(RuntimeError):
                    summarize(trial, reference)
                p.purge_requests_offline(["ab"])
                self.assertFalse(storage)
            self.assertEqual(len(digests), 1)


if __name__ == "__main__":
    unittest.main()
