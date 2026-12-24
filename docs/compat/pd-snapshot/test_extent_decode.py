"""Verify both SDK routes with deterministic C4 bytes. Transport only is simulated."""

import multiprocessing as mp
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from hisparse_onload.testing import load_test_sdk

import extent_decode
from compare_extents import summarize
from extent_decode import child, decode, publish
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


class Processes(unittest.TestCase):
    def test_cohort(self):
        with TemporaryDirectory() as tmp, mp.get_context("spawn").Manager() as manager:
            for mode in ("worker", "client"):
                shared = manager.dict()
                cfg = {
                    "shared": shared,
                    "namespace": "isolated",
                    "native_read_mode": mode,
                    "native_read_trusted": mode == "client",
                    "integrity_mode": "standard",
                    "extent_pages": 32,
                    "native_read_prebind": "all",
                    "profile": True,
                }
                out = {"publish": [], "retire_ns": [], "decode": []}
                args = SimpleNamespace(
                    steps=64,
                    pages=131,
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
                ):
                    extent_decode.run(args, cfg, out)
                self.assertFalse(list(Path(tmp).iterdir()))
                self.assertFalse(dict(shared))
                self.assertEqual(out["decode"][0]["samples"][0]["native"]["read_ns"], 1)
                self.assertEqual(len({d["digest"] for d in out["decode"]}), 2)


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
