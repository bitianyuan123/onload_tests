import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import numpy as np

import bw20_runtime as rt
import bw25_accept as gate
import bw25_capacity as cap
from bw23_trace import Capture, read_trace
from bw20_linear import LAYOUT
from test_bw20 import fixture

HERE = Path(__file__).parent


class TestCampaign(unittest.TestCase):
    def test_wave_slices(self):
        args = SimpleNamespace(
            limit_mib=16384, local_mib=7168, remote_mib=32768, seed=3037, local_batch=64, pinned_batch=128
        )
        (total,) = cap.cases(args, "remote")
        expected = list(rt.trace(total))
        for mode in ("local", "pinned", "mixed"):
            waves = [rt.trace(c) for c in cap.cases(args, mode)]
            for ids, rows in zip(expected, zip(*waves, strict=True), strict=True):
                np.testing.assert_array_equal(ids, np.vstack(rows))
        args.limit_mib = 24000
        with self.assertRaises(RuntimeError):
            list(cap.cases(args, "local"))

    def test_limit(self):
        args = SimpleNamespace(limit_mib=16384, local_mib=7168)
        state = dict(
            limit=16384 << 20,
            current=12 << 30,
            peak=13 << 30,
            swap=0,
            hugetlb=0,
            worker=42,
            flags={cap.SHM: 7168},
            events=dict(oom=0, oom_kill=0),
        )
        cap.validate(state, args, "remote")
        for bad in [
            dict(swap=42),
            dict(hugetlb=1),
            dict(flags={cap.SHM: 8192}),
            dict(events=dict(oom=0, oom_kill=1)),
            dict(limit=8 << 30),
            dict(current=99 << 30),
        ]:
            with self.assertRaises(RuntimeError):
                cap.validate(dict(state, **bad), args, "remote")

    def test_correct_direction_and_activation(self):
        r = [
            dict(order=k, active=True, policy=["a", "b"], seed=seed, ratios={k: 0.8 for k in gate.LIMITS})
            for k, seed in zip(["ABBA", "BAAB", "ABBA", "ABBA"], (2027, 2027, 2027, 3037))
        ]
        self.assertTrue(gate.decision(r)["retain"])
        r[1]["active"] = False
        self.assertFalse(gate.decision(r)["retain"])
        r[1]["order"] = "ABBA"
        with self.assertRaises(RuntimeError):
            gate.decision(r)

    def test_runtime_pair(self):
        with TemporaryDirectory() as tmp:
            out = Path(tmp)
            for i, direct in enumerate("1001"):
                c = rt.cases("focus")[14]
                doc = fixture(c)
                for row in doc["samples"]:
                    row.update(misses=c.batch, misses_by_request=[1] * c.batch)
                n = c.batch * 128
                doc.update(
                    observed=False,
                    group="focus",
                    start=i * 2000 + 1,
                    stop=i * 2000 + 1200,
                    cpu_placement={},
                    budget=dict(local_mib=0),
                    settings=dict(
                        DS_NATIVE_SEAL_WRITERS="0",
                        HISPARSE_RESIDENT_DIRECT=direct,
                        DS_NATIVE_READ_ASYNC_THREADS="0",
                    ),
                )
                doc["info"].update(
                    drain_stages=dict(seal_ns=2),
                    drain_cpu_ns=1,
                    replay_cpu_ns=300,
                    local_requests=c.batch,
                    remote_requests=0,
                    retire_ns=80,
                    cached_bytes=0,
                    routes=dict(shm_rows=n, routed_rows=n, local_direct_rows=int(direct) * n),
                    local_map=dict(
                        mapped_history_mode="cuda-shm",
                        mapped_history_lease_bytes=c.batch * c.context * 656,
                        mapped_history_shm_leases=c.batch * c.context // 4096,
                    ),
                )
                for name in list(doc["builds"]):
                    doc["builds"][name + "_diff"] = "b" * 64
                d = out / "r2" / str(i)
                d.mkdir(parents=True)
                (d / "report.json").write_text(json.dumps(doc))
            scores = gate.round_report(out, "focus", 14, "local", "r2")
            self.assertTrue(scores["active"])
            self.assertEqual(scores["ratios"]["mean_us"], 1)
            with self.assertRaises(RuntimeError):
                gate.round_report(out, "focus", 14, "write", "r2")

    def test_bw30_activation(self):
        doc = dict(case=dict(mode="local", batch=16), drain_ns=0, settings={},
                   info=dict(drain_stages=dict(write=0), drain_cpu_ns=0))
        for key, source, counter in (("HISPARSE_MIRROR_PLAN", "plan", "mirror_single_rows"),
                                     ("HISPARSE_PACK_ALIAS_REUSE", "routes", "read_pack_alias_hits")):
            doc["settings"] = {key: "1"}
            self.assertTrue(gate.activation(doc)["inactive"])
            doc["info"][source] = {counter: 5}
            self.assertFalse(gate.activation(doc)["inactive"])
        doc["case"].update(mode="mixed", context=16384)
        table = dict(storage_bytes=2048, chunks=8)
        doc["info"].update(remote_requests=8, index_before=table, index_after=table)
        doc["settings"] = {"DS_NATIVE_READ_INSTALL_SLICES": "1"}
        for actual in (0, 31, 32, 33):
            doc["info"]["remote_admit_counts"] = {"history_batches": actual}
            self.assertEqual(bool(gate.activation(doc)["inactive"]), actual != 32)

    def test_native_trace(self):
        case = rt.cases("focus")[15]

        class Store:
            async_indexed_rows = True

            def submit_indexed_rows(self, *args):
                return object()

            def acquire_indexed_rows(self, *args):
                raise AssertionError

        store = Store()
        with TemporaryDirectory() as tmp, patch.dict(os.environ, HISPARSE_INDEX_READERS="2"):
            with Capture(case, store) as capture:
                for i in range(128):
                    store.submit_indexed_rows(
                        np.array([[64 + i, 1]], np.int32), [{0: 1}], LAYOUT, LAYOUT, [656 * 128], 128
                    )
                    capture.step(1)
            path = Path(tmp) / "pairs"
            capture.save(path)
            self.assertEqual(len(read_trace(path)[3]), 128)
            self.assertNotIn("submit_indexed_rows", store.__dict__)

    def test_recompute_capacity_ledger(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            a = SimpleNamespace(out=root, limit_mib=16384, local_mib=7168, remote_mib=32768,
                                seed=3037, local_batch=64, pinned_batch=128)
            start = 0
            for mode in cap.MODES:
                (root / mode).mkdir()
                ledger = []
                for c in cap.cases(a, mode):
                    doc = fixture(c)
                    local = c.batch * c.local_pct // 100
                    far = c.batch - local
                    for step in doc["samples"]:
                        step.update(misses=c.batch, misses_by_request=[1] * c.batch)
                    state = dict(limit=16384 << 20, current=12 << 30, swap=0, hugetlb=0,
                                 peak=13 << 30, worker=42, group_id=77, flags={cap.SHM: 7168},
                                 stat=dict(anon=12 << 30, shmem=0), events=dict(oom=0, oom_kill=0))
                    info = dict(memory=[state]*3, drain_stages=dict(seal=2), drain_cpu_ns=2, replay_cpu_ns=400)
                    if mode != "pinned":
                        info.update(local_requests=local, remote_requests=far, retire_ns=10, cached_bytes=0)
                        if far:
                            info.update(native=dict(wrs=128*far, completed=128*far, bytes=128*far*656),
                                        remote_tx=dict(read_index_batches=128),
                                        index_before=dict(storage_bytes=64, chunks=1),
                                        index_after=dict(storage_bytes=64, chunks=1))
                        if local:
                            info.update(routes=dict(shm_rows=128*local, routed_rows=128*c.batch,
                                                    remote_dynamic=128*far),
                                        local_map=dict(mapped_history_mode="cuda-shm",
                                                       mapped_history_lease_bytes=local*cap.HISTORY,
                                                       mapped_history_shm_leases=local*c.context//4096))
                    for name in list(doc["builds"]):
                        doc["builds"][name + "_diff"] = "b"*64
                    doc.update(observed=False, group="capacity", start=start+2, stop=start+1100,
                               cpu_placement={}, info=info)
                    (root / mode / (c.key()+".json")).write_text(json.dumps(doc))
                    ledger.append(dict(key=c.key(), begin=start+1, end=start+1200))
                    start += 1500
                (root / (mode+".waves.json")).write_text(json.dumps(ledger))
            result = cap.audit(a)
            self.assertEqual([x["waves"] for x in result["modes"].values()], [2,4,1,1])
            self.assertEqual(result["modes"]["local"]["process_finish_p99_ms"], 5699 / 1e6)
            (root / "pinned.waves.json").write_text("[]")
            with self.assertRaisesRegex(RuntimeError, "missing wave"):
                cap.audit(a)

    def test_wave_clock(self):
        c = rt.cases("focus")[14]
        with TemporaryDirectory() as tmp, patch.object(cap, "time_ns", side_effect=[8, 20, 22, 40]), \
                patch.object(cap.subprocess, "run") as run:
            root = Path(tmp)
            cap.launch_waves(root, "local", [c, c], [])
            self.assertEqual(run.call_count, 2)
            self.assertEqual(json.loads((root / "local.waves.json").read_text()), [
                dict(key=c.key(), begin=8, end=20), dict(key=c.key(), begin=22, end=40)])
            with self.assertRaises(RuntimeError):
                cap.launch_waves(root, "local", [c], [])

    def test_flight_pair(self):
        from bw25_closeout import flights
        from test_bw24_accept import trial
        from test_bw24_flight import batch

        with TemporaryDirectory() as tmp, patch("bw24_flight.from_sdk", return_value=dict(batches=1, warmup=0)):
            root = Path(tmp)
            for ring in (0, 1):
                leg = root / str(ring)
                leg.mkdir()
                doc = trial("A", ring + 1)
                doc["shape"] = dict(batch=256, context=131072, seed=2027, windows=128, chunk=4096)
                doc["settings"].update(SQ_RING=ring, COMPACT_CHUNKS=1, WIDE_DIRECTORY=1, BATCH_SCOPE=1)
                doc["profile_label"] = "compact+wide+scope" + ("+ring" if ring else "")
                (leg / "b256.json").write_text(json.dumps(doc))
                lines = ["[URMA_NATIVE_READ_ROUTES] batch=0 wrs=64 posts=8"]
                for j in range(4):
                    lines.extend(d.replace("jetty=3", f"jetty={j}").replace("ring=1", f"ring={ring}")
                                 for d in batch(0)[1:])
                (leg / "issuer.log").write_text("\n".join(lines))
            self.assertEqual(flights(root)["runs"][1]["wrs"], 64)
            doc["settings"]["WR_BUDGET"] *= 2
            (leg / "b256.json").write_text(json.dumps(doc))
            with self.assertRaisesRegex(RuntimeError, "mismatched flight"):
                flights(root)

    def test_missing_delivery(self):
        from bw25_closeout import check_site

        with TemporaryDirectory() as tmp:
            for site, count in (("electric", 4), ("optical", 3)):
                result = check_site(SimpleNamespace(site=site, root=Path(tmp), case=2511, diag=[Path(tmp)]))
                self.assertEqual(result["status"], "gap")
                self.assertEqual(len(result["missing"]), count)

    def test_profiles_reset(self):
        script = """set -eu
source "$1/bw25-env.sh"
bw25_profile "$1" combined
test "$DS_NATIVE_SEAL_WRITERS:$DS_NATIVE_READ_ASYNC_THREADS:$HISPARSE_RESIDENT_DIRECT" = 4:4:1
bw25_profile "$1" bw23
test "$DS_NATIVE_SEAL_WRITERS:$DS_NATIVE_READ_ASYNC_THREADS:$HISPARSE_RESIDENT_DIRECT:$DS_NATIVE_READ_RETIRE_DEPTH" = 0:0:0:0
"""
        subprocess.run(
            ["bash", "-c", script, "--", str(HERE)],
            check=True,
            env={k: v for k, v in os.environ.items() if not k.startswith(("BW", "DS_NATIVE"))},
        )
