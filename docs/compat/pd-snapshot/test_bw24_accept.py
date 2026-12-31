"""Evidence invariants for BW24. All fixtures run without a GPU, UDMA, or live workers."""
from contextlib import nullcontext
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import bw20_linear as linear
import bw23_review as review
import bw23_system as system
import bw23_windows
import bw24_accept as gate
from test_bw23_pair import sdk


def trial(arm, order=1, seed=2027):
    doc = sdk(int(arm == "B"))
    doc["shape"]["seed"] = seed
    doc["trace"] = linear.window_signatures(linear.Shape(**doc["shape"]))[0]
    doc["profile_label"] = "base" if arm == "A" else "parallel"
    doc["builds"].update(python_sdk_sha256="a"*64, pybind_sha256="b"*64)
    settings = doc["settings"]
    settings.update(SINGLE_DIRECT=1, OWNER_RETIRE=1, CREDIT_SHARDS=0, ASYNC_THREADS=0, SQ_RING=0, COMPACT_CHUNKS=0,
                    BATCH_SCOPE=0, SHARED_SNAPSHOT=0, WIDE_DIRECTORY=0)
    fused = int(arm == "B")
    settings.update(FUSED_ACQUIRE=fused, PAIR_SNAPSHOT=fused, PARENT_SLOTS=fused, route_sha256="c"*64,
                    JFC_SHARDS=4, PIPELINE_CPUS="0,1", POLL_CPUS="2,3", affinity=[0,1,2,3],
                    window_bytes=16777216, JETTIES=4, CHAIN=64, PIPELINE=4, WR_BUDGET=1024,
                    JFS_DEPTH=4096, SUBMITTERS=4, SQ_PIPELINE=1, EVENTS=3)
    if fused:
        doc["samples"][0]["sdk"]["read_index_fused_calls"] = settings["WAVE"]
    stats = dict(chunks=16, dense_chunks=1, two_run_chunks=0, compact_chunks=0, batch_scope=0,
                 storage_bytes=128, shared_snapshot=0, wide_directory=0)
    doc.update(pid=order, index_before=stats, index_after=dict(stats), executor="direct" if arm == "A" else "python",
               session_peaks={"peak_inflight": settings["WAVE"], "peak_active_reads": 0},
               start=order * 1000000, stop=order * 1000000 + 900000)
    sample = doc["samples"][0]
    unit = (sample["waves"] or sample["calls"])[0]
    unit["release_cpu_ns"] = 4
    if arm == "B":
        unit["executor"] = "python"
    return doc


class Ledger(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def test_peak_and_phases(self):
        doc = trial("B")
        row, detail = review.inspect_sdk(doc, True)
        self.assertEqual((row["overlap_unproven"], row["peak_inflight"], row["peak_active_reads"]), (0, 2, 0))
        self.assertEqual(row["read_release_us"], .805)
        self.assertEqual(row["read_release_p99_us"], .805)
        self.assertEqual(row["read_release_cpu_us"], .504)
        self.assertEqual(len(detail["windows"]), 128)
        self.assertEqual(detail["windows"][0]["read_ns"], 800)
        self.assertFalse(gate.proof(row, detail))
        detail["index_after"]["chunks"] -= 1
        with self.assertRaisesRegex(RuntimeError, "index accounting"):
            gate.proof(row, detail)
        doc["samples"][0]["waves"][0].pop("release_cpu_ns")
        with self.assertRaisesRegex(RuntimeError, "CPU or session"):
            gate.proof(*review.inspect_sdk(doc, True))

    def test_activated_and_inactive_native(self):
        doc = trial("B")
        doc["executor"] = "native"
        doc["settings"].update(ASYNC_THREADS=2)
        sample = doc["samples"][0]
        sample["waves"][0]["executor"] = "native"
        with self.assertRaisesRegex(RuntimeError, "async submission"):
            review.inspect_sdk(doc, True)
        sample["sdk"].update(read_index_async_calls=2, read_index_async_retired=2,
                             read_index_fused_calls=2, read_index_async_owner=2,
                             read_index_async_submit_ns=3, read_index_async_wait_ns=10, read_index_async_cpu_ns=400)
        self.assertFalse(gate.proof(*review.inspect_sdk(doc, True)))
        sample["sdk"]["read_index_async_owner"] = 0
        with self.assertRaisesRegex(RuntimeError, "wrong release mode"):
            review.inspect_sdk(doc, True)
        doc["settings"]["OWNER_RETIRE"] = 0
        doc["settings"]["SQ_RING"] = 1
        self.assertTrue(gate.proof(*review.inspect_sdk(doc, True)))
        sample["native"].update(sq_ring_batches=2, sq_ring_posts=sample["native"]["posts"])
        row, detail = review.inspect_sdk(doc, True)
        self.assertFalse(gate.proof(row, detail))
        detail["settings"]["WR_BUDGET"] = 1
        self.assertIn("no SQ refill beyond initial credit budget", gate.proof(row, detail))
        row["sq_ring_refills"] = 1
        self.assertFalse(gate.proof(row, detail))
        small = trial("A")
        small["settings"].update(WAVE=2, ASYNC_THREADS=2)
        self.assertEqual(review.inspect_sdk(small, True)[0]["executor"], "direct")

    def test_rounds_and_holdout(self):
        paths = []
        for i, order in enumerate(("ABBA", "BAAB", "ABBA", "ABBA")):
            legs = []
            for j, arm in enumerate(order):
                case = i*4+j+1
                leg = self.root / str(case)
                leg.mkdir()
                doc = trial(arm, case, 3037 if i == 3 else 2027)
                (leg / "b4.json").write_text(json.dumps(doc))
                legs.append(leg)
            paths.append(legs)
        params = SimpleNamespace(round=paths[:3], holdout=paths[-1], batch=[4], windows=128, context=16384,
                                 profiles=["base", "parallel"])
        result = gate.sdk(params)
        self.assertEqual(result["status"], "pass")
        self.assertFalse(result["retain_all"])
        for r in result["batches"][4]["runs"]:
            self.assertAlmostEqual(r["pairs"]["read_release_us"][0], 805/602)
        with self.assertRaisesRegex(RuntimeError, "complete rounds"):
            gate.sdk(SimpleNamespace(**dict(vars(params), round=paths[:2])))
        for j in (1, 2):
            path = paths[-1][j]/"b4.json"
            doc = json.loads(path.read_text())
            doc["settings"]["affinity"] = [2,3]
            path.write_text(json.dumps(doc))
        with self.assertRaisesRegex(RuntimeError, "unmatched transport"):
            gate.sdk(params)
        for j, arm in enumerate("ABBA"):
            (paths[-1][j] / "b4.json").write_text(json.dumps(trial(arm, 13+j)))
        with self.assertRaisesRegex(RuntimeError, "overlaps training"):
            gate.sdk(params)
        for j, arm in enumerate("ABBA"):
            (paths[1][j] / "b4.json").write_text(json.dumps(trial(arm, 5+j)))
        with self.assertRaisesRegex(RuntimeError, "arm drift|unexpected profile"):
            gate.sdk(params)
        for j in range(4):
            (paths[1][j] / "b4.json").write_text(json.dumps(trial("A", 5+j)))
        with self.assertRaisesRegex(RuntimeError, "identical SDK"):
            review.collect(paths[1], True)

    def test_bw30_profile(self):
        doc = trial("B")
        _, detail = review.inspect_sdk(doc, True)
        label = "parallel+ordinal+overflow+scratch+slices"
        detail["profile_label"] = label
        cfg = detail["settings"]
        cfg.update(WIDE_ORDINALS=1, BIND_OVERFLOW=1, SCRATCH_KIB=512, INSTALL_SLICES=1)
        gate.check_profile(detail, label)
        for key in ("WIDE_ORDINALS", "BIND_OVERFLOW", "SCRATCH_KIB", "INSTALL_SLICES"):
            with patch.dict(cfg, {key: 0}), self.assertRaisesRegex(RuntimeError, "disagree"):
                gate.check_profile(detail, label)
        doc["settings"]["INSTALL_SLICES"] = 1
        with self.assertRaisesRegex(RuntimeError, "history batch"):
            linear.audit(doc, linear.Shape(**doc["shape"]))

    def test_profile_evidence(self):
        doc = trial("B")
        _, detail = review.inspect_sdk(doc, True)
        gate.check_profile(detail, "parallel")
        with self.assertRaisesRegex(RuntimeError, "unexpected profile"):
            gate.check_profile(detail, "base")
        detail["settings"]["PARENT_SLOTS"] = 0
        with self.assertRaisesRegex(RuntimeError, "effective configuration"):
            gate.check_profile(detail, "parallel")
        detail["settings"]["PARENT_SLOTS"] = 1
        detail["profile_label"] = "native+ring"
        with self.assertRaisesRegex(RuntimeError, "effective configuration"):
            gate.check_profile(detail, "native+ring")

    def test_probe_plan_is_not_coverage(self):
        params = SimpleNamespace(check=self.root/"check", scan=self.root/"scan", arm="index", windows=128)
        params.scan.mkdir()
        (params.scan/"030-deep64-scatter-base.json").write_text("{}")
        result = gate.probe(params)
        self.assertEqual((result["status"], result["validated"], result["expected"]), ("gap", 0, 48))
        gaps = result["groups"][1]["gaps"]
        self.assertEqual((len(gaps), sum("deep64" in gap["case"] for gap in gaps)), (40, 10))


class Execution(unittest.TestCase):
    def test_native_cleanup(self):
        for cause in ("submit", "result", "verify", None):
            marks = []

            def submit(rows, *_):
                j = rows[0]
                if cause == "submit" and j == 2:
                    return None
                start = time.monotonic_ns()

                def result():
                    if cause == "result" and j == 2:
                        return None
                    return SimpleNamespace(async_times_ns=(start, time.monotonic_ns()),
                                           async_cpu_ns=50, release=lambda: marks.append(("drop", j)))

                return SimpleNamespace(result=result, close=lambda: marks.append(("close", j)))

            def verify(*_):
                if cause == "verify":
                    raise RuntimeError("mismatch")

            store = SimpleNamespace(submit_indexed_rows=submit, drain_indexed_rows=lambda: marks.append("drain"))
            with self.assertRaises(RuntimeError) if cause else nullcontext():
                calls, waves = bw23_windows.waves(store, [], [], [], 4, list(range(4)), list(range(4)), 2,
                                                  None, 2, verify, native=True)
                self.assertEqual(len(calls), 2)
                self.assertEqual(waves[0]["executor"], "native")
                self.assertGreater(waves[0]["release_cpu_ns"], 0)
            self.assertEqual(marks[-1], "drain")
            self.assertEqual(marks.count(("close", 0)), 1)
            self.assertEqual(marks.count(("drop", 0)), int(cause != "submit"))
            self.assertEqual(marks.count(("drop", 2)), int(cause not in ("submit", "result")))

    def test_syscalls_and_spe(self):
        raw = "@ops[128]: 9\n@futex_us[128, -11]:\n[1, 2) 9 |@@|\n"
        self.assertEqual(system.bpf_counts(raw)["hist_us"]["futex_us[128, -11]"]["[1, 2)"], 9)
        with TemporaryDirectory() as folder:
            src = Path(folder) / "data_src"
            src.write_text(f"  1.000000001: {2 | 2 << 5 | 4 << 26:x} LOAD L1 hit\n")
            data = system.spe_counts(src, 10**9, 2*10**9)
            self.assertEqual((data["level_hit"], data["tlb_miss"]), (1, 1))
            with self.assertRaisesRegex(ValueError, "missing_spe"):
                system.spe_counts(src, 2*10**9, 3*10**9)

    def test_empty_profile_is_not_success(self):
        for kind, detail in (
            ("cpu", dict(functions=[])),
            ("ftrace", dict(entries=0)),
            ("sched", dict(complete=False)),
            ("bpf", dict(counts={}, hist_us={})),
            ("ummu", dict(counters={"pmu": {"zero_ambiguous": True, "run_ns": 100, "running_pct": 100}},
                          events={"pmu": "test"}, system_wide=True)),
        ):
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                system.verify_detail(kind, detail)

    def test_schedule_fallback(self):
        with TemporaryDirectory() as folder:
            path = Path(folder)/"script_default"
            path.write_text("process [001] 12.200: sched:sched_switch: prev_pid=5 prev_state=R next_pid=8\n"
                            "process [001] 12.300: sched:sched_switch: prev_pid=8 prev_state=R next_pid=5\n")
            with patch.object(system, "invoke", side_effect=[ValueError(), ValueError(), path]):
                row = system.schedule(path.parent, 5, "perf.data")
            self.assertFalse(row["timehist"])
            self.assertEqual(row["ready_ns"]["total"], 10**8)


if __name__ == "__main__":
    unittest.main()
