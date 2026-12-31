import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

import bw25_collect as sensors
import bw25_system as diag


class SensorProof(TestCase):
    def test_wait_not_wake_and_censored(self):
        text = """@span_ns: 2000000000
@syscalls[98]: 16
@entries[393]: 6
@calls[393, -11]: 5
@duration[393, -11]: 4000
@offcpu[393, -11]: 500
@longest[393, -11]: 1500
@entries[129]: 10
@calls[129, 1]: 10
@duration[129, 1]: 9000
@offcpu[129, 1]: 0
@longest[129, 1]: 2200
"""
        data = sensors.bpf_counts(text)
        sensors.verify("bpf", data, 2)
        self.assertEqual(data["totals"]["wait_ns"], 4000)
        self.assertEqual(data["totals"]["wait_offcpu_ns"], 500)
        self.assertEqual(data["totals"]["wake_calls"], 10)
        self.assertEqual(data["censored"], 1)
        self.assertEqual(data["completed"][1]["result"], -11)
        with self.assertRaises(ValueError):
            sensors.bpf_counts(text.replace(": 500", ": 50000"))
        with self.assertRaises(ValueError):
            sensors.bpf_counts(text.replace("393]: 6", "393]: 3"))

    def test_no_report_dependency_and_loss(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("script.err", "record.err", "script"):
                (root / name).touch()
            with patch.object(sensors, "invoke", return_value=root / "script") as run:
                path, proof = sensors.script(root, "perf.data")
                self.assertEqual(run.call_count, 1)
                self.assertIn("--show-lost-events", run.call_args.args[2])
                self.assertEqual(proof, "script_show_lost_events")
                path.write_text("PERF_RECORD_LOST_SAMPLES\n")
                with self.assertRaises(ValueError):
                    sensors.script(root, "perf.data")
        with self.assertRaises(ValueError):
            sensors.check_loss(["warning: AUX data truncated"])

    def test_schedule_without_perf_timehist(self):
        args = SimpleNamespace(kind="sched", seconds=0.25)
        trace = {
            "clock": "mono",
            "begin_ns": 5,
            "end_ns": 250000005,
            "threads": [{"offcpu": {"n": 1}}],
            "entries": 2,
        }
        with (
            patch.object(sensors.bw17_trace, "capture", return_value=trace),
            patch.object(sensors, "invoke") as cmd,
        ):
            d = sensors.capture(args, None, (5, 0))
            self.assertFalse(cmd.called)
            sensors.verify("sched", d, 0.25)
            d["threads"][0]["offcpu"]["n"] = 0
            with self.assertRaises(ValueError):
                sensors.verify("sched", d, 0.25)

    def test_spe_phase_data_source_uapi(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "sources"
            val = 2 | (2 << 5) | (4 << 26) | (1 << 37)
            path.write_text(f"0.000000010: 0x{val:x} hit\n0.000000019: {val:016x}\n0.000000020: {val:016x}\n")
            phases = SimpleNamespace(at=lambda t: "read" if t < 12 else "outside")
            result = sensors.spe_by_phase(path, phases, 10, 20)
            self.assertEqual(result["read"], {"loads": 1, "level_hit": 1, "tlb_miss": 1, "cpu_remote": 1})
            self.assertEqual(result["outside"]["loads"], 1)
            with self.assertRaises(ValueError):
                sensors.spe_by_phase(path, phases, 12, 20)

    def test_spe_requires_address_and_active_resolved_samples(self):
        src = {
            "events": {"memory": 300},
            "instructions": [{}],
            "functions": [{}],
            "phases": {"read": {"samples": 300, "unresolved": 10}},
            "loss_check": "perf_report",
            "lost_samples": 0,
            "malformed": 0,
            "memory": {"level_hit": 10},
        }
        with self.assertRaisesRegex(ValueError, "missing_spe"):
            sensors.verify("spe", src, 1)
        src["footprint"] = {"phases": {"read": {"samples": 10}}}
        sensors.verify("spe", src, 1)
        src["phases"]["read"]["unresolved"] = 291
        with self.assertRaisesRegex(ValueError, "insufficient"):
            sensors.verify("spe", src, 1)

    def test_ummu_needs_both_idle_controls_and_valid_active_counter(self):
        key = "ummu_pmcg_1/tbu_tlb_cache_hit_rate/"
        counter = {"running_pct": 100, "run_ns": 1000000000, "raw": 0, "zero_ambiguous": True}
        d = {"system_wide": True, "events": {key: 32}, "counters": {key: counter}}
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            sensors.verify("ummu", d, 1)
        idle = json.loads(json.dumps(d))
        counter.update(raw=88, zero_ambiguous=False)
        evidence = {
            "kind": "ummu",
            "begin_ns": 1,
            "end_ns": 1000000001,
            "seconds": 1,
            "phase_ns": {"outside": 0},
            "threads": {
                "elapsed_ns": 1000000000,
                "matched": 1,
                "focus_and_top": [{}],
                "totals": {"runtime_ns": 2},
            },
            "detail": d,
        }
        mark = {"start_ns": 0, "end_ns": 1000000002}
        phases = SimpleNamespace(duration=lambda a, b: {"outside": 0})
        with self.assertRaises(KeyError):
            diag.verify(evidence, mark, phases)
        d.update(idle_before=idle, idle_after=idle)
        diag.verify(evidence, mark, phases)


class WindowProof(TestCase):
    def setUp(self):
        self.mark = {"start_ns": 0, "end_ns": 1330, "pid": 5}
        self.steps = [{"pid": 5, "step": i, "start_ns": i * 10, "end_ns": i * 10 + 8} for i in range(128)]
        self.samples = [
            {"step": i, "prepare_ns": 1, "onload_ns": 4, "write_ns": 2, "finish_ns": 1, "wall_ns": 8}
            for i in range(128)
        ]

    def test_step_drain_half_open(self):
        p = diag.RuntimePhases(self.steps, self.samples, self.mark)
        report = {
            "info": {"drain_stages": {"gpu_ns": 1, "seal_ns": 20, "resident_ns": 0, "unbind_ns": 2}},
            "drain_ns": 23,
        }
        p.drain({"pid": 5, "spans": [1285, 1286, 1306, 1306, 1308]}, report, self.mark)
        self.assertEqual(
            [p.at(t) for t in (0, 1, 5, 7, 8, 10, 1286, 1306, 1308)],
            [
                "prepare",
                "onload",
                "write",
                "finish",
                "outside",
                "prepare",
                "drain_seal",
                "drain_unbind",
                "outside",
            ],
        )
        self.assertEqual(p.duration(1287, 1310)["drain_seal"], 19)
        self.assertEqual(sum(p.duration(0, 1330).values()), 1330)
        with self.assertRaisesRegex(ValueError, "drain_stage"):
            p.drain({"pid": 5, "spans": [1285, 1286, 1305, 1306, 1308]}, report, self.mark)
        self.steps[1]["start_ns"] = 7
        with self.assertRaises(ValueError):
            diag.RuntimePhases(self.steps, self.samples, self.mark)

    def test_clipping_only_timestamped_samples(self):
        r = {"kind": "cpu", "threads": {}, "begin_ns": 10, "end_ns": 1400, "detail": {"end_ns": 1390}}
        diag.clip_tail(r, self.mark)
        self.assertEqual((r["end_ns"], r["detail"]["end_ns"]), (1330, 1330))
        self.assertNotIn("threads", r)
        with self.assertRaisesRegex(ValueError, "unclippable"):
            diag.clip_tail({"kind": "stat", "end_ns": 1340}, self.mark)

    def test_partial_audit_and_tamper(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "window").mkdir()
            (root / "threads.private").mkdir()
            (root / "threads.private/focus").write_text("42 42 511")
            diag.write(root / "command.private", ["python3", "replay.py", "--seconds", "2"])
            mark = {"pid": 42, "start_ns": 1, "end_ns": 140000000}
            diag.write(root / "window/42.json", mark)
            trace = {
                "clock": "CLOCK_MONOTONIC",
                "pid": 42,
                "shape": {},
                "io_only": 1,
                "turns": 1,
                "spans": [[10, 90000000, 95000000, 100000000]],
            }
            diag.write(root / "window/phases.private", trace)
            diag.write(
                root / "stdout.private",
                {
                    "schema": "bw24-shm-profile",
                    "pid": 42,
                    "diag_io_only": 1,
                    "shape": {},
                    "samples": [{"calls": [{}]}] * 128,
                },
            )
            (root / "app.exit").write_text("0")
            phases, mark, meta = diag.workload(root, "shm")
            r = {
                "kind": "threads",
                "commands": {},
                "status": "pass",
                "begin_ns": 3,
                "end_ns": 100000003,
                "seconds": 0.1,
                "detail": {},
                "threads": {
                    "elapsed_ns": 100000000,
                    "matched": 1,
                    "focus_and_top": [{}],
                    "totals": {"runtime_ns": 7},
                    "born": 0,
                    "exited": 0,
                },
                "phase_ns": phases.duration(3, 100000003),
            }
            d = dict(
                scope="shm",
                case=91,
                clock="CLOCK_MONOTONIC",
                pmus="0",
                pmu_events="tbu_tlb_cache_hit_rate",
                spe="arm_spe_0",
                schedstats=1,
                pinned_cpu=None,
                records=[r, {"kind": "spe", "status": "gap", "cause": "no_spe_device"}],
                **meta,
            )
            diag.write(root / "evidence.private", d)
            a = diag.audit([root], "shm", 91, ["threads", "spe"])
            self.assertEqual(a["missing"], ["spe"])
            self.assertNotIn("pid", json.dumps(a))
            with self.assertRaisesRegex(ValueError, "wrong_case"):
                diag.audit([root], "sdk", 91, ["threads"])
            with self.assertRaisesRegex(ValueError, "duplicate"):
                diag.audit([root, root], "shm", 91, ["threads"])
            (root / "window/phases.private").write_text(json.dumps(trace, indent=4))
            with self.assertRaisesRegex(ValueError, "changed_ledger"):
                diag.audit([root], "shm", 91, ["threads"])
