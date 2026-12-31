import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import bw26_topdown as td


class TopDown(unittest.TestCase):
    def test_thread_total_is_not_main_cpu_and_tid_reuse_is_excluded(self):
        def thread(cpu):
            return dict(comm="private", cpu=5, affinity="1-5", runtime_ns=cpu, preempt=2,
                        slices=5, runqueue_ns=0, voluntary=3, minor=0, major=0)

        a = {(k, "9"): thread(0) for k in range(20)}
        b = {(k, "9"): thread(k + 1) for k in range(20)}
        a[20, "1"] = thread(1)
        b[20, "2"] = thread(2)
        stats = td.all_threads(td.capture.sysdiag.thread_stats)
        info = stats(a, b, 100, (0, "9"))
        stamp = dict(kind="threads", matched=20, born=1, exited=1, cpu=info["totals"], begin_ns=100,
                     end_ns=200, focus_and_top=info["focus_and_top"])
        result = td.accounting(stamp, {"threads": info}, 0)
        self.assertEqual(result["listed"], 20)
        self.assertEqual(result["busy_cores"], 2.1)
        self.assertEqual(result["focus_busy_cores"], 0.01)
        self.assertFalse(result["schedstats_enabled"])
        self.assertNotIn("private", json.dumps(result))
        self.assertFalse(td.accounting(stamp, {}, 1)["all_matched"])
        info["all_threads"][1]["runtime_ns"] += 1
        with self.assertRaisesRegex(ValueError, "thread_denominator"):
            td.accounting(stamp, {"threads": info}, 1)

    def test_true_step_intervals_and_drain(self):
        steps = [dict(step=i, pid=1, start_ns=10*i+1, end_ns=10*i+8) for i in range(128)]
        data = dict(samples=[dict(step=i, prepare_ns=1, onload_ns=2, write_ns=3, finish_ns=1, wall_ns=7)
                             for i in range(128)], drain_ns=11,
                    info={"drain_stages": dict(gpu_ns=1, seal_ns=8, resident_ns=1, unbind_ns=1)})
        mark = dict(pid=1, start_ns=1, end_ns=1320)
        phases = td.capture.RuntimePhases(steps, data["samples"], mark)
        phases.drain(dict(pid=1, spans=[1280,1281,1289,1290,1291]), data, mark)
        ledger = td.runtime(steps, data)
        self.assertEqual(ledger["score_ns"], 907)
        self.assertEqual(ledger["last_plus_drain_ns"], 18)
        self.assertIn(127, ledger["boundary_steps"])
        hist = {name: {"samples": 1} for name in ("onload", "outside", "drain_seal")}
        lines = [f"0.{i:09}: cycles" for i in (1272, 1278, 1282, 1291)]
        self.assertEqual(td.attribute(lines, phases, 1, 1291, hist), {"127": 1, "outside": 1, "drain_seal": 1})
        with self.assertRaisesRegex(ValueError, "samples_disagree"):
            td.attribute(lines[1:], phases, 1, 1291, hist)
        with self.assertRaisesRegex(ValueError, "missing_steps"):
            td.runtime(steps[:-1], data)

    def test_spe_does_not_accept_instructions_without_addresses_or_data_source(self):
        ev = dict(events={"spe": 110}, phases={"read": dict(samples=110, unresolved=10)},
                  unresolved=10, lost_samples=0, malformed=0,
                  memory={"read": dict(tlb_miss=4)}, footprint={"phases": {"read": {"samples": 100}}})
        self.assertEqual(td.perf_summary("spe", ev)["active_resolved"], 100)
        for key in ("memory", "footprint"):
            bad = dict(ev)
            bad[key] = {"phases": {}} if key == "footprint" else {}
            with self.assertRaisesRegex(ValueError, "missing_spe"):
                td.perf_summary("spe", bad)
        with self.assertRaisesRegex(ValueError, "denominator"):
            td.perf_summary("cpu", dict(ev, unresolved=0))

    def test_ummu_preserves_raw_idle_and_refuses_missing_device(self):
        event = "tbu_tlb_cache_hit_rate"
        names = [f"ummu_pmcg_{i}/{event}/" for i in (0, 1)]
        def part(raw):
            return {"events": dict.fromkeys(names, 3), "system_wide": True, "counters": {
                n: dict(raw=raw, running_pct=100, run_ns=10**9, zero_ambiguous=not raw) for n in names}}
        item = dict(kind="ummu", seconds=1, evidence=dict(part(89), idle_before=part(0), idle_after=part(3)))
        cfg = dict(pmus="0,1", pmu_events=event)
        self.assertEqual(td.sensor(item, cfg)[names[0]], [0, 89, 3])
        del item["evidence"]["idle_before"]["counters"][names[1]]
        with self.assertRaisesRegex(ValueError, "ummu_controls"):
            td.sensor(item, cfg)

    def test_archived_partial_record_is_not_a_full_pass(self):
        doc = dict(scope="runtime", case=2611, workload=dict(identity="x", shape={"mode":"remote"}),
                   observed=[dict(ledger="a", evidence="e", schedstats=0, records=[
                       dict(kind="cache", status="gap", cause="unavailable")])])
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "old.json"
            p.write_text(json.dumps(doc))
            report = td.audit([p], "runtime", 2611, td.capture.DEFAULT.split(","))
            self.assertEqual(report["status"], "gap")
            self.assertTrue({"cache", "spe", "ummu"} <= set(report["missing"]))
            self.assertIn("step_127_cpu_samples", report["gaps"])
            with self.assertRaisesRegex(ValueError, "duplicate_observation"):
                td.audit([p, p], "runtime", 2611, ["threads"])
            with self.assertRaisesRegex(ValueError, "wrong_workload"):
                td.audit([p], "runtime", 2612, ["threads"])

    def test_only_real_cpu_samples_count_toward_drain_proof(self):
        obs = dict(kind="cpu", detail={"resolved_fraction": 1.0}, sample_counts={"127": 3})
        doc = dict(case=2611, scope="runtime", workload=dict(identity="ledger", shape=dict(mode="remote")),
                   observed=[dict(ledger="x", evidence="y", records=[dict(kind="cpu", status="pass")])])
        with patch.object(td, "collect", return_value=(doc, {}, None, {})), \
                patch.object(td, "observation", return_value=obs):
            report = td.audit([Path(".")], "runtime", 2611, ["cpu"])
            self.assertEqual(report["gaps"], ["drain_seal_cpu_samples"])
            obs["sample_counts"]["drain_seal"] = 1
            self.assertEqual(td.audit([Path(".")], "runtime", 2611, ["cpu"])["status"], "pass")


if __name__ == "__main__":
    unittest.main()
