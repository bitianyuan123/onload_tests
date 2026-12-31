import json
import os
from pathlib import Path
from collections import Counter
from types import SimpleNamespace
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import bw23_system as base
import bw24_topdown as phases
import bw25_collect as sensors
import bw25_system as recorder
import bw26_topdown as td
import bw31_offsets as offsets


class Observation(unittest.TestCase):
    def test_move_only_preserves_bound_original_command(self):
        root = Path("/original")
        args = ["python", "runtime", "--out", "/original/app"]
        norm, proof = recorder.command_identity(root, args)
        moved = Path("/renamed")
        self.assertEqual(recorder.command_identity(moved, args, proof), (norm, proof))
        self.assertEqual(norm[-1], "@OUT@")
        self.assertNotEqual(recorder.command_identity(moved, args, {})[0], norm)
        for bad in (args[:-1] + ["/renamed/app"], ["other", *args[1:]]):
            with self.assertRaisesRegex(ValueError, "changed_ledger_command"):
                recorder.command_identity(moved, bad, proof)
        with self.assertRaisesRegex(ValueError, "output_slot"):
            recorder.command_identity(moved, args, dict(proof, output_slots=[0]))

    def test_memory_only_excludes_synthesized_duplicates(self):
        state = {}
        lines = ["0.000000010: memory: a foo+0x4 (/lib/perftest)\n",
                 "0.000000010: tlb-miss: a foo+0x4 (/lib/perftest)\n",
                 "0.000000011: memory: b foo+0x8 (/lib/perftest)\n"]
        self.assertEqual(list(sensors.spe_memory(lines, 10, 11, state, keep_event=True)), [lines[0]])
        self.assertEqual(state["spe_events"], {"memory": 1, "tlb-miss": 1})
        values = ["0.000000010: memory: 0x42\n", "0.000000010: tlb-miss: 0x42\n"]
        self.assertEqual(list(sensors.spe_memory(values, 10, 11, state)), ["0.000000010: 0x42\n"])
        with self.assertRaisesRegex(ValueError, "timestamps_disagree"):
            list(sensors.spe_memory(values * 2, 10, 11, state))
        with self.assertRaisesRegex(ValueError, "no_memory"):
            list(sensors.spe_memory([lines[1]], 10, 11, {}))

    def test_trace_recheck_requires_requested_pid(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            options = ["-e", "cycles:u", "-F", "997"]
            record = ["perf", "record", "-N", "--clockid", "mono", "-o", "/old/data", *options,
                      "-p", "42", "--", "sleep", "1"]
            recorder.write(root / "record.cmd", record)
            recorder.write(root / "script.cmd", ["perf", "script", "--pid", "42", "--ns"])
            detail = dict(target_filter="--pid", loss_check="script_show_lost_events", perf_options=options)
            recorder.verify_perf_target(root, detail, "cpu", "process", "42", "42")
            with self.assertRaisesRegex(ValueError, "wrong_perf_record_target"):
                recorder.verify_perf_target(root, detail, "cpu", "process", "43", "43")
            (root / "script.cmd").write_text(json.dumps(["perf", "script", "--pid", "43"]))
            with self.assertRaisesRegex(ValueError, "wrong_perf_decode_target"):
                recorder.verify_perf_target(root, detail, "cpu", "process", "42", "42")

    def test_bpf_probe_clock_and_denominator(self):
        text = """@syscalls[98]: 14
@begin_ns: 100
@end_ns: 1000000100
@span_ns: 1000000000
@entries[129]: 14
@calls[129, 0]: 13
@duration[129, 0]: 228
@longest[129, 0]: 43
@offcpu[129, 0]: 83"""
        e = sensors.bpf_counts(text)
        e["raw_futex_calls"] = 14
        summary = td.sensor({"kind": "bpf", "evidence": e, "seconds": 1}, {})
        self.assertEqual(summary["clock"], "bpf_monotonic")
        self.assertEqual((summary["censored"], summary["raw_minus_entries"], summary["plain_wake_zero"]), (1, 0, 13))
        with self.assertRaisesRegex(ValueError, "inconsistent_bpf_clock"):
            sensors.bpf_counts(text.replace("@begin_ns: 100", "@begin_ns: 200"))

    def test_ambiguous_pmcg_keeps_all_three_windows_without_pass(self):
        def part(n):
            return dict(system_wide=True, events={"pmcg": 32}, counters={"pmcg": dict(raw=n,
                        run_ns=10**9, running_pct=100, zero_ambiguous=n == 0)})
        detail = dict(part(0), idle_before=part(33), idle_after=part(50))
        with self.assertRaisesRegex(ValueError, "ambiguous_pmcg"):
            sensors.verify("ummu", detail, 1)
        gap = td.failed_sensor(dict(kind="ummu", evidence=detail), "incomplete_or_ambiguous_pmcg")
        self.assertEqual([x["raw"] for x in gap["pmcg"]["pmcg"]], [33, 0, 50])
        self.assertTrue(gap["pmcg"]["pmcg"][1]["zero_ambiguous"])

    def test_no_credit_for_unresolved_offsets(self):
        clock = SimpleNamespace(at=lambda _: "read")
        lines = ["0.000000010: cycles:u: abc [unknown] (/a/b/libc.so+0x10)\n",
                 "0.000000011: cycles:u: abc f+0x4 (/a/b/obj+0x20)\n"]
        expected = {"read": {"samples": 2, "unresolved": 1}}
        result = offsets.count(lines, clock, 10, 12, expected)
        self.assertEqual(result["read"], {("/a/b/libc.so", 16): 1})
        with self.assertRaisesRegex(ValueError, "changed_sample_totals"):
            offsets.count(lines[1:], clock, 10, 12, expected)
        raw = [line.split("+0x10)")[0] + ")\n" for line in lines[:1]]
        unknown = phases.by_phase(raw, clock, 10, 12)["phases"]["read"]
        self.assertEqual(unknown["unresolved_modules"], [("libc.so", 1)])
        self.assertNotIn("/a/b/", json.dumps(unknown))

    def test_one_based_tail_trigger_and_unresolved_last_step(self):
        steps = [dict(step=i, start_ns=i * 10000000, end_ns=(i+1)*10000000) for i in range(128)]
        clock = SimpleNamespace(steps=steps, spans=[], at=lambda _: "onload")
        self.assertEqual(td.tail_retry(clock)["start_step"], 78)
        tallies = Counter()
        counts = td.attribute(["1.270000000: cycles:u: a [unknown] (lib)"], clock,
                              0, 1280000000, {"onload": {"samples": 1}}, tallies)
        self.assertEqual(counts, {"127": 1})
        self.assertEqual(tallies["127"], 0)

    def test_frequency_and_caller_selection(self):
        args = SimpleNamespace(pid=9, tid=None, seconds=1, kind="cache")
        with patch.object(base, "invoke"), patch.dict(os.environ, BW31_CACHE_HZ="997", BW31_CALLGRAPH="none"):
            result = base.collect(args, Path("/no-write"), None)
            self.assertEqual(result["perf_options"], ["-e", "cache-misses:u", "-F", "997"])
            os.environ["BW31_CACHE_HZ"] = "0"
            with self.assertRaisesRegex(ValueError, "invalid_perf"):
                base.collect(args, Path("/no-write"), None)


if __name__ == "__main__":
    unittest.main()
