import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from .lab_phase_samples import main, summarize


_BASE = 120_948_572_920
_TID = 9876543


def _step(at=_BASE, **kwargs):
    return dict(start_ns=at, end_ns=at+100, resolve_submit_ns=10, plan_export_ns=5,
                onload_ns=75, attention_and_drain_ns=10, **kwargs)


def _line(offset=0, tid=_TID, event="cycles:HG", symbol="printf+0x18"):
    sec, nsec = divmod(_BASE + offset, 10**9)
    return f"   {tid}   {sec}.{nsec:09d}: {event}:       123456abcde {symbol} (/private/host-A/code.so)\n"


class PhaseSamplesTest(unittest.TestCase):
    def test_concurrent_issuer(self):
        step = _step(metrics=dict(gpu_miss_rows=1, gpu_service_ns=38),
                     issuer_interval=[_BASE+60, _BASE+98])
        report = summarize([step], [_line(), _line(60, 80), _line(96, 80), _line(98, 80)],
                           _TID, issuer_tid=80)
        issuer = next(g for g in report["groups"] if g["thread"] == "issuer")
        self.assertEqual(issuer["phases"]["cold_read"]["samples"], 2)
        self.assertEqual(report["issuer_cold_samples"], 2)
        self.assertEqual(issuer["phases"]["outside_read"]["samples"], 1)
        del step["issuer_interval"]
        with self.assertRaises(ValueError):
            summarize([step], [], _TID, issuer_tid=80)

    def test_issuer_stage_boundaries_and_overhead(self):
        step = _step(metrics=dict(gpu_miss_rows=3, gpu_service_ns=70),
                     issuer_interval=[_BASE+15, _BASE+85],
                     issuer_stages=[_BASE+t for t in (20, 30, 50, 70, 80)])
        warm = _step(_BASE-100, warmup=True, metrics=step["metrics"],
                     issuer_interval=[t-100 for t in step["issuer_interval"]],
                     issuer_stages=[t-100 for t in step["issuer_stages"]])
        samples = [_line(t, 80) for t in (-51, 0, 15, 20, 30, 49, 50, 70, 80, 85, 100)]
        report = summarize([warm, step], [_line(), *samples], _TID, issuer_tid=80)
        issuer = next(g for g in report["groups"] if g["thread"] == "issuer")
        self.assertEqual({k: v["samples"] for k, v in issuer["phases"].items()},
                         dict(cold_read=2, outside_read=2, issuer_plan=1, issuer_read=2,
                              issuer_credit=1, issuer_refill=1))
        self.assertEqual((report["issuer_cold_samples"], issuer["outside"], issuer["warmup"]), (7, 1, 1))

    def test_native_issuer_without_credit_wait(self):
        step = _step(metrics=dict(gpu_miss_rows=1, gpu_service_ns=60),
                     issuer_interval=[_BASE+20, _BASE+80],
                     issuer_stages=[_BASE+t for t in (20, 30, 60, 60, 80)])
        report = summarize([step], [_line(), _line(60, 80)], _TID, issuer_tid=80)
        phases = next(g["phases"] for g in report["groups"] if g["thread"] == "issuer")
        self.assertEqual(list(phases), ["issuer_refill"])
        self.assertEqual(report["issuer_cold_samples"], 1)

    def test_invalid_issuer_stages(self):
        step = _step(metrics=dict(gpu_miss_rows=1, gpu_service_ns=60),
                     issuer_interval=[_BASE+20, _BASE+80])
        stages = [_BASE+t for t in (20, 30, 60, 70, 80)]
        for value in (None, [], stages[:-1], [_BASE+19, *stages[1:]], [*stages[:-1], _BASE+81],
                      [*stages[:2], _BASE+29, *stages[3:]], [float(stages[0]), *stages[1:]]):
            with self.subTest(value=value), self.assertRaises(ValueError):
                summarize([dict(step, issuer_stages=value)], [], _TID, issuer_tid=80)
        with self.assertRaises(ValueError):
            summarize([_step(metrics={}, issuer_stages=[_BASE]*5)], [], _TID, issuer_tid=80)

    def test_half_open_and_warmup(self):
        steps = [_step(_BASE-200, warmup=True), _step()]
        rows = [_line(n) for n in (-201, -200, -1, 0, 10, 15, 89, 90, 100)]
        report = summarize(steps, rows, _TID)
        self.assertEqual((report["samples"], report["outside"], report["warmup"], report["foreground"]),
                         (9, 3, 1, 5))
        phases = report["groups"][0]["phases"]
        self.assertEqual({k: v["samples"] for k, v in phases.items()},
                         dict(resolve_submit=1, plan_export=1, onload_other=2, attention_and_drain=1))
        self.assertEqual(phases["onload_other"]["instructions"],
                         [dict(symbol="printf", offset_bytes=24, samples=2)])

    def test_matching_subphases_and_spe(self):
        leaves = [["c4_plan", _BASE+20, _BASE+25], ["private_tail", _BASE+25, _BASE+26],
                  ["direct_visible", _BASE+30, _BASE+40], ["scatter_host", _BASE+40, _BASE+50],
                  ["direct_visible", _BASE+55, _BASE+58], ["scatter_host", _BASE+58, _BASE+60],
                  ["private-path-do-not-copy", _BASE+60, _BASE+65]]
        samples = [_line(n, event="l1d-miss") for n in (15, 20, 25, 30, 40, 51, 55, 58, 60)]
        samples.extend([_line(35, event="tlb-access", tid=23456), _line(65, event="memory", tid=23456)])
        report = summarize([_step(subphases=leaves)], samples, _TID, stats=[" SAMPLE events: 2"])
        self.assertEqual(report["status"], "MATCHED")
        self.assertEqual((report["foreground"], report["other"]), (9, 2))
        self.assertEqual(report["direct_intervals"], 6)
        self.assertEqual([g["thread"] for g in report["groups"]], ["foreground", "other", "other"])
        phases = report["groups"][0]["phases"]
        self.assertEqual({k: v["samples"] for k, v in phases.items()},
                         dict(c4_plan=1, private_tail=1, direct_visible=2, scatter_host=2, onload_other=3))

    def test_no_private_fields_or_raw_values(self):
        lines = [_line(symbol=s) for s in ("[unknown]", "0x7ffee111f222", "foo+0x7ffee111f222",
                                          "/home/some-user", "ns::Scatter+0x20")]
        report = summarize([_step()], lines, _TID)
        text = json.dumps(report)
        for part in ("7ffee", "123456abcde", str(_TID), "host-A", "some-user", "/private", "120.948572920"):
            self.assertNotIn(part, text)
        first = report["groups"][0]["phases"]["resolve_submit"]
        self.assertEqual(first["unknown_or_redacted"], 3)
        self.assertEqual(first["without_offset"], 4)
        self.assertEqual(first["instructions"], [dict(symbol="ns::Scatter", offset_bytes=32, samples=1)])

    def test_cpp_signature_is_not_a_dso(self):
        report = summarize([_step()], [_line(symbol="void ns::Fn (int)+0x28")], _TID)
        first = report["groups"][0]["phases"]["resolve_submit"]
        self.assertEqual(first["instructions"], [{"symbol": "void ns::Fn (int)", "offset_bytes": 40, "samples": 1}])

    def test_loss_disclosure_and_no_overlap(self):
        lines = ["     -1     0.000000000: PERF_RECORD_LOST lost 5\n", _line(), "unexpected\n", _line(event="raw")]
        report = summarize([_step()], lines, _TID, stats=["Aggregated stats:", " SAMPLE events: 3",
                                                          " LOST events: 1", "cycles stats:", " LOST events: 1"])
        self.assertEqual(report["status"], "INCOMPLETE")
        self.assertEqual(report["capture_event_counts"]["LOST"], 1)
        self.assertEqual(report["script_reported_lost_samples"], 5)
        self.assertEqual((report["unsupported"], report["unparsed"]), (1, 1))
        self.assertIn("cycle_sample_count_mismatch", report["issues"])
        self.assertIn("no_foreground_overlap", summarize([_step()], [_line(100)], _TID)["issues"])

    def test_invalid_intervals(self):
        overlap = [["direct_visible", _BASE+20, _BASE+25], ["scatter_host", _BASE+24, _BASE+32]]
        for steps in ([], [_step(), _step()], [_step(subphases=overlap)], [dict(_step(), onload_ns=50)]):
            with self.assertRaises(ValueError):
                summarize(steps, [_line()], _TID)

    def test_cli(self):
        with TemporaryDirectory() as tmp, patch("sys.stdout", io.StringIO()):
            steps, samples, out = (Path(tmp) / f for f in ("steps", "samples", "out"))
            steps.write_text(json.dumps(_step()))
            samples.write_text(_line())
            argv = ["--steps", str(steps), "--samples", str(samples), "--tid", str(_TID), "--out", str(out)]
            self.assertEqual(main(argv), 0)
            self.assertEqual(json.loads(out.read_text())["status"], "MATCHED")
            self.assertEqual(main(argv), 1)
            out.unlink()
            samples.write_text(_line(120))
            self.assertEqual(main(argv), 77)
