"""Offline cost attribution for verified Lab row pairs."""

from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from . import lab_row_cost as cost


def _phase(n, onload, cached):
    t = dict(framework_gather_ns=n * 95, read_ns=n * 80, read_direct_plan_ns=n * 10,
             read_direct_visible_ns=n * (10 if cached else 40), gather_submit_ns=n * 15,
             direct_transfer_ns=n * (7 if cached else 30), direct_lookup_ns=n * 2,
             direct_local_copy_ns=n * (4 if cached else 27), direct_transfers=n,
             direct_bytes=n * (584 if cached else 2336), read_selected_bytes=n * 2336)
    t["direct_local_copy_bytes"] = t["direct_bytes"]
    if cached:
        t.update(row_cache_hits=3 * n, row_cache_misses=n, row_cache_reused_bytes=2 * n * 584,
                 row_cache_fill_copy_bytes=n * 584, row_cache_hit_copy_bytes=n * 584,
                 row_cache_plan_ns=25 * n, row_cache_assemble_ns=8 * n)
    return dict(samples=n, timings=dict(onload_ns=dict(mean=onload, p99=onload + 7)), totals=t,
                output_sha256=f"output-{n}", selected_bytes=n * 2336)


def _summary(cached, delta=0):
    s = dict(status="VERIFIED", device="cpu", arm="local-direct", placement="fixture", sequence="decode",
             direct_policy="exact", pipeline="sync", warmup=0, diagnostic=False, tail_mode="commit",
             timing="end_sync", tile_pages=8, direct_options=dict(source="local-lease", slab_bytes=1 << 20),
             later_steps=_phase(2, 100 + delta, cached), **_phase(3, 120 + 2 * delta, cached))
    if cached:
        s["row_cache"] = dict(direct_fill=False, reuse_enabled=True)
    return s


class RowCostTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        orders = [["off", "s256"], ["s256", "off"]]
        cases = {key: dict(rounds=[]) for key in orders[0]}
        for i, order in enumerate(orders):
            for label in order:
                path = self.root / f"r{i:03d}" / label
                path.mkdir(parents=True)
                cached = label == "s256"
                s = _summary(cached, (6 if i else -2) if cached else 0)
                (path / "summary.json").write_text(json.dumps(s))
                cases[label]["rounds"].append(dict(onload_p99=s["later_steps"]["timings"]["onload_ns"]["p99"]))
        data = dict(baseline="off", workload="mock", cases=cases,
                    candidate_minus_baseline=dict(s256=dict(pooled_p99=dict(onload=dict(delta_ns=6)))))
        (self.root / "schedule.json").write_text(json.dumps(dict(orders=orders)))
        (self.root / "paired.json").write_text(json.dumps(data))

    def test_cold_distribution_distinguishes_equal_bytes(self):
        def shape(batches):
            return cost.cold_profile([dict(metrics=dict(direct_bytes=n * 584, direct_transfers=int(n > 0)),
                                           newest=0, onload_ns=70 + n) for n in batches], 72)

        burst, spread = shape([4, 0, 0, 0]), shape([1, 1, 1, 1])
        self.assertEqual(burst["2-8"]["totals"]["direct_bytes"], spread["one"]["totals"]["direct_bytes"])
        self.assertEqual(burst["none"]["steps"], 3)
        self.assertEqual(burst["2-8"]["in_global_tail"], 1)
        self.assertEqual(spread["one"]["totals"]["direct_transfers"], 4)
        self.assertEqual(spread["one"]["in_global_tail"], 0)
        with self.assertRaises(ValueError):
            cost.cold_profile([dict(metrics=dict(direct_bytes=577, direct_transfers=1))], 72)

    def test_reversed_order_and_non_additive_counters(self):
        out = StringIO()
        with redirect_stdout(out):
            cost.main([str(self.root), "--json"])
        report = json.loads(out.getvalue())
        c = report["candidates"]["s256"]
        self.assertEqual(report["samples_per_round"], dict(active=2, measured=3))
        self.assertEqual(c["measured"]["onload_ns"]["paired_deltas"], [-4, 12])
        self.assertEqual(c["active_pooled_p99"]["onload"]["delta_ns"], 6)
        a = c["active"]
        self.assertEqual(a["onload_ns"]["paired_deltas"], [-2, 6])
        self.assertEqual(a["row_hit_fraction"]["candidate"], .75)
        self.assertEqual(a["direct_bytes"]["delta"], -3504)
        self.assertEqual(a["host_payload_copy_bytes"]["candidate"], 3504)
        self.assertEqual(a["read_direct_visible_ns"]["delta"], -30)
        self.assertEqual(a["onload_except_visible_ns"]["delta"], 32)
        for k in ("baseline", "candidate", "delta"):
            self.assertEqual(sum(a[p][k] for p in cost._PARTS), a["onload_ns"][k])

    def test_optional_missing_stage_never_becomes_a_saving(self):
        path = self.root / "r001" / "s256" / "summary.json"
        s = json.loads(path.read_text())
        del s["later_steps"]["totals"]["row_cache_assemble_ns"]
        path.write_text(json.dumps(s))
        active = cost.report(self.root)["candidates"]["s256"]["active"]
        self.assertEqual(active["row_cache_assemble_ns"]["paired_deltas"], [8, None])
        self.assertIsNone(active["row_cache_assemble_ns"]["delta"])
        self.assertIsNone(active["read_other_ns"]["delta"])
        self.assertEqual(active["onload_ns"]["delta"], 2)

    def test_stale_or_unverified_pair(self):
        path = self.root / "r001" / "off" / "summary.json"
        for k, v in (("output_sha256", "different"), ("status", "FAILED"), ("samples", 4)):
            with self.subTest(k=k):
                path.write_text(json.dumps({**_summary(False), k: v}))
                with self.assertRaises(ValueError):
                    cost.report(self.root)

    def test_gpu_wait_and_auto_timing_are_not_separate_onload_slices(self):
        s = _summary(True)
        s.update(arm="urma-read", device="cuda", pipeline="event", row_auto=dict(epoch=16))
        t = s["totals"]
        del t["direct_local_copy_bytes"], t["direct_local_copy_ns"]
        t.update(direct_slot_wait_ns=600, direct_scatter_gpu_ns=750, read_direct_descriptors_ns=6,
                 gather_drain_release_ns=12, direct_post_ns=5, direct_poll_ns=7, row_auto_decision_ns=300,
                 row_auto_off_tiles=1, row_auto_compact_tiles=2, row_auto_bypass_rows=3)
        d = cost._cost(s, s)
        self.assertEqual(d["direct_slot_wait_ns"], 200)
        self.assertEqual(d["row_auto_decision_ns"], 100)
        self.assertEqual(d["served_by_cache_fraction"], .6)
        self.assertEqual(sum(d[k] for k in cost._PARTS), 120)

    def test_auto_local_off_only_has_no_cache_or_decision_cost(self):
        s = _summary(False)
        s["row_auto"] = dict(routes=["off"])
        s["totals"].update(row_auto_off_tiles=3, row_auto_bypass_rows=12)
        d = cost._cost(s, s)
        self.assertIsNone(d["row_hit_fraction"])
        self.assertEqual(d["served_by_cache_fraction"], 0)
        self.assertEqual(d["row_cache_plan_ns"], 0)
        self.assertEqual(d["row_auto_decision_ns"], 0)
        self.assertEqual(d["host_payload_copy_bytes"], d["direct_bytes"])

    def test_full_hit_cache_interleaved_with_bypassed_steps(self):
        s = _summary(True)
        s["row_auto"] = dict(routes=["off", "compact"])
        t = s["totals"]
        for key in ("row_cache_misses", "row_cache_fill_copy_bytes"):
            t.pop(key)
        t.update(row_auto_off_tiles=1, row_auto_bypass_rows=3, row_auto_compact_tiles=2,
                 row_cache_tiles=2, row_cache_full_tiles=2)
        result = cost._cost(s, s)
        self.assertEqual(result["row_hit_fraction"], 1)
        self.assertEqual(result["served_by_cache_fraction"], t["row_cache_hits"]/(3+t["row_cache_hits"]))
        self.assertEqual(result["direct_bytes"], t["direct_bytes"])

    def test_all_hits_and_invalid_intervals(self):
        s = _summary(True)
        t = s["totals"]
        for k in list(t):
            if k.startswith("direct_") or k in ("row_cache_misses", "row_cache_fill_copy_bytes"):
                del t[k]
        t.update(row_cache_tiles=3, row_cache_full_tiles=3)
        d = cost._cost(s, s)
        self.assertEqual(d["direct_transfer_ns"], 0)
        self.assertEqual(d["row_hit_fraction"], 1)
        t["row_cache_assemble_ns"] = t["read_ns"]
        with self.assertRaisesRegex(ValueError, "inconsistent nested"):
            cost._cost(s, s)


class TailTest(unittest.TestCase):
    def test_nearest_rank_and_exclusive_means(self):
        from .lab_row_cost import tail_slice
        data = [dict(run=0, step=i, onload_ns=i+20, newest=int(i % 4 == 0),
                     metrics=dict(framework_gather_ns=i+10, read_ns=i+5,
                                  row_cache_plan_ns=i, row_cache_misses=1)) for i in range(1, 101)]
        tail = tail_slice(data)
        self.assertEqual(tail["p99_ns"], 119)
        self.assertEqual(tail["tail"]["n"], 2)
        self.assertEqual(tail["tail"]["newest_steps"], 1)
        self.assertEqual(tail["tail"]["one_cold_row_steps"], 2)
        self.assertEqual(sum(tail["tail"]["exclusive_means_ns"].values()), 119.5)
        data[-1]["metrics"]["read_ns"] = 200
        with self.assertRaises(ValueError):
            tail_slice(data)


if __name__ == "__main__":
    unittest.main()
