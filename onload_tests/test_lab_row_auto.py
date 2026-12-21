"""Deterministic observers and accounting checks without CUDA or URMA."""

from copy import deepcopy
from unittest import TestCase

from hisparse_onload.lab_row_auto import AutoRows, MAPPED, audit_steps, routes


def step(policy, cost=100_000, *, hits=95, visible=None, through=None, place=True, count=100):
    mode = policy.current
    off, mapped, hybrid = mode == "off", mode in MAPPED, mode == "hybrid"
    moved = count if off else count-hits
    batches = int(moved != 0)
    metrics = dict(direct_transfers=batches, direct_bytes=584*moved, read_selected_bytes=584*count,
                   read_direct_visible_ns=visible if visible is not None else (50_000 if off else 5_000),
                   read_direct_descriptor_bytes=count*48, direct_slot_completions=1,
                   row_auto_drain_ns=through-cost if through is not None else 0,
                   row_auto_decision_ns=1000)
    metrics[f"row_auto_{mode}_tiles"] = 1
    if off:
        metrics["row_auto_bypass_rows"] = count
    else:
        direct = moved if mode == "direct" and place else 0
        metrics.update(row_cache_hits=hits, row_cache_misses=moved, row_cache_tiles=1,
                       row_cache_admissions=moved, row_cache_direct_rows=direct,
                       row_cache_fill_copy_bytes=(moved-direct)*584, row_cache_plan_ns=12000,
                       row_cache_hit_copy_bytes=0 if mapped else hits*584)
    if mapped:
        metrics.update(read_lab_mapped_payload_bytes=584*count, read_lab_mapped_launches=1)
        if hybrid:
            metrics.update(read_lab_hybrid_calls=batches, read_lab_hybrid_cold_bytes=584*moved,
                           read_lab_hybrid_tiles=1, read_direct_h2d_calls=batches, read_direct_h2d_bytes=584*moved)
    else:
        metrics.update(read_direct_h2d_calls=1, read_direct_h2d_bytes=count*632, read_direct_fused_h2d_calls=1)
    policy.note(metrics, count)
    policy.complete(cost, through if through is not None else cost)
    return dict(metrics=metrics, onload_ns=cost, attention_and_drain_ns=metrics["row_auto_drain_ns"]+1000)


def epoch(policy, cost=100_000, **kw):
    target, samples = policy.windows+1, []
    while policy.windows < target:
        samples.append(step(policy, cost, **kw))
    return samples


class Selection(TestCase):
    def test_admission(self):
        self.assertEqual(routes("local", None, True), ("off",))
        self.assertEqual(routes("fixture", None, False), ("off",))
        self.assertEqual(routes("remote", None, True), ("off", "compact"))
        self.assertEqual(routes("local", "compact", False), ("off", "compact"))
        for raw in ["off", "mapped", "hybrid", "compact,direct", "compact,compact", ""]:
            with self.assertRaises(ValueError):
                routes("remote", raw, False)
        with self.assertRaises(ValueError):
            AutoRows("remote", None, False, 584, 2)

    def test_four_candidates_and_replay(self):
        for winner in ("compact", "mapped", "direct", "hybrid"):
            with self.subTest(winner=winner):
                p = AutoRows("remote", "compact,mapped,direct,hybrid", True, 262144, 8)
                rows = epoch(p)
                self.assertEqual(len(rows), 6)
                for mode in p.routes[1:]:
                    self.assertEqual(p.current, mode)
                    rows += epoch(p, 50_000 if mode == winner else 80_000)
                self.assertEqual(p.current, winner)
                info = dict(row_auto=p.snapshot(), device="cuda", placement="remote", pipeline="event",
                            row_cache=dict(engine="native", capacity_rows=448, held_rows=0),
                            runtime=dict(fuse_h2d=True))
                audit_steps(info, rows)
                for index, metric in ((0, "row_auto_bypass_rows"), (7, "read_direct_descriptor_bytes"),
                                      (15, "read_lab_mapped_payload_bytes"), (22, "row_cache_direct_rows"),
                                      (-1, "read_lab_hybrid_cold_bytes"), (-2, "direct_slot_completions")):
                    bad = deepcopy(rows)
                    bad[index]["metrics"][metric] += 1
                    with self.assertRaises(ValueError):
                        audit_steps(info, bad)
                info["row_auto"]["decisions"][-1]["next"] = "off"
                with self.assertRaises(ValueError):
                    audit_steps(info, rows)

    def test_high_hit_is_not_sufficient(self):
        for name, cost, kw in (("compact", 106000, {}), ("compact", 96000, {}),
                               ("direct", 40000, {"place": False}), ("hybrid", 40000, {"hits": 100}),
                               ("compact", 40000, {"visible": 51_000}), ("compact", 40000, {"hits": 0}),
                               ("compact", 40000, {"count": 180}), ("mapped", 40000, {"through": 130_000})):
            with self.subTest(name=name, cost=cost, kw=kw):
                p = AutoRows("remote", name, True, 262144, 8)
                epoch(p)
                epoch(p, cost, **kw)
                self.assertEqual(p.current, "off")
                self.assertEqual(p.history[-1]["reason"], "no_gain")

    def test_drift_and_reprobe(self):
        p = AutoRows("remote", None, False, 262144, 4)
        epoch(p)
        epoch(p, 50_000)
        self.assertEqual(p.current, "compact")
        epoch(p, 52_000, hits=45)
        self.assertEqual(p.current, "off")
        self.assertEqual(p.history[-1]["reason"], "drift")
        for _ in range(80):
            epoch(p, 100000 if p.current == "off" else 60000)
        self.assertEqual(len(p.history), 64)
        self.assertEqual(p.snapshot()["decision_drops"], p.windows-64)
        self.assertIn("refresh", [item["reason"] for item in p.history])

    def test_same_hit_rate_different_source_costs(self):
        for transfer, expected in ((12000, "off"), (80000, "compact")):
            p = AutoRows("remote", "compact", False, 262144, 16)
            epoch(p, 75000 + transfer, visible=transfer)
            epoch(p, 75000 + 22000 + transfer // 20, visible=transfer // 20)
            self.assertEqual(p.history[-1]["hit"], 0.95)
            self.assertEqual(p.current, expected)

    def test_short_session_does_not_guess(self):
        p = AutoRows("remote", None, True, 262144)
        for _ in range(5):
            step(p)
        self.assertEqual(p.complete(0, 0), "off")
        self.assertEqual(p.completed, 5)
        self.assertFalse(p.history)
