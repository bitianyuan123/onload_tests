import unittest
from compare_rounds import summarize


def pair(n):
    def info(name):
        return dict(profile=False, issuer_trace=False, gc_policy=dict(trace=False), raw_sha256=name,
                    lifecycle=dict(input_sha256="same"), events=2 if name.endswith("a") else 3)

    def costs(v):
        return {k: dict(p50=v, p99=2*v) for k in ("wall_ns", "wall_plus_release_ns", "cpu_ns")}

    return [dict(order=order, axis="events", runs={k: info(f"{n}{order}{k}") for k in "ab"},
                 by_shape={"4x64": dict(a=costs(4), b=costs(3))},
                 amortization=dict(measured_net_saving_ns=2)) for order in ("ab", "ba")]


class TestRounds(unittest.TestCase):
    def test_order_effect_and_reused_samples(self):
        self.assertEqual(summarize([pair(1), pair(2)])["shapes"][0]["ratios"], [.75] * 4)
        with self.assertRaisesRegex(ValueError, "repeated"):
            summarize([pair(1), pair(1)])

    def test_policy_drift_and_trace(self):
        for key in ["issuer_trace", "profile", "layout", "chain", "events", "pattern"]:
            with self.subTest(key=key):
                b = pair(2)
                b[1]["runs"]["a"][key] = True
                with self.assertRaises(ValueError):
                    summarize([pair(1), b])
