from unittest import TestCase

from bw28_notify import issuer_audit, lane_audit


class NotifyTests(TestCase):
    def test_ownership_and_flags(self):
        s = {"read_index_lane_" + k: v for k, v in {
            "jobs": 8, "retire_jobs": 4, "ticket_jobs": 8, "ticket_wakes": 1,
            "notify_jobs": 0, "wakes": 4,
        }.items()}
        self.assertEqual(lane_audit({"sdk": s}, 0, 1)["ticket_wakes"], 1)
        for k, v in (("retire_jobs", 3), ("ticket_wakes", 9), ("notify_jobs", 8), ("ticket_jobs", 0)):
            with self.assertRaises(ValueError):
                lane_audit(dict(s, **{"read_index_lane_" + k: v}), 0, 1)

    def test_per_poller_and_dedicated(self):
        config = "[URMA_POLL_CONFIG] rail=0 shard=0 pid=1 shards=1 cpu=3 pin_ok=1 spin=2 idle_us=256 stats=1"
        rows = ["[URMA_POLL_PARK] rail=0 shard=0 pid=1 tid=2 poll_errors=0 "
                f"stamp_ns={100*q} thread_cpu_ns={40*q} cqes={8*q} rests={10*q} idle_rests={6*q} "
                f"idle_ns={25*q} futex_waits={8*q} futex_timeouts={5*q} futex_again={q} idle_timeouts={4*q}"
                for q in (1, 2)]
        team = "[URMA_NATIVE_READ_TEAM_POOL] dedicated=1 calls=8 team_join=1"
        lines = [config, *rows, team]
        report = issuer_audit(lines, 1, 1, 256, 1)
        self.assertEqual(report["pollers"][0]["futex_waits"], 8)
        for bad in (lines[:-1], lines[:2], lines + [config], lines + [rows[0]],
                    lines + ["[URMA_POLL_ERROR]"], [config, rows[0], rows[1].replace("tid=2", "tid=3"), team],
                    [config, rows[0], rows[1].replace("futex_again=2", "futex_again=20"), team]):
            with self.assertRaises(ValueError):
                issuer_audit(bad, 1, 1, 256, 1)
        for params in ((1, 2, 256, 1), (1, 1, 0, 1), (1, 1, 256, 0)):
            with self.assertRaises(ValueError):
                issuer_audit(lines, *params)
