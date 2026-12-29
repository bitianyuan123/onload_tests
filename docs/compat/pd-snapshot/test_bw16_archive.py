import unittest

from bw16_archive import audit_pair, nl_counts, optical


def mock_pair():
    cfg = dict(tool="sparse", op="read", bytes=584, steps=50, burst=2, rows=128, paths="u0,u1",
               replay=True, stream=True, trace=False, provider_perf=False, perf="off")
    n = 2 * 128 * 50
    span = 2_000_000_000
    streams = [dict(wrs=n, completed=n, useful_bytes=n*584, begin_ns=0, end_ns=t, series_ns=t, posts=100,
                    peak=128, cqes=n) for t in (span, 1_640_000_000)]
    checks = dict.fromkeys(("replay","unprofiled","long_enough","busy","flows","lanes","all_sq",
                            "all_issuers","ring_progress"), True)
    return dict(config=cfg, issuer="A", coverage=dict(checks=checks,sustained=True),
                A=dict(streams=streams, binary_sha256="f"*64), B=dict(streams=[dict(memory=dict(plan_pages=8,kernel_kib=64))]*2),
                totals=dict(posts=200, wrs=2*n, useful_bytes=2*n*584, polls=1024, empty_polls=512,
                            issuer_cpu_ns=1_000_000_000),
                series=dict(cqes=2*n, GBps=2*n*584/span, wall_ns=span, useful_bytes=2*n*584,
                            common_active_fraction=.81, empty_poll_fraction=.5, global_lane_fraction=.81,
                            global_issuer_fraction=.81, min_crossing_fraction=1, lane_overlap_fraction=.99, duty=1))


class DeliveryTest(unittest.TestCase):
    def test_common_clock(self):
        pair = mock_pair()
        row = audit_pair(pair)
        self.assertEqual(row["GBps"], 25600*584/2_000_000_000)
        self.assertEqual(row["span_share"], .82)
        self.assertEqual(row["common_active"], .81)
        self.assertTrue(row["sustained"])
        for key, value in (("GBps", 2), ("common_active_fraction", .99), ("common_active_fraction", .79),
                           ("wall_ns", 1_000_000_000), ("cqes",1)):
            with self.subTest(field=key, value=value), self.assertRaises(ValueError):
                pair = mock_pair()
                pair["series"][key] = value
                audit_pair(pair)

    def test_nl_counter(self):
        snapshots = [(i, f"89005 {phase} {side}: port4 {v} 0 {v} 0 port5 {v} 0 {v} 0")
                     for i,(phase,v) in enumerate((("pre","0"),("post","0x200a000"))) for side in "AB"]
        out = nl_counts(snapshots,89005,4,2048*4*(4096+5))
        self.assertEqual(out["chip0_observed_share"],.5)
        self.assertEqual(out["chip0_ctph_by_port"],"33595392|33595392")
        with self.assertRaises(ValueError):
            nl_counts(snapshots,89004,4,1)
        with self.assertRaises(ValueError):
            nl_counts(snapshots + snapshots,89005,4,1)

    def test_unquoted_paths(self):
        columns = ("trial,paths,mode,bytes,rows,jettys,issuers,depth,chain,source_slots,source_seed,burst,"
                   "steps,schedule,order_group,cqe_group,status,series_GBps")
        row = "89005,u0,u1,u2,u3,stream,584,2048,1,1,512,128,32768,1337,4,4096,,,,local_complete,56.017"
        sections = {"batch.jsonl":[], "rate.jsonl":[], "rates-all.jsonl":[],
                    "ds-single-session.json":[(1,"[]")], "trial-index.csv":[(1,columns),(2,row)]}
        parsed, = optical(sections)
        self.assertEqual(parsed["paths"], "u0,u1,u2,u3")
        self.assertEqual(parsed["per_sq_budget"], 512)
        self.assertNotIn("sustained", parsed)
