import json
from pathlib import Path
import tempfile
import unittest

from .r9_packed_trace import _FIELDS, scan


class PackedTraceTests(unittest.TestCase):
    def test_trace_join_and_loss_detection(self):
        with tempfile.TemporaryDirectory() as root:
            access, a, b = (Path(root) / s for s in ("get", "consumer", "source"))
            lead = " | ".join([""] * 5 + ["trace;cold", "step", ""])
            access.write_text(lead + "0 | DS_POSIX_GET\n")
            a.write_text(lead + "Query metadata from master: test, object_count: 1\n" +
                         lead + "HiSparse packed keys=4 intervals=8 hits=3 cold=1 owners=1 refresh=0\n")
            b.write_text(lead + "HiSparse packed source keys=4 intervals=8 dma=1\n")
            data = dict.fromkeys(_FIELDS, 0)
            data.update(status="VERIFIED", steps=2, full_hit_batches=1, read_native_keys=4,
                        read_native_calls=1, materialized_bytes=4 * 584)
            cases = [dict(tags=["trace", "hot"], result=data)]
            args = dict(a_access=[access], a_info=[a], b_info=[b], slots=4096)
            result, = scan(cases, **args)
            self.assertEqual((result["query_keys"], result["hint_hits"], result["dma_batches"]), (1, 3, 1))
            old = b.read_text()
            post = lead + "HiSparse packed URMA post wrs=2 sges=4 bytes=1168\n"
            source = old.rstrip() + " pin_us=1 gather_spans=8 gather_posts=2 sge_limit=2 chain_limit=2 merge=2\n"
            b.write_text(post * 2 + source)
            r, = scan(cases, **args)
            self.assertEqual(tuple(r[k] for k in ("post_calls", "posted_wrs", "posted_sges", "posted_bytes")),
                             (2, 4, 8, 2336))
            rail = lead + "HiSparse packed completed rail={} bytes={} posts={} threshold={}\n"
            for threshold, a_bytes, b_bytes in ((8192, 2336, 0), (1, 1168, 1168)):
                msg = (post * 2 + rail.format(0, a_bytes, a_bytes // 1168, threshold)
                       + rail.format(1, b_bytes, b_bytes // 1168, threshold) + source)
                b.write_text(msg)
                joined, = scan(cases, rails=2, **args)
                self.assertEqual((joined["rail_0_bytes"], joined["rail_1_bytes"]), (a_bytes, b_bytes))
                with self.assertRaises(ValueError):
                    scan(cases, rails=1, **args)
                for bad in (msg.replace("rail=1", "rail=0"), msg.replace("rail=1", "rail=3"),
                            msg.replace(f"threshold={threshold}", "threshold=17", 1),
                            msg.replace(f"rail=0 bytes={a_bytes}", "rail=0 bytes=1000"), post * 2 + source):
                    b.write_text(bad)
                    with self.assertRaises(ValueError):
                        scan(cases, rails=2, **args)
            for text in (old*2, "", old.replace("keys=4", "keys=3"), post+source, post+old, post*3+source,
                         post*2+source.replace("chain_limit=2", "chain_limit=1"),
                         (post*2+source).replace("bytes=1168", "bytes=1169")):
                b.write_text(text)
                with self.assertRaises(ValueError):
                    scan(cases, **args)

    def test_timed_steps_separate_directory_data_and_service(self):
        with tempfile.TemporaryDirectory() as root:
            access, a, b = (Path(root) / s for s in ("get", "consumer", "source"))
            lead = " | ".join([""] * 5 + ["trace;cold", "step", ""])
            access.write_text(lead + "0 | DS_POSIX_GET\n")
            info = (lead + "HiSparse packed keys=4 intervals=8 hits=4 cold=0 owners=1 refresh=0"
                    " local_ns=22 hint_ns=11 query_ns=0 route_ns=16 ways=4\n" +
                    lead + "HiSparse packed fetch keys=4 ranges=8 elapsed_ns=91000 code=0\n")
            a.write_text(info)
            b.write_text(lead + "HiSparse packed source keys=4 intervals=8 dma=0 pin_us=1"
                         " copy_or_plan_us=2 post_wait_us=0\n")
            data = dict.fromkeys(_FIELDS, 0)
            data.update(status="VERIFIED", steps=2, full_hit_batches=1, read_native_keys=4,
                        read_native_calls=1, materialized_bytes=4 * 584)
            args = dict(cases=[dict(tags=["hot", "trace"], result=data)], a_access=[access],
                        a_info=[a], b_info=[b], slots=4096, ways=4)
            details = []
            row, = scan(**args, details=details)
            self.assertEqual((row["data_without_directory_batches"], row["query_ns"], row["fetch_ns"]),
                             (1, 0, 91000))
            self.assertEqual((details[1]["owner_pin_ns"], details[1]["owner_copy_or_plan_ns"]), (1000, 2000))
            for bad in (info.splitlines()[0], info.replace("ways=4", "ways=1"), info.replace("code=0", "code=2"),
                        info.replace("ranges=8", "ranges=3"), info.replace("query_ns=0", "query_ns=1")):
                a.write_text(bad)
                with self.assertRaises(ValueError):
                    scan(**args)

    def test_archived_pairs(self):
        path = Path(__file__).resolve().parents[1] / "docs/compat/r9-metadata-events.jsonl"
        data = [json.loads(row) for row in path.read_text().splitlines()]
        self.assertEqual(len(data), 8)
        for a, b in zip(data[:4], data[4:], strict=True):
            self.assertEqual([a[k] for k in _FIELDS], [b[k] for k in _FIELDS])
            self.assertEqual((a["slots"], b["slots"]), (0, 4096))
            for r in (a, b):
                self.assertEqual(r["read_native_calls"], r["worker_get"])
                self.assertEqual(r["worker_get"], r["owner_calls"])
                self.assertEqual(r["hint_hits"] + r["query_keys"], r["owner_keys"])
                self.assertEqual(r["dma_batches"], 0)
                self.assertEqual(r["window_used"], 0)
