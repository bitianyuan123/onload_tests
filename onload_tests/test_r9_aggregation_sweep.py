"""Exercise site accounting without accepting planning counters as hardware evidence."""

from collections import Counter
from dataclasses import replace
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest

from hisparse_onload.rail_plan import plan_writes
from hisparse_onload.urma_pull import ReadResult, _plan
from . import r9_aggregation_sweep as sweep


class _Site:
    def __init__(self, *, aggregation, target, source, destination_bytes):
        self.aggregation = aggregation
        self.target, self.generation = target, 17
        self.src, self.dst = source, bytearray(destination_bytes)
        self.session = self
        self.closed = False
        self.counts = Counter(dict.fromkeys(sweep._COUNTS, 0))
        self.counts.update(private_key=77, post_cpu_ns=100, doorbells=123)

    def control_counts(self):
        return self.counts

    def reset(self, value):
        self.dst[:] = bytes([value]) * len(self.dst)

    def snapshot(self):
        return bytes(self.dst)

    def close(self):
        self.closed = True

    def read(self, spans, *, generation):
        return self._submit("read", spans, generation)

    def write(self, spans, *, generation):
        return self._submit("write", spans, generation)

    def _submit(self, route, spans, generation):
        assert self.generation == generation and not self.closed
        a = self.aggregation
        rails = tuple(range(a["rails"]))
        if route == "read":
            requests = _plan(spans, len(self.src), len(self.dst), rails, a["max_wr_bytes"], a["max_sge"], 1)
        else:
            self.counts["owner_rpc"] += 1
            requests = plan_writes(spans, source_bytes=len(self.src), destination_bytes=len(self.dst),
                                   rails=rails, max_wr_bytes=a["max_wr_bytes"], max_src_sge=a["max_sge"])
        moved, wrs, posts, sges = Counter(), 0, 0, 0
        limit = min(a["post_chain"], a["total_depth"] // len(rails))
        for rail in rails:
            queue = [r for r in requests if r.rail == rail]
            for i in range(0, len(queue), limit):
                posts += 1
                for wr in queue[i:i+limit]:
                    wrs += 1
                    sges += len(wr.src_sges)
                    at = wr.dst_offset
                    for off, n in wr.src_sges:
                        src, dst = (at, off) if route == "read" else (off, at)
                        payload = self.src[src:src+n]
                        if a["strategy"] == "pack":
                            payload = bytearray(payload)
                            self.counts["copy_bytes"] += n
                        self.dst[dst:dst+n] = payload
                        moved[str(rail)] += n
                        at += n
        self.counts[route + "_wrs"] += wrs
        self.counts.update(post_calls=posts, sges=sges, cqes=wrs, poll_calls=wrs, payload_bytes=sum(moved.values()),
                           doorbells=posts, post_cpu_ns=wrs*4)
        return ReadResult(sum(moved.values()), wrs, sges, posts, wrs, dict(moved))


def _small(**changes):
    return sweep.plan(**dict(dict(target="host", rounds=2, warmup=2, iterations=3, lists=[1], sges=[1],
                                  cq_batches=[16], depths=[32]), **changes))


class AggregationTests(unittest.TestCase):
    def test_plan_caps_controls_and_constant_depth(self):
        spec = sweep.plan(target="gpu", rails=2, read_sge_limit=4, write_sge_limit=9)
        cells = spec["cells"]
        self.assertEqual(len(cells), len({sweep._id(c) for c in cells}))
        for route, eligible in (("read", {1, 2, 4}), ("write", {1, 2, 4, 5, 6, 9})):
            group = [c for c in cells if c["route"] == route]
            self.assertEqual({c["max_sge"] for c in group}, eligible)
            for c in group:
                self.assertEqual(c["total_depth"] % c["rails"], 0)
                if c["cq_batch"] != 16 or c["total_depth"] != 32:
                    self.assertEqual((c["post_chain"], c["max_sge"]), (4, 4))
                    self.assertTrue(c["cq_batch"] == 16 or c["total_depth"] == 32)
            self.assertEqual({c["post_chain"] for c in group}, set(sweep._LISTS))
        for params in (dict(sges=[2]), dict(lists=[2]), dict(read_sge_limit=7), dict(rails=3),
                       dict(lists=[1, 33]), dict(strategies=["other"])):
            with self.subTest(params=params), self.assertRaises(ValueError):
                _small(**params)

    def test_paired_metrics_and_no_warmup_leak(self):
        spec = _small(lists=[1, 4], sges=[1, 4], cq_batches=[1, 16], depths=[4, 32],
                      strategies=["zero-copy", "pack"], rails=2, layouts=["guarded", "compact"])
        stream = StringIO()
        sweep.run(spec, _Site, stream)
        lines = stream.getvalue().splitlines()
        self.assertNotIn("private_key", stream.getvalue())
        self.assertEqual(len(lines), len(spec["cells"])*2)
        self.assertEqual(json.loads(lines[0])["cell"], json.loads(lines[-1])["cell"])
        rows = list(sweep.summary(spec, lines))
        self.assertEqual(len(rows), len(spec["cells"]))
        self.assertEqual(set.union(*(set(row["paired"]) for row in rows)), set(sweep._AXIS))
        for row in rows:
            self.assertFalse(row["physical_path_verified"])
            self.assertTrue(row["exploratory"])
            native = row["native"]
            self.assertEqual(native["payload_bytes"], 4672 * 6)
            self.assertEqual(native["copy_bytes"], 4672 * 6 if row["config"]["strategy"] == "pack" else 0)
            self.assertEqual(native["doorbells"], native["post_calls"])
            for key, item in row["paired"].items():
                control = rows[item["control"]]["config"]
                self.assertEqual([k for k in control if control[k] != row["config"][k]], [key])

    def test_chain_capacity_is_not_evidence_of_reduced_posts(self):
        spec = _small(lists=[1, 8], sges=[1, 4], patterns=["isolated"], layouts=["compact"], total_depth=1,
                      depths=[1])
        stream = StringIO()
        sweep.run(spec, _Site, stream)
        for row in sweep.summary(spec, stream.getvalue().splitlines()):
            if row["config"]["post_chain"] == 8:
                self.assertEqual(row["paired"]["post_chain"]["reduced_post_calls_rounds"], 0)
                self.assertEqual(row["wrs_per_post"], 1)
            if row["config"]["max_sge"] == 4:
                expected = 0 if row["config"]["route"] == "read" else spec["rounds"]
                self.assertEqual(row["paired"]["max_sge"]["reduced_cqes_rounds"], expected)

    def test_provider_failure_stops_and_closes(self):
        for field in ("worker_get", "owner_rpc", "fallbacks", "query_meta", "post_calls",
                      "write_wrs", "copy_bytes", "poll_calls", "missing", "applied", "receipt"):
            created = []
            def site(**kwargs):
                s = _Site(**kwargs)
                created.append(s)
                read = s.read
                if field == "missing":
                    del s.counts["worker_get"]
                elif field == "applied":
                    s.aggregation["max_sge"] += 1
                def wrong(*a, **kw):
                    result = read(*a, **kw)
                    if field == "receipt":
                        return replace(result, nbytes=1)
                    if field == "poll_calls":
                        s.counts[field] = 0
                    else:
                        s.counts[field] += 1
                    return result
                s.read = wrong
                return s
            stream = StringIO()
            with self.subTest(field=field), self.assertRaises(ValueError):
                sweep.run(_small(), site, stream)
            self.assertEqual(len(created), 1)
            self.assertTrue(created[0].closed)
            self.assertEqual(json.loads(stream.getvalue())["status"], "STOPPED")

    def test_summary_rejects_incomplete_mixed_and_changed_tallies(self):
        spec = _small()
        stream = StringIO()
        sweep.run(spec, _Site, stream)
        lines = stream.getvalue().splitlines()
        for bad in (lines[1:], lines[:-1], lines + lines[:1], lines[::-1]):
            with self.assertRaises(ValueError):
                list(sweep.summary(spec, bad))
        for field in ("campaign", "plan", "digest", "delta"):
            record = json.loads(lines[1])
            if field == "delta":
                record["native"]["payload_bytes"] += 1
            elif field == "digest":
                record["result"]["output_sha256"] = "x"
            else:
                record[field] = "x"
            with self.subTest(field=field), self.assertRaises(ValueError):
                list(sweep.summary(spec, [lines[0], json.dumps(record), *lines[2:]]))

    def test_cli(self):
        with tempfile.TemporaryDirectory() as folder:
            plan, runs, report = (str(Path(folder) / name) for name in ("plan", "raw", "report"))
            self.assertEqual(sweep.main(["plan", "--target", "host", "--iterations", "1", "--rounds", "1",
                                         "--warmup", "0", "--lists", "1", "--sges", "1", "--cq-batches", "16",
                                         "--depths", "32", "--output", plan]), 0)
            self.assertEqual(sweep.main(["run", "--plan", plan, "--factory", __name__ + ":_Site",
                                         "--output", runs]), 0)
            self.assertEqual(sweep.main(["summary", "--plan", plan, "--runs", runs, "--output", report]), 0)
            self.assertEqual(len(Path(report).read_text().splitlines()), 2)
