"""Exercise the application evidence checks without a GPU, UDMA or Worker."""

from hashlib import sha256
import json
from math import ceil
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

import bw18_flow as flow
import extent_decode
from hisparse_onload.testing import load_test_sdk
import row_decode as rows
from test_cold_decode import GrantEndpoint


class Endpoint(GrantEndpoint):
    def native_read_stats(self):
        return dict(super().native_read_stats(), pending_drops=0)


def replay(steps=12, write="append", salt=1):
    _, warmup, _, check = flow.PHASES[steps]
    modules = {name: dict(sha256="d" * 64) for name in (
        "vllm.v1.hisparse.external_source", "vllm.v1.hisparse.plan_export", "yr.datasystem.hisparse",
        "yr.datasystem.kv_client", "yr.datasystem.lib.libds_client_py", "hisparse_onload.row_batch",
        "hisparse_onload.bridge", "hisparse_onload.batch_groups", "hisparse_onload.ops")}
    samples = []
    for i in range(1, steps + 1):
        append = 4 if i % 4 == 0 and write == "append" else 0
        h = 4 * (512 if i == 1 else 108 if i == 2 else 107)
        delta = dict(transfer=dict(read_index_batches=1, read_row_batches=1),
                     sdk=dict(read_index_batches=1, read_native_row_batches=1, read_native_calls=1,
                              read_native_client_calls=1, read_index_bytes=584 * h),
                     native=dict(wrs=h, completed=h, bytes=584 * h, batches=1))
        samples.append(dict(step=i, warmup=i <= warmup, append_rows=append, selected_bytes=(h + append) * 584,
                            history_misses=h, misses=h + append, mirror_ns=append, gather_ns=2, plan_export_ns=salt,
                            fence_ns=1, gather_host_ns=1, total_ns=append + 2 + salt, ready_ns=2 + salt,
                            process_cpu_ns=4, sha256="a" * 64, delta=delta))

    def stats(samples):
        return dict({k: sum(x["delta"]["native"][k] for x in samples)
                     for k in ("wrs", "completed", "bytes", "batches")}, rpc_calls=2)

    return dict(status="pass", scope="adapter-replay", framework="vllm", mode="client", writeback=write,
                requests=4, device="cuda:0", warmup=warmup, steps=steps, check=check, seed=4090, capture_steps=True,
                trace_sha256=flow.TRACE, modules=modules, layout="linear", row_bytes=584, integrity="standard",
                scoped_reads=True, read_policy="exact", native_rows_min=1, native_index_enabled=True,
                native_rows_enabled=True, settings=dict(HISPARSE_NATIVE_ROWS="required", HISPARSE_NATIVE_INDEX="required"),
                samples=samples, native_after_close=dict(resident_keys=0, releases=1), close_ns=4,
                open_and_plan_ns=6, prefill_ns=9, after_warmup=dict(native=stats(samples[:warmup])),
                after=dict(native=stats(samples), sdk=dict(read_native_client_calls=steps)))


def make_rows(root):
    for index, arm in enumerate(("native_rows", "indexed", "indexed", "native_rows")):
        path = root / ("ab" if index < 2 else "ba")
        path.mkdir(parents=True, exist_ok=True)
        inputs, outputs = sha256(), sha256()
        raw = b""
        for i, (n, count) in enumerate(rows.SHAPES):
            selected, expected = rows.trace(128, n, count, i + 12)
            inputs.update(selected)
            outputs.update(expected)
            access = rows.access_spec(selected, "c4")
            wrs, size = access["intervals"], access["unique_bytes"]
            sdk = dict(read_native_row_batches=1, read_native_ns=10, read_native_client_calls=1,
                       read_native_client_bytes=size, read_native_client_ranges=wrs)
            prefix = "read_index_" if arm == "indexed" else "read_native_row_"
            sdk.update({prefix + k: v for k, v in dict(batches=1, pages=access["unique_pages"],
                       bytes=size, intervals=wrs, misses=n * count, scopes=n, keys=access["parent_keys"]).items()})
            native = dict(wrs=wrs, completed=wrs, posts=ceil(wrs/16), bytes=size, intervals=wrs, batches=1,
                          rpc_calls=0, binds=0, event_mode_0_batches=1)
            wall = index + 30
            data = dict(step=i, requests=n, rows=count, table="local", layout="c4", bytes=n * count * 584,
                        row_input_sha256=sha256(selected).hexdigest(), access=access, calls=1, sdk=sdk, native=native,
                        cap=4, chain=16, peak_chains=1, peak_rails=1, wall_ns=wall, plan_ns=0, acquire_ns=wall,
                        cpu_ns=8, release_ns=2, release_cpu_ns=3, wall_plus_release_ns=wall+2, cpu_plus_release_ns=11)
            raw += json.dumps(data).encode() + b"\n"
        life = rows.Lifecycle()
        life.calls.update(dict.fromkeys((*rows.WRITE, *rows.HANDOFF), 4))
        del life.calls["repack"]
        life.calls["put_extent"] = life.calls["assemble"] = 8
        life.calls["retire"] = 1
        for k in life.calls:
            life.times[k + "_ns"] = life.times[k + "_cpu_ns"] = 2
        record = life.summary(SimpleNamespace(requests=4, pages=128, layout="c4"))
        record["input_sha256"] = rows.canonical_digest()
        report = dict(status="pass", mode="client", arm=arm, pattern="scatter", pages=128, requests=4,
                      steps=len(rows.SHAPES), warmup=12, layout="c4", page_bytes=37440, table="local", profile=False,
                      materialized_pages=512, materialize_ns=3, materialized_shallow_bytes=64, indexed_pages=512,
                      index_slots=4, index_build_ns=6, index_clear_ns=2, index_chunk_bytes=100, planes=False,
                      events=0, issuer_trace=False, lifecycle=record, digest=outputs.hexdigest(), inputs=inputs.hexdigest(),
                      raw_sha256=sha256(raw).hexdigest(), opened_ns=index*10+1, retired_ns=index*10+9,
                      window_used=0, closed_stats=dict.fromkeys(flow.LEASES, 0))
        (path / (arm + ".json")).write_text(json.dumps(report))
        (path / (arm + ".jsonl")).write_bytes(raw)


class Flow(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def check(self, kind, *records):
        files = []
        for i, record in enumerate(records):
            path = self.root / f"{i}.json"
            path.write_text(json.dumps(record))
            files.append(path)
        return flow.inspect(kind, files)

    def stores(self, mode):
        sdk = load_test_sdk()
        if not hasattr(sdk, "PageSlice"):
            self.skipTest("use the matching B089 or mainline SDK")
        a = Endpoint({})
        cfg = dict(integrity_mode="standard", native_read_mode=mode, native_read_trusted=mode=="client", profile=True,
                   extent_pages=64, request_index_format="compact")
        return [sdk.HiSparseStore(a, 8 << 20, native_read_prebind=x, **cfg) for x in ("lazy", "all")]

    def test_lease_conflict_and_revoke(self):
        for mode in flow.MODES:
            for case in ("stale", "revoked"):
                data = flow.fault_case(*self.stores(mode), case, "ticket")
                self.assertEqual(self.check("fault", data)["case"], case)
                data["final"]["resident_keys"] = 1
                with self.assertRaises(ValueError):
                    self.check("fault", data)

    def test_untrusted_requires_rpc_and_actual_denial(self):
        data = dict(scope="bw18-sdk-fault", case="untrusted", mode="client", rejection=flow.FAULTS["untrusted"],
                    publish_ns=3, window_used=0, purged_session=None, terminal="aborted", child_exit=0, before={},
                    after_reject=dict(bind_rpc_calls=1, resident_keys=0, grant_sets=0, held_keys=0, pending_drops=1))
        self.assertEqual(self.check("fault", data)["denied_bind_rpcs"], 1)
        data["after_reject"]["wrs"] = 1
        with self.assertRaises(ValueError):
            self.check("fault", data)

    def test_extent_rebuilds_content_and_seal_boundaries(self):
        p, d = self.stores("worker")
        pages = ceil((10 << 20) / 37440)
        args = SimpleNamespace(steps=128, pages=pages, policy="all", extent_pages=64, mode="worker",
                               commit_bind=False, pattern="mixed")
        write = extent_decode.publish(p, "ab", 0, pages, 64)
        result = extent_decode.decode(d, "ab", 0, args, lambda: p.finish_request("ab"))
        p.purge_requests_offline(["ab"])
        data = dict(vars(args), status="pass", concurrency=1, trusted_client=False, parallel_publish=True,
                    mib=10, live_bytes=(pages+2)*37440, cohort_ns=2500, publish_cohort_ns=450, handoff_cohort_ns=300,
                    publish=[write], retire_ns=[30], purge_ns=[50], index_format="hsp4", decode=[result])
        self.assertEqual(self.check("extent", data)["steady_rpc"], 126)
        result["samples"][64]["native"]["rpc_calls"] += 1
        with self.assertRaisesRegex(ValueError, "unexpected READ RPC"):
            self.check("extent", data)
        result["samples"][64]["native"]["rpc_calls"] -= 1
        result["digest"] = "9" * 64
        with self.assertRaisesRegex(ValueError, "content"):
            self.check("extent", data)

    def test_rows_recompute_and_reject_reversed_order(self):
        make_rows(self.root)
        self.assertEqual(flow.inspect("rows", [self.root])["cycles"], 1)
        name = self.root / "ba/indexed.json"
        report = flow.load(name)
        report["opened_ns"] = 1
        name.write_text(json.dumps(report))
        with self.assertRaisesRegex(ValueError, "order"):
            flow.inspect("rows", [self.root])

    def test_adapter_rechecks_every_step(self):
        data = replay()
        self.assertEqual(self.check("adapter", data)["phase"], "smoke")
        data["samples"][3]["delta"]["sdk"].clear()
        with self.assertRaises(ValueError):
            self.check("adapter", data)
        paired = [replay(128, "frozen", i+1) for i in range(3)]
        self.assertEqual(self.check("adapter", *paired)["phase"], "paired")
        with self.assertRaisesRegex(ValueError, "duplicated"):
            self.check("adapter", *([paired[0]] * 3))
        rollover = replay(260)
        self.assertEqual(self.check("adapter", rollover)["phase"], "rollover")
        rollover["samples"][255]["append_rows"] = 0
        with self.assertRaisesRegex(ValueError, "miss stream"):
            self.check("adapter", rollover)

    def test_sdk_probe_recomputes_bytes(self):
        from random import Random

        page = Random(4090).randbytes(37440)
        records = []
        for spans in ([[21319, 1]], *([[[21312, 576], [37160, 8]]] * 3)):
            body = b"".join(page[a:a+n] for a, n in spans)
            records.append(dict(ranges=spans, bytes=len(body), sha256=sha256(body).hexdigest(), acquire_ns=10))
        cold = dict(resident_keys=1, batches=1, bytes=1, wrs=1, completed=1, binds=1, rpc_calls=1)
        end = dict(cold, batches=4, bytes=1753, wrs=7, completed=7, hits=3)
        data = dict(scope="native-read-probe", mode="client", status="pass", object_kind=".m.data3.",
                    window_used=0, page_bytes=37440, row=37, before={}, after_cold=cold, after=end,
                    after_close=dict(end, resident_keys=0, releases=1), samples=records)
        self.assertEqual(self.check("adapter", data)["framework"], "sdk")
        records[2]["sha256"] = "0"*64
        with self.assertRaisesRegex(ValueError, "payload"):
            self.check("adapter", data)

    def test_status_alone_never_passes(self):
        for kind in ("rows", "fault", "adapter", "extent"):
            with self.assertRaises(ValueError):
                self.check(kind, dict(status="pass"))


if __name__ == "__main__":
    unittest.main()
