from collections import Counter
from contextlib import redirect_stdout
import io
from inspect import signature
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hisparse_onload.testing import Buffer, load_test_sdk
from . import lab_sdk_packed as sdk
from .test_sparse_probe import Client, IntervalBuffers


class _Client(Client):
    packed_singletons = False
    reject_singletons = False

    def __init__(self):
        super().__init__()
        self._client = SimpleNamespace(ReadIntervals=lambda: None, ReadPackedIntervals=lambda: None)

    def supports_exact_packed_intervals(self):
        return True

    def set_packed_intervals(self, enabled, *, singletons=False):
        self.packed_intervals, self.packed_singletons = enabled, singletons

    def read_intervals(self, requests):
        repeat = max(Counter(k for k, _, _ in requests).values())
        packed = self.packed_intervals and (self.packed_singletons or repeat > 1)
        result = IntervalBuffers(Buffer(self.objects[k][offset:offset+n]) for k, offset, n in requests)
        result.native_calls = 1 if packed else repeat
        if packed:
            if self.reject_singletons and repeat == 1:
                raise RuntimeError("Packed read needs a multi-interval object")
            self._client.ReadPackedIntervals()
        else:
            for _ in range(repeat):
                self._client.ReadIntervals()
        if self.packed_intervals:
            result.compact_view = lambda i, n: b"".join(v.data for v in result[i:i+n])
        return result


def _summary(n, ranges=9):
    return dict(status="VERIFIED", arm="exact", env=dict(HISPARSE_PACKED_INTERVALS="1"),
                totals=dict(read_native_calls=3, read_native_keys=6, read_sparse_pages=6,
                            read_sparse_ranges=ranges, read_sparse_bytes=96, read_exact_bytes=96, read_selected_bytes=96,
                            read_packed_singleton_calls=n, read_packed_singleton_keys=2*n))


def _calls(enabled):
    def interval(n):
        route = "ReadPackedIntervals" if enabled or n > 2 else "ReadIntervals"
        return dict(kind="interval", stage="read", warmup=False, ok=True, keys=2, ranges=n,
                    binding=route, binding_calls=1, bytes=32)
    return [interval(n) for n in (2, 4, 3)]


class SDKPackedTest(unittest.TestCase):
    def test_binding_must_match_the_whole_batch(self):
        for enable in (False, True):
            mode = "singletons" if enable else "packed"
            calls = _calls(enable) + [dict(stage="write", warmup=False), dict(stage="read", warmup=True)]
            evidence = sdk._worker_evidence(_summary(int(enable)), mode, calls)
            self.assertEqual(evidence["single_interval_batches"], 1)
            self.assertEqual(evidence["packed_singleton_keys"], 2 * enable)
        for bad in (dict(kind="page"), dict(ok=False), dict(binding_calls=2), dict(binding="ReadIntervals"),
                    dict(bytes=31), dict(ranges=3)):
            calls = _calls(True)
            calls[0].update(bad)
            with self.assertRaises(sdk.ProbeError):
                sdk._worker_evidence(_summary(1), "singletons", calls)

    def test_no_credit_for_direct_page_fallback_or_unobserved_traffic(self):
        for change in (dict(arm="urma-read"), dict(arm="local-direct"), dict(arm="page"),
                       dict(trace_dropped=1), dict(direct_options=dict(source="pool")),
                       dict(env=dict(HISPARSE_PACKED_INTERVALS="0"))):
            with self.assertRaises(sdk.ProbeError):
                sdk._worker_evidence({**_summary(1), **change}, "singletons")
        for change in (dict(read_sparse_fallback_pages=1), dict(direct_transfers=1),
                       dict(read_native_keys=7), dict(read_sparse_ranges=3), dict(read_sparse_bytes=97),
                       dict(read_packed_singleton_keys=5),
                       dict(read_packed_singleton_keys=0), dict(read_packed_singleton_calls=5)):
            data = _summary(1)
            data["totals"].update(change)
            with self.assertRaises(sdk.ProbeError):
                sdk._worker_evidence(data, "singletons")
        with self.assertRaises(sdk.ProbeError):
            sdk._worker_evidence(_summary(1), "packed")
        with self.assertRaises(sdk.ProbeError):
            sdk._worker_evidence(_summary(0), "singletons", _calls(True))
        calls = [_calls(True)[1]] * 3
        self.assertEqual(sdk._worker_evidence(_summary(0, 12), "singletons", calls)["single_interval_batches"], 0)

    def test_unsupported_sdk_is_blocked_before_worker_start(self):
        with TemporaryDirectory() as tmp, patch.object(sdk, "_sdk", side_effect=sdk.Unsupported("/private/path")), \
                patch.object(sdk.subprocess, "run") as run, redirect_stdout(io.StringIO()):
            out = Path(tmp) / "blocked"
            self.assertEqual(sdk.main(["worker", "--case", "remote-exact-2", "--out", str(out)]), 77)
            report = (out / "paired.json").read_text()
            self.assertEqual(json.loads(report)["status"], "BLOCKED")
            self.assertNotIn("/private/", report)
            run.assert_not_called()

    def test_probe_on_r9_store_with_mock_transport(self):
        module = load_test_sdk()
        if "singletons" not in signature(module._packed_batches).parameters:
            self.skipTest("R9 DataSystem Python SDK required for the store integration test")
        client = _Client()
        modules = {"yr.datasystem.hisparse": module,
                   "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: client)}
        with TemporaryDirectory() as tmp, patch.dict(sys.modules, modules), patch.object(sdk, "_sdk", return_value={}):
            config, out = Path(tmp)/"private", Path(tmp)/"result"
            config.write_text(json.dumps(dict(local=dict(host="reader", port=1), owner=dict(host="writer", port=2))))
            with patch.dict(os.environ, DS_BASE=str(config), A_ID="A", B_ID="B"), redirect_stdout(io.StringIO()):
                sdk.main(["probe", "--out", str(out)])
            payload = (out/"probe.json").read_text()
            self.assertNotIn(str(config), payload)
            tests = json.loads(payload)["controlled_reads"]
            self.assertEqual(tests["legacy"]["split"]["native_calls"], 2)
            self.assertEqual(tests["packed"]["split"]["native_calls"], 1)
            self.assertEqual(tests["packed"]["single"]["binding"], "ReadIntervals")
            self.assertEqual(tests["singletons"]["single"]["binding"], "ReadPackedIntervals")
            self.assertEqual(tests["singletons"]["mixed"]["packed_singleton_calls"], 0)
            self.assertEqual(client.objects, {"unrelated": b"preserve"})
            client.reject_singletons = True
            blocked = Path(tmp) / "blocked"
            with patch.dict(os.environ, DS_BASE=str(config), A_ID="A", B_ID="B"), redirect_stdout(io.StringIO()):
                self.assertEqual(sdk.main(["probe", "--out", str(blocked)]), 77)
            partial = json.loads((blocked / "probe.json").read_text())
            self.assertEqual(partial["status"], "BLOCKED")
            self.assertEqual(set(partial["controlled_reads"]), {"legacy", "packed"})
            self.assertEqual(client.objects, {"unrelated": b"preserve"})

    def test_worker_launch_pairs_and_marks_missing_positive(self):
        def child(cmd, *, check, env):
            self.assertTrue(check)
            self.assertEqual(cmd[cmd.index("--arm")+1], "exact")
            self.assertEqual(env["HISPARSE_PACKED_INTERVALS"], "1")
            path = Path(cmd[cmd.index("--out")+1])
            path.mkdir(parents=True)
            summary = dict(_summary(0), device="cuda", placement="local", samples=128, diagnostic=False)
            (path / "summary.json").write_text(json.dumps(summary))

        env = {k: k for k in ("VLLM", "LAB", "DS_BASE", "RESOLVER_LIB", "ATTENTION_LIB", "A_ID", "B_ID")}
        with TemporaryDirectory() as tmp, patch.dict(os.environ, env), patch.object(sdk, "_sdk", return_value={}), \
                patch.object(sdk.subprocess, "run", side_effect=child) as run, redirect_stdout(io.StringIO()), \
                patch.object(sdk.lab_review, "compare", return_value={}), patch.object(sdk.campaign, "report", return_value={}):
            out = Path(tmp) / "series"
            sdk.main(["worker", "--case", "local-exact-28", "--rounds", "2", "--out", str(out)])
            self.assertEqual([call.kwargs["env"]["HISPARSE_PACKED_SINGLETONS"] for call in run.call_args_list],
                             ["0", "1", "1", "0"])
            self.assertEqual(json.loads((out / "paired.json").read_text())["status"], "UNEXERCISED")

    def test_cpu_worker_still_uses_real_endpoints(self):
        env = {k: k for k in ("VLLM", "LAB", "DS_BASE", "A_ID", "B_ID")}
        for placement in ("local", "remote"):
            args = SimpleNamespace(device="cpu", case=f"{placement}-exact-28", steps=8, diagnose=True)
            argv = sdk._worker_args(args, Path("unused"), env)
            parsed = sdk.lab_staged.arguments(argv)
            self.assertEqual(parsed.config, Path("DS_BASE"))
            self.assertEqual(parsed.placement, placement)
            self.assertEqual((parsed.acquire, parsed.submit), (28, 28))
            self.assertTrue(parsed.verify_reclaim and parsed.worker and parsed.diagnose)
            self.assertIsNone(parsed.direct_config)
            self.assertEqual(sdk.lab_staged._options(parsed)["HISPARSE_PACKED_INTERVALS"], "1")
