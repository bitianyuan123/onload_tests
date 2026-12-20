import contextlib
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from . import r9_wait as wait


def _line(ns, enter, tid=17, value="0x89"):
    kind = "enter" if enter else "exit"
    content = f"uaddr: 0x00, op: {value}, val: 0x00" if enter else value
    return f"17/{tid}  42.{ns:09}:  syscalls:sys_{kind}_futex: {content}\n"


def _meta(samples, scope="main"):
    return dict(pid=17, scope=scope, start_ns=42 * 10**9, end_ns=43 * 10**9, samples=samples)


def _call(start=20, width=5_000_000):
    return dict(tid=17, start_ns=42 * 10**9 + start, wall_ns=width, stage="read", warmup=False,
                ordinal=3, ok=True, thread_cpu_ns=500)


class FutexTest(unittest.TestCase):
    def test_complete_read_pairing_and_thread_filter(self):
        lines = [_line(10, False), _line(100, True),
                 "    fe3a pthread_cond_clockwait+0x14 (/private/libc.so.6)\n",
                 "    aa12 datasystem::Client<GetReqPb, GetRspPb>::RecvConnReply() (/private/libdatasystem.so)\n",
                 _line(110, True, 23), _line(120, False, 23, "0x0"), _line(4_000_100, False, value="0x0"),
                 _line(4_000_200, True, value="0x81"), _line(4_000_300, False, value="1"),
                 _line(6_000_000, True)]
        result = {}
        wait._stats(wait._pairs(lines, _meta(8, "process"), result), [_call()], 17, result)
        self.assertEqual(result["left_boundary_exits"], 1)
        self.assertEqual(result["right_boundary_enters"], 1)
        self.assertEqual(result["by_window"]["other_thread"]["wait_ns"], 10)
        self.assertEqual(result["by_window"]["read"]["WAKE"], 1)
        self.assertEqual(result["over_3ms_reads"]["get_reply_ns"], 4_000_000)
        self.assertEqual(result["complete_reads"]["with_get_reply"], 1)
        self.assertEqual(result["examples"][0]["op"], 137)
        self.assertNotIn("/private/", json.dumps(result))

    def test_classic_signed_futex_returns(self):
        rows = [_line(100, True, value="0x80"), _line(101, False, value="0xfffffffffffffff5"),
                _line(102, True), _line(120, False, value="0xffffffffffffff92")]
        pairs = list(wait._pairs(rows, _meta(4), {}))
        self.assertEqual([entry[4] for entry in pairs], [-11, -110])

    def test_no_false_attribution_to_SDK(self):
        events = [(17, 42_000_000_000 + x, 42_000_000_000 + y, 137, 0, ("GetReqPb", "RecvConnReply"))
                  for x, y in [(1, 2), (10, 22), (23, 24), (5_000_019, 5_000_022), (6_000_000, 6_000_001)]]
        result = dict(first_ns=42_000_000_001, last_ns=42_006_000_001)
        wait._stats(events, [_call()], 17, result)
        self.assertEqual(result["by_window"]["outside"]["pairs"], 2)
        self.assertEqual(result["by_window"]["boundary"]["pairs"], 2)
        self.assertEqual(result["complete_reads"]["with_get_reply"], 0)
        self.assertEqual(result["complete_reads"]["wait_ns"], 1)

    def test_no_wait_no_symbol_or_no_overlap_is_incomplete(self):
        for op, stack, call in [(129, (), _call()), (137, ("lib![unknown]",), _call()),
                                (137, ("lib!known",), _call(0))]:
            with self.assertRaises(wait.Incomplete):
                wait._stats([(17, 42_000_000_100, 42_000_000_150, op, 0, stack)], [call], 17,
                            dict(first_ns=42_000_000_001, last_ns=42_006_000_001))

    def test_rejects_lost_reordered_and_unpaired_records(self):
        for lines, n in [([_line(3, True)], 2), ([_line(1, True), _line(2, True)], 2),
                         ([_line(1, False), _line(2, False)], 2), ([_line(5, True), _line(3, False)], 2),
                         ([_line(3, True, 23)], 1), (["PERF_RECORD_LOST 1"], 1)]:
            with self.assertRaises(wait.Incomplete):
                list(wait._pairs(lines, _meta(n), {}))

    def test_overlap_truncated_or_foreign_client(self):
        with tempfile.TemporaryDirectory() as folder:
            d = Path(folder)
            for rows, lost in [([_call()], 1), ([_call(), _call()], 0), ([dict(_call(), tid=19)], 0)]:
                log = d / "client.jsonl"
                log.write_text("\n".join(map(json.dumps, rows)))
                (d / "summary.json").write_text(json.dumps(dict(status="VERIFIED", trace_dropped=lost,
                    client_sha256=wait._hash(log), sdk_samples=len(rows))))
                with self.assertRaises(wait.Incomplete):
                    wait._client(log, 17)

    def test_capture_is_scoped_and_checks_loss(self):
        def fake(command, out, name, timeout):
            self.assertIn("--no-inherit", command)
            self.assertIn("-t", command)
            self.assertIn("mono", command)
            self.assertIn("syscalls:sys_enter_futex", command)
            self.assertIn("syscalls:sys_exit_futex/call-graph=no/", command)
            (out / (name + ".err")).write_text("lost 12 events")
            return 0

        with (tempfile.TemporaryDirectory() as folder, patch.object(wait.shutil, "which", return_value="perf"),
              patch.object(wait, "_run", side_effect=fake), patch.object(wait, "Sampler") as sampler,
              contextlib.redirect_stdout(StringIO())):
            sampler.return_value.identity = 2
            path = Path(folder) / "new"
            self.assertEqual(wait.main(["capture", "--pid", "17", "--out", str(path)]), 77)
            self.assertEqual(json.loads((path / "summary.json").read_bytes())["reason"], "record_loss")

    def test_recvfrom_framed_get_proof(self):
        def socket_line(ns, enter, value="0x4"):
            return _line(ns, enter, value=value).replace("_futex:", "_recvfrom:").replace("op:", "fd:")

        recv = "    aa12 datasystem::Client<GetReqPb, GetRspPb>::RecvConnReply() (/test/libds.so)\n"
        lines = [socket_line(10, False), socket_line(100, True),
                 "    a1 UnixSockFd::Recv32() (/test/libds.so)\n",
                 "    a2 ZmqMsgDecoder::DecodeHdrLen(int) (/test/libds.so)\n", recv,
                 socket_line(4_000_100, False), socket_line(4_000_200, True),
                 recv, socket_line(4_000_300, False, "0x9"), socket_line(6_000_000, True)]
        result = dict(syscall="recvfrom")
        pairs = wait._pairs(lines, dict(_meta(6), syscall="recvfrom"), result)
        wait._stats(pairs, [_call()], 17, result)
        self.assertEqual(result["complete_reads"]["get_recv_bytes"], 13)
        self.assertEqual(result["complete_reads"]["get_recv_call_histogram"], {2: 1})
        self.assertEqual(result["over_3ms_reads"]["first_recv32_calls"], 1)
        self.assertEqual(result["over_3ms_reads"]["first_recv32_ns"], 4_000_000)
        self.assertEqual(result["over_3ms_reads"]["get_reply_ns"], 4_000_100)
        self.assertEqual(result["examples"][0]["operation"], "recvfrom")
        self.assertIsNone(result["examples"][0]["op"])

    def test_poll_timeout_and_errors_do_not_claim_successful_get(self):
        events = [(17, 42_000_000_100, 42_000_000_150, None, ret, ("GetReqPb::RecvConnReply",))
                  for ret in (0, -11)]
        for syscall in ("poll", "ppoll", "recvfrom", "recvmsg", "read"):
            result = dict(first_ns=42_000_000_001, last_ns=42_006_000_001, syscall=syscall)
            wait._stats(events, [_call()], 17, result)
            self.assertEqual(result["complete_reads"]["with_get_reply"], 0)
            self.assertEqual(result["by_window"]["read"]["return_-11"], 1)
            self.assertNotIn("returned_bytes", result["by_window"]["read"])

    def test_mixed_syscalls_are_not_pairable(self):
        with self.assertRaisesRegex(wait.Incomplete, "mixed_syscalls"):
            list(wait._pairs([_line(1, True), _line(2, False).replace("_futex:", "_read:")], _meta(2), {}))


class ClientTraceTests(unittest.TestCase):
    def test_native_binding_and_restore_after_limit_overflow(self):
        from types import SimpleNamespace

        class Reader:
            def __init__(self):
                self._client = SimpleNamespace(GetReadOnlyBuffers=lambda keys: [])

            def get_read_only_buffers(self, keys):
                return self._client.GetReadOnlyBuffers(keys)

        reader = Reader()
        store = SimpleNamespace(_reader=reader)
        client = reader._client
        with wait.ClientTrace(store, limit=1) as trace:
            reader.get_read_only_buffers(["private-key"])
            trace.ordinal = 2
            reader.get_read_only_buffers(["another-key"])
            with self.assertRaises(RuntimeError):
                with wait.ClientTrace(store):
                    pass
        self.assertEqual(trace.dropped, 1)
        sample, = trace.snapshot()
        self.assertEqual(sample["ordinal"], 2)
        self.assertEqual(sample["binding"], "GetReadOnlyBuffers")
        self.assertEqual(sample["binding_calls"], 1)
        self.assertNotIn("another-key", json.dumps(sample))
        self.assertIs(reader._client, client)
        self.assertNotIn("get_read_only_buffers", vars(reader))

    def test_probe_traces_read_phase_and_rejects_changed_trace(self):
        from . import r9_lease_probe as driver

        def connect(config, *, host_only):
            return driver.load_test_sdk().HiSparseStore(driver._PackedKV(), config["window_bytes"], profile=True,
                                                        integrity_mode=config["integrity_mode"],
                                                        packed_intervals=config["packed_intervals"])

        with tempfile.TemporaryDirectory() as folder, patch.object(driver, "open_store", side_effect=connect):
            for side in ("staged", "owner"):
                for policy in ("page", "exact"):
                    path = Path(folder) / f"{side}-{policy}"
                    report = driver.probe(dict(local={}), side=side, policy=policy, cache_pages=4,
                                          pattern="repeat", diagnose_dir=path)
                    self.assertTrue((path / "ready").exists())
                    self.assertEqual(report["sdk_samples"], 1)
                    self.assertEqual(report["trace_dropped"], 0)
                    log = path / "client.jsonl"
                    sample, = wait._client(log, wait.get_native_id())
                    self.assertEqual(sample["stage"], "read")
                    self.assertEqual(sample["keys"], 4)
                    self.assertEqual(sample["ordinal"], 0)
                    self.assertEqual(sample["ranges"], 8 if policy == "exact" else None)
                    log.write_text(json.dumps(dict(sample, ordinal=3)) + "\n")
                    with self.assertRaisesRegex(wait.Incomplete, "incomplete_client_trace"):
                        wait._client(log, wait.get_native_id())

    def test_ipc_feature_detection_overrides_only_reader(self):
        import sys
        from types import SimpleNamespace
        from . import r9_lease_probe as driver

        class B089:
            def __init__(self, enable_exclusive_connection=False):
                pass

        class Modern:
            def __init__(self):
                pass

        owner = {"host": "B"}
        session = dict(local={"host": "A"}, owner=owner)
        module = SimpleNamespace(KVClient=B089)
        with patch.dict(sys.modules, {"yr.datasystem.kv_client": module}), patch.object(driver, "open_store") as create:
            for side in ("staged", "owner"):
                for ipc in ("shared", "exclusive"):
                    driver._open(session, side, 4096, "strict", False, ipc)
                    options = create.call_args.args[0]
                    self.assertEqual(options["owner"], {"host": "B"})
                    self.assertEqual(options["local"]["host"], "A" if side == "staged" else "B")
                    self.assertEqual(options["local"]["enable_exclusive_connection"], ipc == "exclusive")
            self.assertEqual(session, dict(local={"host": "A"}, owner={"host": "B"}))
            module.KVClient = Modern
            self.assertIs(driver._ipc_reader(owner, "configured"), owner)
            with self.assertRaises(driver.Unsupported):
                driver._ipc_reader(owner, "exclusive")
        with contextlib.redirect_stdout(StringIO()) as output:
            rc = driver.main(["--ipc", "exclusive"])
        self.assertEqual(rc, 77)
        self.assertEqual(json.loads(output.getvalue())["ipc_requested"], "exclusive")
