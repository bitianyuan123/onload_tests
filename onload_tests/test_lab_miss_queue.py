"""Real host mailbox and CPU Worker replay, no CUDA driver needed."""

import os
from time import monotonic, sleep
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import numpy as np

from hisparse_onload import ops
from hisparse_onload.lab_miss_queue import Issuer
from .lab_campaign import _variants, child_env

_native = hasattr(ops._native(), "hisparse_lab_wait")
_fixture = os.getenv("HISPARSE_LAB_ROOT") and os.getenv("HISPARSE_VLLM_ROOT")


class Schedule(unittest.TestCase):
    def test_deferred_device_audit(self):
        from .lab_queue_graph import ReplayPath
        from .sparse_probe import ProbeError

        r = ReplayPath.__new__(ReplayPath)
        r.log = np.array([[2, 0, 0, 0, 0, 0, 0, 0], [1, 1, 0, 22, 3, -1, 0, 0],
                          [1, 1, 0, 108, 0, 0, 0, 0]], dtype=np.int32)
        r.cuda, r.capacity, r.queue = True, 2, SimpleNamespace(seq=1)
        m = dict(gpu_queue_seq=1, gpu_hit_rows=22, gpu_miss_rows=3)
        rows = [dict(metrics=m)]
        r.verify(rows)
        self.assertEqual(m["gpu_queue_wait_ns"], 2**32-1)
        for i, j in ((0, 0), (1, 0), (1, 1), (1, 2), (1, 3), (1, 4), (2, 4)):
            r.log[i, j] += 1
            with self.assertRaises(ProbeError):
                r.verify(rows)
            r.log[i, j] -= 1

    def test_opt_in_only(self):
        isolated = child_env(dict(HISPARSE_LAB_GRAPH="1", HISPARSE_LAB_MISS_QUEUE="1"))
        self.assertNotIn("HISPARSE_LAB_GRAPH", isolated)
        self.assertNotIn("HISPARSE_LAB_MISS_QUEUE", isolated)
        args = SimpleNamespace(cases=["native-graph", "pool-read-queue", "local-gpu-graph", "local"],
                               ablate=None, sequence="decode", policy="exact", fixture=False)
        cases = _variants(args)
        self.assertEqual(cases["local"][1], {})
        self.assertEqual(cases["native-graph"][1], {"HISPARSE_LAB_GRAPH": "1"})
        self.assertEqual(cases["pool-read-queue"][1]["HISPARSE_LAB_MISS_QUEUE"], "1")
        self.assertEqual(cases["local-gpu-graph"][1]["HISPARSE_LAB_MISS_QUEUE"], "0")


class Service:
    def __init__(self):
        self.events = []

    def start_issuer(self):
        self.events.append("start")

    def stop_issuer(self):
        self.events.append("stop")

    def read(self, pairs, spans):
        self.events.append("read")
        spans[:len(pairs), :2] = pairs

    def drain(self):
        self.events.append("drain")


@unittest.skipUnless(_native, "requires native host mailbox")
class Doorbell(unittest.TestCase):
    def setUp(self):
        raw = np.zeros(4160+32, dtype=np.int32)
        start = (-raw.ctypes.data % 128)//4
        self.mail = raw[start:start+4160]
        self.service = Service()
        self.worker = Issuer(self.mail, self.service)
        self.worker.start()
        self.addCleanup(self.worker.close)

    def submit(self, seq, count):
        m, lib = self.mail, self.worker.lib
        m[1] = count
        lib.hisparse_lab_store(m.ctypes.data, seq)
        limit = monotonic() + 2
        while lib.hisparse_lab_load(m.ctypes.data + 128) != seq:
            if monotonic() > limit:
                self.fail("no completion")
            sleep(0.00001)
        return m[33]

    def test_turnover(self):
        for seq in range(1, 129):
            self.mail[64:68] = (seq, 3, seq+1, 4)
            self.assertEqual(self.submit(seq, 2), 0)
            self.assertEqual(self.mail[1088:1094].tolist(), [seq, 3, 0, seq+1, 4, 0])
        self.worker.close()
        self.assertEqual(self.service.events, ["start"] + ["drain", "read"]*128 + ["drain", "stop"])
        self.assertEqual(self.worker.stats["notifications"], 128)

    def test_sequence_gap(self):
        self.assertEqual(self.submit(2, 1), 1)
        self.assertIsInstance(self.worker.error, ValueError)
        self.assertNotIn("read", self.service.events)

    def test_uncertain_stream_stops_polling_without_release(self):
        self.assertEqual(self.submit(1, 1), 0)
        self.worker.stop(isolate=True)
        self.worker.thread.join(2)
        self.assertFalse(self.worker.thread.is_alive())
        self.assertEqual(self.service.events, ["start", "drain", "read"])

    def test_invalid_count(self):
        self.assertEqual(self.submit(1, 513), 1)
        self.assertNotIn("read", self.service.events)

    def test_issuer_error(self):
        with patch.object(self.service, "read", side_effect=OSError("READ failed")):
            self.assertEqual(self.submit(1, 1), 1)
            self.assertIsInstance(self.worker.error, OSError)


@unittest.skipUnless(_native and _fixture, "requires Lab, Worker and CPU extensions")
class QueueWorker(unittest.TestCase):
    def replay(self, *args):
        from . import lab_staged as lab

        a = lab.arguments(["--lab-root", os.environ["HISPARSE_LAB_ROOT"], "--vllm-root",
                           os.environ["HISPARSE_VLLM_ROOT"], "--worker", "--arm", "local-direct",
                           "--window-bytes", "2471040", "--out", ".", "--verify-reclaim", *args])
        with patch.dict(os.environ, HISPARSE_LAB_GPU_HITS="1", HISPARSE_LAB_GPU_BYTES="262144",
                        HISPARSE_LAB_GRAPH="0", HISPARSE_LAB_JOIN_NEWEST="0", HISPARSE_LAB_MISS_QUEUE="1",
                        HISPARSE_LAB_KEEP_NEWEST=str(int(a.sequence == "decode"))):
            return lab.run(a)[:2]

    def test_real_worker_graph_binding(self):
        from .lab_worker import _Replay
        from .lab_queue_graph import ReplayPath

        step = _Replay.step
        calls = []

        def check(worker, *args):
            path = ReplayPath.__new__(ReplayPath)
            path.work, path.worker, path.native = worker.work, worker, False
            path._bind()
            calls.append(path.base)
            return step(worker, *args)

        with patch.object(_Replay, "step", check):
            self.replay("--sequence", "decode", "--steps", "2")
        self.assertEqual(calls, [64, 64])

    def test_queue_accounting(self):
        from .lab_staged import _check_gpu_submits, ProbeError

        s, rows = self.replay("--sequence", "decode", "--steps", "12")
        q, t = s["miss_queue"], s["totals"]
        self.assertEqual((q["notifications"], t["gpu_status_calls"], s["worker"]["swap_calls"]), (5, 0, 0))
        self.assertEqual((t["direct_bytes"], t["gpu_kept_newest"]), (688*584, 4))
        self.assertEqual((s["reclaim"]["versions"], s["reclaim"]["remaining"]), (67, 0))
        self.assertFalse(rows[-1]["metrics"]["gpu_plan_bytes"])
        rows[-1]["metrics"]["gpu_queue_seq"] -= 1
        with self.assertRaises(ProbeError):
            _check_gpu_submits(s, rows)

    def test_warm_no_request(self):
        s, _ = self.replay("--sequence", "second", "--warmup", "1", "--iterations", "8")
        self.assertEqual(s["miss_queue"]["notifications"], 1)
        for key in ("gpu_status_calls", "gpu_notice_calls", "gpu_plan_bytes", "gpu_miss_rows", "direct_bytes"):
            self.assertFalse(s["totals"].get(key))

    def test_service_failure_suppresses_attention(self):
        from . import lab_staged
        from hisparse_onload.lab_cold_service import ColdService

        with patch.object(ColdService, "read", side_effect=OSError("injected")) as read, \
                patch.object(lab_staged, "_decode", wraps=lab_staged._decode) as decode:
            with self.assertRaisesRegex(RuntimeError, "cold"):
                self.replay("--sequence", "decode", "--steps", "2")
            read.assert_called_once()
            self.assertTrue(all(call.args[2] for call in decode.call_args_list))
