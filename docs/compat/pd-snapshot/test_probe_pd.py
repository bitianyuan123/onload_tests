"""Spawned process SDK and probe test. Only the transport and hardware counters are simulated."""

import multiprocessing as mp
import unittest
from unittest.mock import patch

from hisparse_onload.testing import Buffer, NativeKVFixture, load_test_sdk

import probe_pd


class Fixture(NativeKVFixture):
    def __init__(self, objects, lock):
        super().__init__()
        self.objects = objects
        self.lock = lock
        self.stats = {
            "bytes": 0,
            "batches": 0,
            "intervals": 0,
            "rpc_calls": 0,
            "binds": 0,
            "completed": 0,
            "wrs": 0,
        }
        self.bound = set()

    def supports_native_reads(self):
        return True

    def native_read_stats(self):
        return dict(self.stats, resident_keys=len(self.bound))

    def release_native_reads(self):
        self.bound.clear()

    def native_read_intervals(self, mode, intervals, *, trusted):
        class Batch(list):
            native_calls = 1

            def compact_view(self, start, count):
                return b"".join(i.data for i in self[start : start + count])

        self.stats["batches"] += 1
        self.stats["intervals"] += len(intervals)
        self.stats["rpc_calls"] += int(mode == "worker")
        result = Batch()
        for key, start, length in intervals:
            if key not in self.bound:
                self.bound.add(key)
                self.stats["binds"] += 1
                self.stats["rpc_calls"] += int(mode == "client")
            for name in ("completed", "wrs"):
                self.stats[name] += 1
            self.stats["bytes"] += length
            result.append(Buffer(self.objects[key][start : start + length]))
        return result


def store(objects, lock, mode):
    return load_test_sdk().HiSparseStore(
        Fixture(objects, lock),
        1 << 20,
        integrity_mode="standard",
        native_read_mode=mode,
        native_read_trusted=mode == "client",
    )


def decoder(objects, lock, mode, pipe):
    with patch.object(probe_pd, "open_store", return_value=store(objects, lock, mode)):
        probe_pd.decode({"native_read_mode": mode}, "t", 128, pipe)


class Probe(unittest.TestCase):
    def test_adopt_after_producer_retirement(self):
        ctx = mp.get_context("spawn")
        for mode in ("worker", "client"):
            with self.subTest(mode=mode), ctx.Manager() as manager:
                objects, lock = manager.dict(), manager.Lock()
                p = store(objects, lock, mode)
                probe_pd.publish(p, "t")
                pipe, child = ctx.Pipe()
                proc = ctx.Process(target=decoder, args=(objects, lock, mode, child))
                proc.start()
                child.close()
                try:
                    self.assertEqual(probe_pd.recv(pipe), "acked")
                    p.finish_request("t")
                    pipe.send("retired")
                    result = probe_pd.recv(pipe)
                    self.assertEqual(result["hot"]["bytes"], 299008)
                    self.assertEqual(len(result["hot_read_ns"]), 128)
                    self.assertEqual(result["status"], "pass")
                    proc.join(timeout=10)
                    self.assertEqual(proc.exitcode, 0)
                    p.purge_requests_offline(["t"])
                    self.assertFalse(dict(objects))
                finally:
                    pipe.close()
                    if proc.is_alive():
                        proc.terminate()
                        proc.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
