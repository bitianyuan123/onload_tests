"""Local C-fixture cost of a completed 8-byte WRITE. No network, GPU or DataSystem."""

import argparse
import gc
import json
from mmap import mmap, PAGESIZE
from time import perf_counter_ns, thread_time_ns

from hisparse_onload.urma_host_cache import HostWriteQueues
from .test_append_urma import AppendQueueTests


def _trial(c, fast, count):
    n = (count + 512)*8
    c.slab = mmap(-1, ((n+PAGESIZE-1)//PAGESIZE)*PAGESIZE)
    c.queues = HostWriteQueues(c.lanes, c.wakeup, lambda **kw: None, lambda: None)
    window = c.window(n)
    w = c.writer(window.ticket, native_single=fast)
    enabled = gc.isenabled()
    try:
        for i in range(512):
            w.write([(0, 8*i, 8)], generation=23)
        intervals = [0]*count
        gc.disable()
        cpu = thread_time_ns()
        for i in range(count):
            start = perf_counter_ns()
            w.write([(0, 8*(i+512), 8)], generation=23)
            intervals[i] = perf_counter_ns()-start
        cpu = thread_time_ns()-cpu
        stats = w.stats()
        if (c.slab[:n] != bytes(c.source[:8])*(count+512) or stats["posted_wrs"] != count+512
                or stats["completion_events"] != count+512 or stats.get("native_single_hits", 0) != fast*(count+512)):
            raise ValueError("incorrect WRITE, completion count or fast-path coverage")
        intervals.sort()
        return dict(native=fast, hardware=False, bytes_per_write=8, measured=count, warmup=512,
                    cpu_ns=cpu//count, p50_ns=intervals[(count-1)//2], p99_ns=intervals[(99*count-1)//100])
    finally:
        if enabled:
            gc.enable()
        w.close()
        window.close()
        c.slab.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=4096)
    parser.add_argument("--pairs", type=int, default=5)
    args = parser.parse_args()
    if not 1000 <= args.count <= 100000 or not 1 <= args.pairs <= 50:
        parser.error("expected 1000..100000 samples and 1..50 pairs")
    AppendQueueTests.setUpClass()
    try:
        for i in range(args.pairs):
            for fast in ((True, False) if i % 2 else (False, True)):
                case = AppendQueueTests()
                case.setUp()
                try:
                    case.slab.close()
                    print(json.dumps(dict(pair=i+1, **_trial(case, fast, args.count))))
                    case.tearDown()
                finally:
                    case.doCleanups()
    finally:
        AppendQueueTests.doClassCleanups()


if __name__ == "__main__":
    main()
