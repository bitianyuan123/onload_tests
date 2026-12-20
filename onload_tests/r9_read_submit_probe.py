"""Thread CPU cost of vector-READ submission to the software URMA fixture, excluding CQ polling."""

from contextlib import ExitStack
import json
from statistics import median
from time import thread_time_ns

from hisparse_onload.urma_read_queue import open_registered_read_group
from .test_read_segments import NativePoolTests


def probe():
    rows = []
    with ExitStack() as stack:
        NativePoolTests.setUpClass()
        stack.callback(NativePoolTests.doClassCleanups)
        t = NativePoolTests()
        stack.callback(t.doCleanups)
        t.setUp()
        t.p.add(range(4))
        view = stack.enter_context(t.p.peer.window(t.p.refs))
        reg = t.importer.bind(view, destinations=t.destinations, destination_bytes=128,
                              wait_activity=lambda **kw: None, confirm_drained=lambda **kw: None, release=lambda: None)
        group = open_registered_read_group(reg, rails=tuple(t.lanes), source_bytes=view.source_bytes,
                                           read_library=t.lib, post_chain=32, cq_batch=32)
        stack.callback(group.release)
        queue = group._queues["a"]
        for count in (1, 4, 16, 32):
            writes = [("a", i + 1, ((i * 4, 2), (i * 4 + 2, 2)), (i % 2, 13)) for i in range(count)]
            samples = []
            for epoch in range(8):
                elapsed = 0
                for _ in range(256):
                    start = thread_time_ns()
                    completion = queue.post_chain(writes)
                    elapsed += thread_time_ns() - start
                    records = queue.poll()
                    if len(records) < count:
                        records.extend(queue.poll())
                    if (completion != (count, None) or len(records) != count or
                            {e.wr_id for e in records} != set(range(1, count + 1))
                            or any(e.status or e.completed_bytes != 4 for e in records)):
                        raise AssertionError("unexpected READ completions")
                if epoch:
                    samples.append(round(elapsed / 256))
            rows.append(dict(wrs=count, sges=2*count, submissions_per_run=256, thread_ns=samples,
                             median_thread_ns=median(samples), physical_transport_verified=False))
    return rows


if __name__ == "__main__":
    for row in probe():
        print(json.dumps(row, sort_keys=True))
