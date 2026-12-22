"""Matched host CPU comparison through the URMA C software fixture, with no device traffic."""

from contextlib import ExitStack
import ctypes as C
import json
import os
from statistics import median
from time import thread_time_ns
from unittest.mock import patch

from hisparse_onload.urma_owner import OwnerRegistration
from hisparse_onload.urma_pull import open_read_session
from .test_urma_read_queue import TestRegisteredReadQueue


def probe():
    with ExitStack() as stack:
        TestRegisteredReadQueue.setUpClass()
        stack.callback(TestRegisteredReadQueue.doClassCleanups)
        f = TestRegisteredReadQueue()
        stack.callback(f.doCleanups)
        f.setUp()
        source = C.create_string_buffer(bytes(range(256)) * 32, 8192)
        target = C.create_string_buffer(4096)
        for rails in (1, 2):
            with ExitStack() as group:
                sessions = {}
                for mode in ("python", "native"):
                    bindings = {str(i): (f.wrap(f.lib.test_read_lease(i + 1, source, target, 8192, 4096)),)
                                for i in range(rails)}
                    reg = OwnerRegistration(bindings, 4096, lambda **kw: None, lambda **kw: None, lambda: None)
                    with patch.dict(os.environ, HISPARSE_READ_PLANNER="native", HISPARSE_READ_ISSUER=mode,
                                    HISPARSE_READ_TIMING="0"):
                        sessions[mode] = open_read_session(
                            reg, rails=bindings, source_bytes=(8192,), read_library=f.lib, cq_batch=32,
                            generation=1, is_live=lambda g: g == 1, wait_reusable=lambda **kw: None,
                            max_wr_bytes=4096, queue_depth=32, max_dst_sge=4, post_chain=16,
                            batch_routing="contiguous", stripe_threshold_bytes=128)
                    group.callback(sessions[mode].close)
                for count in (1, 16, 64):
                    spans = [(0, i * 128, i * 64, 64) for i in range(count)]
                    expected = b"".join(source.raw[off:off + n] for _, off, _, n in spans)
                    samples = {mode: [] for mode in sessions}
                    posts = {}
                    loops = 128
                    for mode in ("python", "native", *(("python", "native", "native", "python") * 3)):
                        C.memset(target, 0xfa, 4096)
                        read = sessions[mode].read
                        start = thread_time_ns()
                        for _ in range(loops):
                            r = read(spans, generation=1)
                        samples[mode].append(round((thread_time_ns() - start) / loops))
                        posts[mode] = r.posts
                        if (r.wrs != count or r.completions != count or r.nbytes != count * 64 or
                                r.native_issue != (mode == "native") or target.raw[:count * 64] != expected):
                            raise AssertionError("invalid native READ fixture result")
                    if posts["python"] != posts["native"]:
                        raise AssertionError("mismatched READ post counts")
                    for mode, times in samples.items():
                        yield dict(issuer=mode, planner="native", rails=rails, wrs=count, wr_bytes=64,
                                   posts=posts[mode], calls_per_trial=loops, thread_ns=times[1:],
                                   median_thread_ns=median(times[1:]), physical_transport_verified=False)


if __name__ == "__main__":
    for row in probe():
        print(json.dumps(row, sort_keys=True))
