"""CPU-only READ scheduling and sparse C4 replay, excluding physical DMA and consumer fences."""

import json
from statistics import median
from time import thread_time_ns

from hisparse_onload.multirail import Completion
from hisparse_onload.urma_pull import RegisteredReadSession
from .r9_pull_loopback import _C4, direct_mock, setup


class _Queue:
    def __init__(self, rails):
        self.read_rails = rails
        self.events = []

    def post_chain(self, batch):
        self.events.extend(Completion(i, r, sum(n for _, n in local)) for r, i, local, _ in batch)
        return len(batch), None

    def wait_completions(self, *, timeout_s):
        events, self.events = self.events[::-1], []
        return events

    def wait_visible(self, *, timeout_s):
        pass

    def release(self):
        if self.events:
            raise AssertionError("unconsumed READ completion")


def _measure(call, loops, **settings):
    samples = []
    for trial in range(6):
        start = thread_time_ns()
        for _ in range(loops):
            call()
        elapsed = thread_time_ns() - start
        if trial:
            samples.append(round(elapsed / loops))
    return dict(**settings, calls_per_trial=loops, thread_ns=samples,
                median_thread_ns=median(samples), physical_transport_verified=False)


def probe():
    for rails in (("a",), ("a", "b")):
        session = RegisteredReadSession(
            _Queue(rails), rails=rails, source_bytes=(1 << 20,), destination_bytes=1 << 20,
            generation=1, is_live=lambda g: g == 1, wait_reusable=lambda **kw: None,
            max_wr_bytes=65536, queue_depth=64, post_chain=16, max_dst_sge=4, stripe_threshold_bytes=8192)
        try:
            for count in (1, 32, 128):
                spans = [(0, i * 8192, i * 4096, 4096) for i in range(count)]
                result = session.read(spans, generation=1, fanout=True)
                if not result.wrs == result.completions == count or result.nbytes != count * 4096:
                    raise AssertionError("unexpected READ plan")
                yield _measure(lambda: session.read(spans, generation=1, fanout=True),
                               200 if count > 32 else 400, rails=len(rails), wrs=count, wr_bytes=4096)
        finally:
            session.close()

    channel, tx, refs = setup("required", objects=16)
    release = tx.retain_read_cache(refs)
    dst = bytearray(_C4.page_bytes)
    with direct_mock():
        for count in (1, 4, 16):
            rows = [(ref, dst, _C4, _C4, [(7, i)]) for i, ref in enumerate(refs[:count])]
            row = _measure(lambda: tx.gather_batch(rows), 100, c4_pages=count, selected_bytes=584 * count)
            for i, ref in enumerate(refs[:count]):
                for base, n in ((0, 576), (36864, 8)):
                    lo, src = base + i * n, base + 7 * n
                    if dst[lo:lo+n] != channel.kv.objects[ref.key][src:src+n].tobytes():
                        raise AssertionError("bad C4 gather")
            yield row
    release()
    tx.close_reads()


if __name__ == "__main__":
    for sample in probe():
        print(json.dumps(sample, sort_keys=True))
