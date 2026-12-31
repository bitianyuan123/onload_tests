"""CPU-only replay of the DS receive window to GPU descriptor path, using shared anonymous mmap."""

import argparse
from collections import Counter
from contextlib import ExitStack, contextmanager
import ctypes as ct
import json
from mmap import mmap
import os
from statistics import median
from time import perf_counter_ns, thread_time_ns
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from hisparse_onload import RowLayout, cpu_plan, ops
from hisparse_onload.layout import CompactSource
from hisparse_onload.mapped_read import ReadMappings, _DirectPlan
from hisparse_onload.packed_reads import _MappedPlan


class Window:
    hisparse_copy_registered = None

    def __init__(self, enabled, *, n=4096, stride=65536, offset=32, fragmented=False, slots=4):
        width = 656
        self.payload = n * width
        self.stride, self.offset, self.fragmented = stride, offset, fragmented
        self.pitch = ((offset + self.payload + stride - 1) // stride) * stride
        self.arena = mmap(-1, slots * self.pitch)
        self.base = ct.addressof(ct.c_char.from_buffer(self.arena))
        self.bound = max(262144, n) * width
        self.leases = [self._lease(i * self.pitch + offset) for i in range(slots)]
        layout = RowLayout.linear(64, width)
        rng = np.random.default_rng(314159)
        pairs = np.column_stack([rng.permutation(n), rng.permutation(n)]).astype(np.int32)
        self.spans = np.column_stack([pairs.astype(np.int64) * width, np.full(n, width, np.int64)])
        src = CompactSource._native(layout, SimpleNamespace(packed_size=self.payload), layout,
                                    pairs, self.bound, self.spans)
        self.items = [(None, None, src, layout, pairs)]
        self.scratch = np.empty(n * 48, np.uint8)
        self.counts = Counter()
        with patch.dict(os.environ, HISPARSE_DS_MAP_STRIDE_BYTES=str(stride),
                        HISPARSE_DS_MAP_DIRECT="0", HISPARSE_DS_MAP_RUNS=str(int(enabled))):
            self.pool = ReadMappings(len(self.arena), "cpu", self, ops._PinnedBudget(len(self.arena)))

    def _lease(self, start):
        return SimpleNamespace(view=memoryview(self.arena)[start:start + self.payload].toreadonly(),
                               shm_region=lambda: (self.base, len(self.arena), start, self.arena))

    def hisparse_map_host(self, address, size, flag, ptr):
        alias = address + (address - self.base if self.fragmented else 0)
        ct.cast(ptr, ct.POINTER(ct.c_void_p))[0] = alias
        return 0

    @staticmethod
    def hisparse_unmap_host(address):
        return 0

    def close(self):
        with self.pool.lock:
            for address in list(self.pool.regions):
                self.pool._remove(address)
        for lease in self.leases:
            lease.view.release()
        self.arena.close()

    @contextmanager
    def plan(self, i):
        with self.pool.plan([self.leases[i]], self.items, self.bound, self.counts,
                            direct=True) as (runs, payload):
            yield runs if isinstance(runs, _DirectPlan) else _MappedPlan(runs, payload, None)

    def replay(self, i, *, check=False):
        with self.plan(i) as plan:
            buf = self.scratch[:plan.wire_bytes]
            plan.pack(buf)
            if check:
                self._verify(i, buf.view(np.uint64).reshape(-1, 3))

    def _verify(self, i, out):
        src, dst, length = out.astype(np.int64).T
        relative = src - self.base
        if self.fragmented:
            block, delta = np.divmod(relative, 2 * self.stride)
            if np.any(delta + length > self.stride):
                raise AssertionError("fragmented alias crossed a mapping boundary")
            relative = block * self.stride + delta
        origins = relative - self.offset - i * self.pitch
        order = dst.argsort()
        slots = self.spans[:, 1].argsort()
        if (length.sum() != self.payload or np.any(length <= 0)
                or not np.array_equal(dst[order], np.cumsum(length[order]) - length[order])
                or np.any(dst % 656 + length > 656)
                or not np.array_equal(origins, self.spans[slots[dst // 656], 0] + dst % 656)):
            raise AssertionError("registered copy changed source, destination or length")


def trial(enabled, fragmented, iterations, slots, stride):
    with ExitStack() as stack:
        case = Window(enabled, fragmented=fragmented, slots=slots, stride=stride)
        stack.callback(case.close)
        for i in range(2 * slots):
            case.replay(i % slots, check=True)
        registered = case.counts["read_ds_map_registrations"]
        case.counts.clear()
        times = []
        start = thread_time_ns()
        for i in range(iterations):
            t = perf_counter_ns()
            case.replay(i % slots)
            times.append(perf_counter_ns() - t)
        cpu = thread_time_ns() - start
        if case.counts["read_ds_map_registrations"]:
            raise AssertionError("warm replay registered new memory")
        if case.counts["read_ds_map_run_batches"] != (iterations if enabled else 0):
            raise AssertionError("unexpected mapping path")
        return dict(enabled=enabled, fragmented=fragmented, slots=slots, stride=stride,
                    registered=registered, p50_ns=median(times), p99_ns=sorted(times)[(99 * iterations - 1) // 100],
                    cpu_ns_per_window=cpu / iterations, counters=case.counts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=512)
    parser.add_argument("--slots", type=int, default=4)
    parser.add_argument("--stride", type=int, default=65536, choices=(65536, 2097152))
    args = parser.parse_args()
    if not 1 <= args.iterations <= 100000 or not 1 <= args.slots <= 64:
        parser.error("expected 1..100000 iterations and 1..64 windows")
    if not hasattr(cpu_plan.library(), "hisparse_direct_window"):
        parser.error("set HISPARSE_OPS_LIBRARY to the CPU library built from spans.cpp")
    trials = [trial(bool(variant), fragment, args.iterations, args.slots, args.stride)
              for fragment in (False, True) for variant in (0, 1, 1, 0, 1, 0, 0, 1)]
    print(json.dumps(dict(scope="cpu_mmap_mock_registration", rows=4096, width=656,
                          iterations=args.iterations, trials=trials)))


if __name__ == "__main__":
    main()
