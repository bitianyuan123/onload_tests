"""ABBA for actual CPU descriptors. No GPU registration, DMA or device timing."""
import argparse
import ctypes
import json
import runpy
import os
from contextlib import nullcontext
from pathlib import Path
from time import thread_time_ns
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from bw21_routes import case, compare
from hisparse_onload import cpu_plan, ops, packed_reads as pack
from hisparse_onload.resident import ResidentSource


def paired(label, count, configure, run, check):
    values = [[], []]
    for arm in [0, 1, 1, 0] * 3:
        configure(arm)
        for i in range(count + 5):
            start = thread_time_ns()
            result = run(i)
            duration = thread_time_ns() - start
            if i >= 5:
                values[arm].append(duration)
            if i < 2 or i == count + 4:
                check(result)
    print(json.dumps(dict(case=label, metric="thread_cpu_us", samples=len(values[0]),
                          p50_p99=[np.round(np.percentile(x, [50, 99]) / 1e3, 3).tolist() for x in values])))


def route(libs, count):
    for b, miss in ((64, 64), (256, 64), (256, 128)):
        for percent in (0, 50, 100):
            src, pairs, slots = case(b, miss, percent, 2027)
            src.cpu_plan = None
            reference = src.split(pairs, slots)
            scratch = {}

            def setup(arm):
                src.cpu_plan = libs[arm]
                scratch.clear()

            paired(f"route_{b}x{miss}_{percent}", count, setup,
                   lambda _: src.split(pairs, slots, scratch=scratch), lambda r: compare(reference, r))
    for kind in (np.int32, np.int64):
        for page in (32, 64, 128):
            src, pairs, slots = case(16, 64, 50, 2027, dtype=kind)
            src.page_rows = page
            pairs[:, 0] = (pairs[:, 0] // 64) * page + pairs[:, 0] % page
            src.cpu_plan = None
            reference = src.split(pairs, slots)
            src.cpu_plan = libs[1]
            compare(reference, src.split(pairs, slots))
            for column, value in ((0, -1), (1, slots), (1, pairs[0, 1])):
                bad = pairs.copy()
                bad[-1, column] = value
                try:
                    src.split(bad, slots)
                except ValueError:
                    continue
                raise AssertionError("invalid input accepted")


def views(lib, count):
    tensor = torch.empty(1 << 20, dtype=torch.uint8)[25:-7]

    def setup(arm):
        ops._READ_VIEWS = bool(arm)
        ops.clear_pack_cache()

    def check(view):
        if view.ctypes.data != tensor.data_ptr() or view.nbytes != len(tensor):
            raise AssertionError("byte view changed")

    paired("byte_view_cpu", count * 8, setup, lambda _: ops._bytes(tensor, True), check)

    def allocate(lib, size, device, scatter):
        if scatter:
            raise AssertionError("unexpected scatter")
        event = SimpleNamespace(record=lambda _: None, synchronize=lambda: None)
        return pack._Scratch(size, torch.empty(size, dtype=torch.uint8), None, event)

    def launch(dst, ptr, n, stream):
        launch.last = ptr, n
        return 0

    layer = SimpleNamespace(layout=1, guard=nullcontext(), public=SimpleNamespace(profile=False),
                            num_pages=65537, row_bytes=656, page_rows=64)
    layer.guard.check = lambda: None
    src = ResidentSource(layer, layer)
    src.shm[1:] = (np.arange(layer.num_pages - 1) + 1) * 64 * src.width
    src._direct = True
    src._defer = 0
    src.reuse = 2 << 20
    src.cpu_plan = SimpleNamespace(hisparse_copy_registered=launch, hisparse_mapped_pairs=lib.hisparse_mapped_pairs)
    rng = np.random.default_rng(2027)
    with (patch.object(torch.cuda, "device", nullcontext), patch.object(torch.cuda, "stream", nullcontext),
          patch.object(torch.cuda, "is_current_stream_capturing", lambda: False),
          patch.object(pack, "_allocate", allocate), patch.object(pack, "_REUSE_ALIAS", False)):
        for n in (256, 4096, 16384):
            raw = torch.empty(src.width * n, dtype=torch.uint8)
            layer._raw = lambda _: raw
            destination = SimpleNamespace(is_cuda=True, ndim=3, is_contiguous=lambda: True,
                                          shape=(n // 64, 64, src.width), element_size=lambda: 1)
            stream = SimpleNamespace(device=raw.device, cuda_stream=1)
            pairs = np.column_stack([rng.integers(64, 64 * layer.num_pages, n), rng.permutation(n)]).astype(np.int32)
            reference = np.column_stack((pairs.astype(np.uint64) * src.width, np.full(n, src.width, np.uint64)))

            def run(i):
                selected = pairs if i % 2 == 0 else pairs[:-37]
                src.gather(destination, selected, stream)
                return len(selected)

            def check(nrows):
                address, length = launch.last
                if length != nrows or ops._pinned_quota.used:
                    raise AssertionError("wrong count or descriptor leak")
                slot, = ops._pinned_quota.idle.values()
                if slot.host.data_ptr() != address:
                    raise AssertionError("submitted a stale descriptor pointer")
                actual = slot.host.numpy()[:length * 24].view(np.uint64).reshape(-1, 3)
                np.testing.assert_array_equal(actual, reference[:length])

            paired(f"mapped_history_{n}", count, setup, run, check)
        src.close()
        ops.clear_pack_cache()


def mirror(vllm, count):
    runs_type = runpy.run_path(str(vllm / "vllm/v1/hisparse/mirror_plan.py"))["MirrorRuns"]
    if getattr(runs_type, "replayable_mirrors", False) is not True:
        raise AssertionError("vLLM does not advertise replayable mirrors")
    for b in (64, 256):
        def accept(source, rows, stream):
            if not isinstance(rows, runs_type):
                rows = runs_type(rows)
            result = rows.single_rows(b, b + 1, 64)
            accept.seen += len(result)
            accept.last = result

        layer = SimpleNamespace(layout=1, guard=object(), num_pages=b+1, row_bytes=656, page_rows=64,
                                _mirror_plan=True, mirror=accept)
        src = ResidentSource(layer, layer, local_blocks=[False] + [True] * b)
        tensor = SimpleNamespace(shape=(1, b))
        batch = tuple((i, 64 * (i + 1) + 17, 1) for i in range(b))

        def run(i):
            rows = runs_type(batch)
            accept.seen = 0
            for _ in range(8):
                src.mirror(tensor, rows if accept.arm else iter(rows))
            return accept.seen

        def check(actual):
            if actual != 8 * b or accept.last != {i + 1: (17, i) for i in range(b)}:
                raise AssertionError("mirror plan mismatch")

        src._mirror_vector_min = 0
        paired(f"mirror_routing_8x{b}", count, lambda arm: setattr(accept, "arm", arm), run, check)
        accept.arm = 1
        paired(f"mirror_vector_8x{b}", count, lambda arm: setattr(src, "_mirror_vector_min", 64*arm), run, check)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("old", type=Path)
    parser.add_argument("new", type=Path)
    parser.add_argument("--iterations", type=int, default=80)
    parser.add_argument("--vllm", type=Path)
    args = parser.parse_args()
    if not 4 <= args.iterations <= 4096:
        parser.error("iterations must be between 4 and 4096")
    os.environ["HISPARSE_CPU_PLANS"] = "1"
    os.environ["HISPARSE_ROUTE64"] = "1"
    libs = [cpu_plan._configure(ctypes.CDLL(str(path.resolve()))) for path in (args.old, args.new)]
    route(libs, args.iterations)
    views(libs[1], args.iterations)
    if args.vllm:
        mirror(args.vllm, args.iterations)


if __name__ == "__main__":
    main()
