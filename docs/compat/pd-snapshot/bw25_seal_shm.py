#!/usr/bin/env python3
"""Replay DataSystem's confirmed pybind writes over anonymous SHM, without a DS deployment."""

import argparse
import importlib.util
import json
import os
import subprocess
import sysconfig
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns


def find_include(explicit):
    if explicit:
        candidates = [explicit]
    else:
        candidates = [Path("/usr/include"), Path("/usr/local/include")]
        for name in ("pybind11", "torch"):
            spec = importlib.util.find_spec(name)
            if spec is not None and spec.origin:
                candidates.insert(0, Path(spec.origin).parent / "include")
    for path in candidates:
        if (path / "pybind11/pybind11.h").is_file():
            return path
    raise SystemExit(
        "Pass --pybind-include pointing to the directory containing pybind11/pybind11.h"
    )


def build(args, work):
    source = args.ds / "src/datasystem/pybind_api/pybind_register_kv.cpp"
    text = source.read_text()
    sections = [
        (
            "std::vector<py::buffer_info> ImmutableBuffers(",
            "std::vector<std::pair<Status, bool>> SetImmutableBatchAndBind(",
        ),
        (
            "std::vector<std::tuple<Status, bool, bool>> WriteConfirmedEntries(",
            "std::vector<std::tuple<Status, bool, bool>> SetImmutableBatchConfirmed(",
        ),
    ]
    with (work / "bw25_seal_functions.inc").open("w") as out:
        for start, end in sections:
            offset = text.index(start)
            out.write(text[offset : text.index(end, offset)])
    module = work / "bw25_shm_native.so"
    subprocess.run(
        [
            args.cxx,
            "-std=c++17",
            "-fPIC",
            "-shared",
            "-pthread",
            "-O1",
            "-g0",
            "-I" + sysconfig.get_path("include"),
            "-I" + str(find_include(args.pybind_include)),
            "-I" + str(args.ds / "src"),
            "-I" + str(work),
            f"-DBW25_PAGE_BYTES={args.page_bytes}",
            str(Path(__file__).with_suffix(".cpp")),
            "-o",
            str(module),
        ],
        check=True,
    )
    spec = importlib.util.spec_from_file_location("bw25_shm_native", module)
    native = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(native)
    return native


def replay(native, args):
    client = native.Client()
    pool = native.Pool([-1] * args.writers, args.chunk)
    groups = [
        list(map(str, range(i, min(i + args.group, 256))))
        for i in range(0, 256, args.group)
    ]
    payloads = [
        [bytes([i ^ bit]) * args.page_bytes for i in range(256)] for bit in (0, 255)
    ]

    def submit(keys, parallel, payload):
        params = (
            keys,
            [payload[int(k)] for k in keys],
            native.Mode.normal,
            "mock",
            1,
            keys,
        )
        replies = client.parallel(*params, pool) if parallel else client.serial(*params)
        if replies != [(int(k), True, True) for k in keys]:
            raise RuntimeError("SHM receipt, order or grant mismatch")

    def check(payload):
        if any(client.page(i) != expected for i, expected in enumerate(payload)):
            raise RuntimeError("SHM payload mismatch")

    report = []
    for delay in (0, args.delay_us):
        client.delay_us = delay
        samples = {"serial": [], "parallel": []}
        for j, parallel in enumerate(
            [False, True] + [False, True, True, False] * args.repeats
        ):
            payload = payloads[j % 2]
            start = perf_counter_ns()
            for keys in groups:
                submit(keys, parallel, payload)
            elapsed = perf_counter_ns() - start
            check(payload)
            if j >= 2:
                samples["parallel" if parallel else "serial"].append(elapsed)
        report.append(
            {
                "injected_us_per_key": delay,
                "median_ms": {k: median(v) / 1e6 for k, v in samples.items()},
                "samples_ns": samples,
            }
        )
    client.delay_us = 0
    with ThreadPoolExecutor(2) as callers:
        attempts = [callers.submit(submit, keys, True, payloads[0]) for keys in groups]
        for task in attempts:
            task.result()
    check(payloads[0])
    stats = pool.stats()
    expected = 256 * (2 * (1 + 2 * args.repeats) + 1)
    if stats["seal_native_active"] != 0 or stats["seal_native_keys"] != expected:
        raise RuntimeError("incomplete SHM replay")
    if args.profile and not all(
        stats[f"seal_native_{k}_ns"] > 0 for k in ("worker_cpu", "queue", "submit")
    ):
        raise RuntimeError("incomplete native profiling")
    return {
        "backend": "anonymous_SHM_mock_SetImmutableEntry",
        "keys": 256,
        "page_bytes": args.page_bytes,
        "group": args.group,
        "samples": report,
        "stats": stats,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ds", required=True, type=Path, help="DataSystem checkout")
    parser.add_argument("--cxx", default=os.environ.get("CXX", "c++"))
    parser.add_argument("--pybind-include", type=Path)
    parser.add_argument("--page-bytes", type=int, default=656 * 64)
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--chunk", type=int, default=1)
    parser.add_argument("--group", type=int, default=32)
    parser.add_argument("--delay-us", type=int, default=100)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--profile", action="store_true")
    args = parser.parse_args()
    if not (
        1 <= args.group <= 256
        and 1 <= args.page_bytes <= 1 << 18
        and args.repeats > 0
        and args.delay_us > 0
        and 1 <= args.writers <= 16
        and 1 <= args.chunk <= 256
    ):
        parser.error(
            "invalid group, page size, repeat count, delay, writer count or chunk size"
        )
    os.environ["DS_NATIVE_SEAL_PROFILE"] = str(int(args.profile))
    with TemporaryDirectory() as d:
        print(json.dumps(replay(build(args, Path(d)), args), sort_keys=True))
