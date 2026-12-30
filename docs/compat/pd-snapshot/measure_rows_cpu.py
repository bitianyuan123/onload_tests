"""Build the checked-out row binding with a memory transport. No running Worker or GPU is used."""

import argparse
import hashlib
import importlib
import json
import os
from pathlib import Path
import platform
from subprocess import run
import sys
import sysconfig
from tempfile import TemporaryDirectory
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock


def build(ds, directory, includes, *, shm=False):
    source = (ds / "src/datasystem/pybind_api/pybind_register_kv.cpp").read_text()

    def section(a, b):
        begin = source.index(a)
        return source[begin:source.index(b, begin)]

    cpp = Path(__file__).with_name("rows_memory.cpp.in").read_text()
    cpp = cpp.replace("// FUNCTIONS", section("using ByteInterval = ", "template <bool packed>"))
    cpp = cpp.replace("// BUFFERS", section("        (void)py::class_<NativeRegion>",
                                            "        (void)py::class_<ReadOnlyMemoryViewBuffer"))
    cpp = cpp.replace("// METHODS", section('        .def("ReadNativeIntervals"', '        .def("PrepareNativeReads"'))
    path = Path(directory) / "rows_memory.cpp"
    if shm:
        header = (ds / "src/datasystem/common/object_cache/native_row_plan.h").read_text()
        if "ParentSlotsEnabled()" in header:
            cpp = "#define BW23_PARENT_SLOTS 1\n" + cpp
        cpp = "#define BW21_SHM 1\n" + cpp
    path.write_text(cpp)
    run([os.getenv("CXX", "g++"), "-std=c++17", "-O1", "-g0", "-fPIC", "-shared",
         "-I" + sysconfig.get_paths()["include"], "-I" + str(includes), "-I" + str(ds / "src"),
         str(path), "-o", str(path.with_suffix(".so"))], check=True)
    sys.path.insert(0, directory)
    return importlib.import_module("rows_memory")


def load_client(ds, binding):
    def stub(name, **attrs):
        module = sys.modules[name] = ModuleType(name)
        module.__dict__.update(attrs)

    stub("yr", __path__=[str(ds / "python/yr")])
    stub("yr.datasystem", __path__=[str(ds / "python/yr/datasystem")])
    api = MagicMock()
    api.StateValueBuffer = type("Buffer", (), {"GetSize": None, "ImmutableData": None})
    api.NativeReadPage = binding.NativeReadPage
    api.KVClient = binding.KVClient
    if hasattr(binding, "NativeRowIndex"):
        api.NativeRowIndex = binding.NativeRowIndex
    stub("yr.datasystem.lib", libds_client_py=api)
    stub("yr.datasystem.object_client", WriteMode=MagicMock(), CacheType=MagicMock(), ObjectClient=object,
         ClientTransportProtocol=MagicMock(), validate_transport_protocols=MagicMock())
    stub("yr.datasystem.service_discovery", ServiceDiscovery=object, CoordinatorServiceDiscovery=object)
    stub("yr.datasystem.util", Validator=MagicMock(), Context=object)
    from yr.datasystem.kv_client import KVClient

    client = object.__new__(KVClient)
    client._client = binding.KVClient()
    return client


def measure(sdk, mode, client, cycles, out, indexed=False):
    from row_decode import PAIRS, TIMINGS, check_sdk, counters, materialize, measure as acquire, row_indexes, trace
    from compare_extents import quantiles
    from probe_pd import delta, require
    from shared_decode import prepare, retire
    from test_adaptive_decode import Endpoint, LocalEndpoint

    objects = {}
    endpoint = Endpoint(objects, "deep")
    for method in ("native_read_groups", "native_read_intervals", "select_native_rows",
                   "plan_native_rows", "native_read_rows", "supports_native_rows"):
        setattr(endpoint, method, getattr(client, method))
    if indexed:
        endpoint.native_row_backend = client.native_row_backend
    opts = dict(integrity_mode="standard", native_read_mode=mode, native_read_trusted=mode == "client",
                extent_pages=64, request_index_format="compact", profile=True)
    p = sdk.HiSparseStore(LocalEndpoint(objects), 8 << 20, **opts)
    d = sdk.HiSparseStore(endpoint, 8 << 20, native_read_prebind="all", **opts)
    sources = prepare(p, d, SimpleNamespace(requests=4, pages=128, mode=mode), lambda *_: None)
    for key, data in objects.items():
        client._client.Save(key, data)
    arms = PAIRS["indexed" if indexed else "grouped"]
    for table in (("local",) if indexed else ("local", "compact")):
        pages, initial = materialize(sources, 128, table)
        for n, misses in ((1, 1), (2, 16), (2, 64), (4, 64)):
            reference = None
            for pos, arm in enumerate(arms + arms[::-1]):
                runs, profiles, digest = [], [], hashlib.sha256()
                with row_indexes(d, arm, pages) as (indexes, setup):
                    for i in range(8 + cycles):
                        rows, expected = trace(128, n, misses, i)
                        before = d.profile_snapshot()
                        sample, raw = acquire(d, arm, pages, rows, table == "local", indexes)
                        profile = delta(before, d.profile_snapshot())
                        require(raw == expected and not d.window_used, "incorrect payload or live lease")
                        check_sdk(arm, mode, n, misses, profile)
                        if i >= 8:
                            digest.update(raw)
                            runs.append([sample[k] for k in TIMINGS])
                            profiles.append({"sdk": {k: v for k, v in profile.items() if v}})
                if reference is None:
                    reference = digest.hexdigest()
                require(digest.hexdigest() == reference, "unpaired CPU replay")
                names = sorted({key for profile in profiles for key in profile["sdk"] if key.endswith("_ns")})
                details = [[profile["sdk"].get(key, 0) for key in names] for profile in profiles]
                record = dict(mode=mode, table=table, requests=n, rows=misses, arm=arm, order="ab" if pos < 2 else "ba",
                              **initial, **setup, digest=digest.hexdigest(), samples=runs,
                              latency={name: quantiles(list(series)) for name, series in zip(TIMINGS, zip(*runs))},
                              sdk=counters(profiles, "sdk"), profile_columns=names, profile_samples=details)
                print(json.dumps(record, separators=(",", ":")), file=out, flush=True)
    retire(p, d, sources)
    if objects:
        raise RuntimeError("objects remain after retirement")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ds", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--includes", type=Path, help="directory containing pybind11/pybind11.h")
    parser.add_argument("--cycles", type=int, default=128)
    parser.add_argument("--indexed", action="store_true", help="compare native_rows and indexed on local tables")
    args = parser.parse_args()
    if not 1 <= args.cycles <= 512:
        parser.error("expected 1 to 512 cycles")
    if args.includes is None:
        import pybind11
        args.includes = Path(pybind11.get_include())
    os.environ.update(HISPARSE_NATIVE_READ_GROUPS="1", HISPARSE_NATIVE_READ_SHARD_BYTES="0")
    with TemporaryDirectory() as directory:
        binding = build(args.ds.resolve(), directory, args.includes)
        client = load_client(args.ds.resolve(), binding)
        from yr.datasystem import hisparse
        from row_decode import TIMINGS
        with args.output.open("x") as out:
            print(json.dumps(dict(machine=platform.machine(), python=platform.python_version(),
                                  columns=TIMINGS, transport="CPU memory, no RPC, URMA or GPU",
                                  pair="indexed" if args.indexed else "grouped", warmup=8, cycles=args.cycles,
                                  sdk=hashlib.sha256(Path(hisparse.__file__).read_bytes()).hexdigest())), file=out)
            for mode in ("worker", "client"):
                measure(hisparse, mode, client, args.cycles, out, args.indexed)
