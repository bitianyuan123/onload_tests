"""Offline NUMA and dependency reuse checks. Only a synthetic shell driver is executed."""
from contextlib import redirect_stdout
from hashlib import sha256
import io
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
import zipfile
from unittest.mock import patch

import bw12_build as b


class Placement(unittest.TestCase):
    def setUp(self):
        self.args = SimpleNamespace(exclude_nodes="0,2", nodes=None, jobs=None, mib_per_job=2048)
        self.nodes = {k: (set(range(k * 96, (k + 1) * 96)), 256 * 1024) for k in range(4)}

    def test_384(self):
        p = b.placement(self.args, self.nodes, {}, 1 << 20)
        self.assertEqual((p["nodes"], p["jobs"]), ("1,3", 192))
        self.assertFalse(b.ids(p["cpus"]) & b.ids("0-95,192-287"))
        self.args.nodes = "2,3"
        with self.assertRaises(ValueError):
            b.placement(self.args, self.nodes, {}, 1 << 20)
        self.args.nodes = None
        self.args.exclude_nodes = "0-2"
        with self.assertRaises(ValueError):
            b.placement(self.args, self.nodes, {}, 1 << 20)

    def test_limits(self):
        for caps, expected in (({"cpu": 8}, 8), ({"memory": 10 * 1024}, 4), ({"memory": 1024}, 0)):
            self.assertEqual(b.placement(self.args, self.nodes, caps, 1 << 20)["jobs"], expected)
        self.args.jobs = 40
        self.assertEqual(b.placement(self.args, self.nodes, {}, 1 << 20)["jobs"], 40)
        self.args.nodes = "3"
        self.assertEqual(b.placement(self.args, self.nodes, {}, 4096)["jobs"], 1)

    def test_ancestor_budget(self):
        with TemporaryDirectory() as d:
            root = Path(d)
            leaf = root / "user"
            leaf.mkdir()
            (root / "memory.max").write_text(str(5 << 30))
            (root / "memory.current").write_text(str(1 << 30))
            (root / "cpu.max").write_text("650000 100000\n")
            (leaf / "cpu.max").write_text("800000 100000\n")
            (root / "proc").write_text("0::/user\n")
            self.assertEqual(b.cgroup_limits(root, root / "proc"), {"cpu": 6, "memory": 4096})


class Incremental(unittest.TestCase):
    def test_dependency_record(self):
        with TemporaryDirectory() as d:
            folder = Path(d)
            entry = folder / ("grpc_" + sha256(b"gRPC build config").hexdigest())
            entry.mkdir()
            with self.assertRaises(ValueError):
                b.inspect_cache(folder, "key")
            record = entry / "gRPC_install.txt"
            record.write_text("gRPC build config")
            self.assertEqual(b.inspect_cache(folder, "key"), ["grpc"])
            record.write_text("old")
            with self.assertRaises(ValueError):
                b.inspect_cache(folder, "key")
            record.write_text("gRPC build config")
            (folder / ".bw12-abi").write_text("other")
            with self.assertRaises(ValueError):
                b.inspect_cache(folder, "key")

    def test_incremental_and_cold_driver(self):
        with TemporaryDirectory() as d:
            root = Path(d)
            ds, cache = root / "ds", root / "cache"
            scripts = ds / "scripts"
            scripts.mkdir(parents=True)
            (ds / "CMakeLists.txt").write_text("include(cmake/dependency.cmake)")
            driver = '''set -e
DATASYSTEM_DIR=$(dirname "$0")
test "$DATASYSTEM_DIR" = "$PWD"
test "$CMAKE_BUILD_PARALLEL_LEVEL" = 8
test "$CCACHE_COMPILERCHECK" = content
source "${DATASYSTEM_DIR}/scripts/build_cmake.sh"
[[ "$*" == "-r -M on -T on -X off -P "*' -j 8 -i on -o '* ]]
echo "-- Cache the third party libs to $DS_OPENSOURCE_DIR, build them"
echo "-- Protobuf found in $DS_OPENSOURCE_DIR/protobuf_abcdef..."
echo "-- Compiling brpc in $PWD/build..."
mkdir -p "${!#}"
printf '%s\\n' BUILD_WITH_URMA:BOOL=on BUILD_PIPLN_H2D:BOOL=ON BUILD_PYTHON_API:BOOL=ON >build/CMakeCache.txt
cp fixture.zip "${!#}/test.whl"
'''
            with zipfile.ZipFile(ds / "fixture.zip", "w") as package:
                for entry in ("datasystem_worker", "lib/libdatasystem.so", "lib/libdatasystem_worker.so",
                              "lib/libds_client_py.so"):
                    package.writestr("yr/datasystem/" + entry, b"fixture")
            (ds / "build.sh").write_text(driver)
            helper = '''if [[ "$WARMUP" == 1 ]]; then
  bash "${DATASYSTEM_DIR}/scripts/build_thirdparty.sh" "${BUILD_DIR}" "${BUILD_THREAD_NUM}" "${cmake_options[@]}"
fi
'''
            (scripts / "build_cmake.sh").write_text(helper)
            launcher = root / "numactl"
            launcher.write_text('#!/bin/bash\nset -e\ntest "$1" = --physcpubind=1,3\ntest "$2" = --membind=2\nshift 2\nexec "$@"\n')
            launcher.chmod(0o700)
            plan = dict(ds=str(ds), cache=str(cache), deps=str(cache / "deps"), identity="abi",
                        revision="abc", local=str(root), ccache=None, cpus="1,3", nodes="2", ccache_dir=str(root),
                        toolchain={"python":"/test"}, jobs=8)
            with patch.dict(os.environ, PATH=f"{root}:{os.environ['PATH']}"):
                for warmed in (False, True):
                    log = io.StringIO()
                    with patch.dict(os.environ, WARMUP=str(int(warmed))), redirect_stdout(log):
                        b.build(dict(plan, bounded_prebuild=warmed))
                    report = json.loads(log.getvalue().splitlines()[-1])
                    self.assertEqual(report["cache_hits"], ["Protobuf"])
                    self.assertEqual(report["compiled"], ["brpc"])
                    self.assertTrue(Path(report["wheel"]).is_file())
                    self.assertEqual(report["wheel_sha256"], sha256((ds / "fixture.zip").read_bytes()).hexdigest())
            flags = ds / "build/CMakeCache.txt"
            cache_data = flags.read_bytes()
            wheel = Path(report["wheel"])
            flags.write_bytes(b"CURL_VERSION:STRING=\xff\xfe\n" + cache_data.replace(b"\n", b"\r\n"))
            self.assertEqual(b.verify_release(ds,wheel), report["wheel_sha256"])
            for invalid in (cache_data.replace(b"=on", b"=on\xff"),
                            cache_data + b"BUILD_WITH_URMA:BOOL=on\n",
                            cache_data.replace(b"BUILD_WITH_URMA:BOOL=on", b"")):
                flags.write_bytes(invalid)
                with self.assertRaises(ValueError):
                    b.verify_release(ds,wheel)
            self.assertEqual((ds / "build.sh").read_text(), driver)
            self.assertEqual((scripts / "build_cmake.sh").read_text(), helper)
            self.assertEqual(len(list((ds / "output").glob("*/*.whl"))), 2)
            with self.assertRaises(ValueError):
                b.reserve(ds, dict(plan, toolchain={"python":"/other"}))

    def test_old_checkout_protected(self):
        with TemporaryDirectory() as d:
            ds = Path(d)
            (ds / "output").mkdir()
            with self.assertRaises(ValueError):
                b.reserve(ds, dict(identity="other", ds=d, deps=d, local="", ccache=None, toolchain={"python":"p"}))


if __name__ == "__main__":
    unittest.main()
