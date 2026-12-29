"""Real local Git checkouts and a tiny synthetic DS driver. No UMDK or C++ build."""
from contextlib import ExitStack, redirect_stdout
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import bw18_build as b


DRIVER = """set -eu
DATASYSTEM_DIR=$(dirname "$0")
BUILD_DIR=$DATASYSTEM_DIR/build
BUILD_THREAD_NUM=$CMAKE_BUILD_PARALLEL_LEVEL
cmake_options=(setup)
export TEST_OUTPUT="${!#}"
echo "-- Cache the third party libs to $DS_OPENSOURCE_DIR, build them with $BUILD_THREAD_NUM parallelism."
export GENERATOR="Unix Makefiles"
if [[ "$*" == *"-n on"* ]]; then export GENERATOR=Ninja; fi
echo "-- Protobuf found in $DS_OPENSOURCE_DIR/protobuf_xyz"
echo "-- Compiling brpc in $PWD/build"
source "${DATASYSTEM_DIR}/scripts/build_cmake.sh"
"""
HELPER = """if true; then
  bash "${DATASYSTEM_DIR}/scripts/build_thirdparty.sh" "${BUILD_DIR}" "${BUILD_THREAD_NUM}" "${cmake_options[@]}"
fi
cmake() {
  case "$1" in
    setup) echo "setup" >> "$FIX/count";;
    --build) test "$4" = "$CMAKE_BUILD_PARALLEL_LEVEL"; test -z "${FAIL_BUILD:-}";;
    --install) python3 fixture.py;;
  esac
}
  cmake "${cmake_options[@]}" || exit 10
  cmake --build "${BUILD_DIR}" -j "${BUILD_THREAD_NUM}" || exit 11
  cmake --install "${BUILD_DIR}" || exit 12
  echo -e "---- [TIMER] Build source: 1 seconds"
  echo -e "-- build datasystem success!"
"""
FIXTURE = r'''import os, pathlib, subprocess, zipfile
out = pathlib.Path(os.environ["TEST_OUTPUT"])
out.mkdir(parents=True)
revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
with zipfile.ZipFile(out / "test.whl", "w") as z:
    prefix = "yr/datasystem/"
    z.writestr(prefix + ".commit_id", "[" + revision + "]")
    for entry in ("datasystem_worker", "lib/libdatasystem.so", "lib/libdatasystem_worker.so",
                  "lib/libds_client_py.so"):
        z.writestr(prefix + entry, b"test")
sdk = os.environ["FIX"]
pathlib.Path("build/CMakeCache.txt").write_text(
    f"CMAKE_INSTALL_PREFIX:PATH={out}\n"
    f"CMAKE_GENERATOR:INTERNAL={os.environ['GENERATOR']}\n"
    f"BUILD_THREAD_NUM:STRING={os.environ['CMAKE_BUILD_PARALLEL_LEVEL']}\n"
    "CMAKE_BUILD_TYPE:STRING=Release\nBUILD_HETERO:BOOL=off\nBUILD_WITH_URMA:BOOL=on\n"
    "BUILD_PIPLN_H2D:BOOL=on\nBUILD_PYTHON_API:BOOL=on\nURMA_INCLUDE_DIR:PATH=" + sdk +
    "\nURMA_LIBRARY:FILEPATH=" + sdk + "/liburma.so\n")
'''


class Build(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        root = self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.ds = ds = root / "source"
        for folder in ("source/cmake", "source/scripts", "ub/umdk/urma", "opensource_third_party"):
            (root / folder).mkdir(parents=True)
        for filename, body in {
                ".gitignore": "build/\noutput/\n",
                "build.sh": DRIVER,
                "scripts/build_cmake.sh": HELPER,
                "cmake/util.cmake": "", "cmake/options.cmake": "",
                "cmake/dependency.cmake": "include(external_libs/grpc.cmake)",
                "CMakeLists.txt": "include(cmake/dependency.cmake)",
                "code.cc": "first", "fixture.py": FIXTURE}.items():
            (ds / filename).write_text(body)
        (root / "liburma.so").write_bytes(b"fake")
        (root / "ub/umdk/urma/urma_api.h").write_text("v1")
        launcher = root / "numactl"
        launcher.write_text('#!/bin/bash\nset -eu\nshift 2\nexec "$@"\n')
        launcher.chmod(0o700)
        self.git("init", "-q")
        self.commit()
        stack.enter_context(patch.dict(os.environ, FIX=str(root), PATH=f"{root}:{os.environ['PATH']}"))
        stack.enter_context(patch.object(b.base, "topology", return_value={1: ({1, 2}, 8192)}))
        stack.enter_context(patch.object(b.base, "cgroup_limits", return_value={}))
        stack.enter_context(patch.object(b.base, "placement",
                                          side_effect=lambda *unused: dict(jobs=2, cpus="1,2", nodes="1")))
        self.args = b.parser().parse_args(["--ds", str(ds), "--cache", str(root / "cache"), "--nodes", "1",
                                          "--exclude-nodes", "0", "--local-libs", str(root), "--allow-cold"])

    def git(self, *args):
        subprocess.run(["git", "-C", self.ds, "-c", "user.name=test", "-c", "user.email=test@localhost",
                        *args], check=True, capture_output=True)

    def commit(self):
        self.git("add", ".")
        self.git("commit", "-qm", "local test")

    def build(self):
        with redirect_stdout(io.StringIO()):
            return b.execute(b.prepare(self.args), self.args)

    def test_reuses_wheel_across_clones_and_incremental_checkout(self):
        original = self.build()
        self.assertEqual(original["mode"], "new-tree")
        self.assertEqual(set(original["stage_s"]), {"configure", "compile", "install", "package"})
        self.assertEqual(original["compiled"], ["brpc"])
        self.assertEqual(original["cache_hits"], ["Protobuf"])
        self.assertFalse((self.ds / "build").exists())
        slot = Path(b.prepare(self.args)["slot"])
        self.assertEqual(b.prior_cache(slot / "src/build"), Path(b.prepare(self.args)["deps"]))
        older = self.ds
        self.ds = self.args.ds = self.root / "another"
        subprocess.run(["git", "clone", "--depth=1", "-q", older.as_uri(), self.ds], check=True)
        self.args.require_hit = True
        self.assertEqual(self.build()["mode"], "hit")
        self.assertEqual((self.root / "count").read_text(), "setup\n")
        old = (slot / "src/build.sh").stat().st_mtime_ns
        (self.ds / "code.cc").write_text("second")
        with self.assertRaisesRegex(ValueError, "dirty"):
            self.build()
        self.commit()
        with self.assertRaisesRegex(ValueError, "cache miss"):
            self.build()
        self.args.require_hit = False
        second = self.build()
        self.assertEqual(second["mode"], "incremental")
        self.assertEqual((slot / "src/build.sh").stat().st_mtime_ns, old)
        self.assertNotEqual(original["wheel_sha256"], second["wheel_sha256"])
        self.args.ds = older
        self.assertEqual(self.build()["wheel_sha256"], original["wheel_sha256"])
        self.assertEqual((self.root / "count").read_text(), "setup\nsetup\n")

    def test_rejects_corruption_and_sdk_drift(self):
        result = self.build()
        (self.root / "liburma.so").write_bytes(b"new")
        with self.assertRaisesRegex(ValueError, "SDK changed"):
            self.build()
        self.args.rebuild = True
        with self.assertRaisesRegex(ValueError, "SDK changed"):
            self.build()
        self.args.rebuild = False
        (self.root / "liburma.so").write_bytes(b"fake")
        wheel = Path(result["wheel"])
        with self.assertRaisesRegex(ValueError, "revision mismatch"):
            b.verify(wheel, Path(result["flags"]), "wrong", result["wheel_sha256"])
        with wheel.open("ab") as stream:
            stream.write(b"trailing")
        with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
            self.build()

    def test_failure_does_not_publish_and_missing_cache_is_visible(self):
        p = b.prepare(self.args)
        self.assertEqual(p["missing_deps"], ["brpc", "grpc", "protobuf", "rocksdb"])
        self.assertFalse(Path(p["slot"]).exists())
        self.args.allow_cold = False
        with self.assertRaisesRegex(ValueError, "heavy dependencies"):
            self.build()
        self.args.allow_cold = True
        with patch.dict(os.environ, FAIL_BUILD="1"), self.assertRaisesRegex(ValueError, "build failed"):
            self.build()
        self.assertFalse(b.prepare(self.args)["wheel_candidate"])
        self.assertEqual(self.build()["mode"], "new-tree")

    @unittest.skipUnless(shutil.which("ninja"), "ninja unavailable")
    def test_ninja_and_dependency_jobs(self):
        self.args.ninja = True
        with self.assertRaisesRegex(ValueError, "cold dependencies"):
            self.build()
        deps = Path(b.prepare(self.args)["deps"])
        for lib in ["grpc", "brpc", "protobuf", "rocksdb"]:
            directory = deps / (lib + "_" + b.file_hash(self.ds / "cmake/options.cmake"))
            directory.mkdir(parents=True)
            (directory / (lib + "_install.txt")).touch()
        result = self.build()
        self.assertEqual((result["generator"], result["jobs"]), ("Ninja", 2))
        p = b.prepare(self.args)
        with self.assertRaisesRegex(ValueError, "jobs"):
            b.stages(result["log"], Path(p["slot"]) / "src", dict(p, jobs=1))

    def test_adopt_same_revision_and_abi_only(self):
        first = self.build()
        old = b.prepare(self.args)
        old["ds"] = str(Path(old["slot"]) / "src")
        self.args.cache = self.root / "new-cache"
        self.args.deps = Path(old["deps"])
        report = self.args.adopt_report = self.root / "report"
        report.write_text(json.dumps(dict(old, identity="incorrect")) + "\n" + json.dumps(first))
        with self.assertRaisesRegex(ValueError, "differs in identity"):
            self.build()
        report.write_text(json.dumps(old) + "\n" + json.dumps(first))
        imported = self.build()
        self.assertEqual(imported["mode"], "adopt")
        self.assertNotEqual(imported["wheel"], first["wheel"])
        self.assertEqual(imported["wheel_sha256"], first["wheel_sha256"])
        shutil.rmtree(Path(old["slot"]))
        self.args.adopt_report = None
        self.assertEqual(self.build()["mode"], "hit")
        self.assertEqual((self.root / "count").read_text(), "setup\n")


class Resources(unittest.TestCase):
    def test_v1_cpu_and_memory_ancestors(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            proc = root / "cgroup"
            proc.write_text("2:cpuacct,cpu:/parent/job\n3:memory:/parent/job\n")
            cpu, mem = root / "cpu,cpuacct/parent", root / "memory/parent/job"
            cpu.mkdir(parents=True)
            mem.mkdir(parents=True)
            (cpu / "cpu.cfs_quota_us").write_text("12700000")
            (cpu / "cpu.cfs_period_us").write_text("100000")
            (mem / "memory.limit_in_bytes").write_text(str(128 << 30))
            (mem / "memory.usage_in_bytes").write_text(str(12 << 30))
            self.assertEqual(b.base.cgroup_limits(root, proc), {"cpu": 127, "memory": 116 << 10})

    def test_no_unbounded_numa_parallelism(self):
        nodes = {i: (set(range(96 * i, 96 * (i + 1))), 180 << 10) for i in range(4)}
        args = b.parser().parse_args(["--ds", ".", "--cache", "..", "--exclude-nodes", "0,2"])
        placement = b.base.placement
        self.assertEqual(placement(args, nodes, {}, 1 << 20)["jobs"], 192)
        self.assertEqual(placement(args, nodes, {"cpu": 122}, 1 << 20)["jobs"], 122)
        self.assertEqual(placement(args, nodes, {"memory": 60 << 10}, 1 << 20)["jobs"], 34)
        args.mib_per_job = 2048
        self.assertEqual(placement(args, nodes, {}, 1 << 20)["jobs"], 153)
        args.nodes = "2,3"
        with self.assertRaisesRegex(ValueError, "overlap"):
            placement(args, nodes, {}, 1 << 20)


if __name__ == "__main__":
    unittest.main()
