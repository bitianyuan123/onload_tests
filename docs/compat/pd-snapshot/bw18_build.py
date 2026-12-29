"""Reuse a verified B089 wheel or build in a private, persistent incremental tree."""
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import shutil
import subprocess
import sys
import tempfile
import time
import zipfile

import bw12_build as base
from bw12_build import check, text


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def file_hash(path):
    h = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def check_source(path, revision):
    git = ("git", "--no-optional-locks", "-C", path)
    check(Path(text(*git, "rev-parse", "--show-toplevel")).resolve() == path and
          text(*git, "rev-parse", "HEAD") == revision, "wrong Git checkout or revision")
    check(not text(*git, "status", "--porcelain", "--untracked-files=normal"),
          f"dirty DS checkout {path}, commit experiments locally before building")


def prior_cache(build):
    build = build.resolve()
    check((build / "CMakeCache.txt").is_file(), "--prior-build needs CMakeCache.txt")
    marker = build / ".bw12.json"
    if marker.is_file():
        meta = json.loads(marker.read_text())
        check(Path(meta["ds"]).resolve() == build.parent, "moved build, inspect the original dependency path")
        return Path(meta["deps"])
    return Path("/tmp") / hashlib.sha256(os.fsencode(build)).hexdigest()


def prepare(args):
    check(not os.getenv("DS_VERSION"), "unset DS_VERSION to keep the Git source immutable")
    if args.prior_build:
        args.deps = prior_cache(args.prior_build)
    p = base.plan(args)
    source = Path(p["ds"])
    check_source(source, p["revision"])
    check(Path(p["cache"]) != source and source not in Path(p["cache"]).parents, "cache must be outside --ds")
    check(not args.ninja or shutil.which("ninja"), "--ninja needs ninja")
    driver(source)
    # Reuse the dependency ABI from BW12. Key the DS build tree more tightly.
    graph = text("git", "-C", source, "ls-tree", "HEAD", "cmake", "third_party", "CMakeLists.txt", "scripts", "build.sh")
    inputs = {name: os.getenv(name) for name in (
        "CPATH", "CPLUS_INCLUDE_PATH", "LIBRARY_PATH", "CMAKE_INCLUDE_PATH", "CMAKE_LIBRARY_PATH",
        "URMA_ROOT", "Cuda_ROOT", "CUDA_HOME", "CMAKE_GENERATOR", "PKG_CONFIG_PATH")}
    scope = digest([1, p["toolchain"], p["deps"], p["local"], p["ccache"], inputs, graph,
                    sys.version, sys.executable, args.ninja, args.sdk_tag])
    slot = Path(p["cache"]) / "bw18" / scope
    required = {"rocksdb", "brpc", "protobuf"}
    if "external_libs/grpc.cmake" in (source / "cmake/dependency.cmake").read_text():
        required.add("grpc")
    missing = sorted(required - {x.lower() for x in p["available_deps"]})
    p.update(slot=str(slot), scope=scope, ninja=args.ninja, missing_deps=missing,
             wheel_candidate=(slot / (p["revision"] + ".json")).is_file(),
             incremental_candidate=(slot / "src/build/CMakeCache.txt").is_file())
    return p


def checkout(source, slot, revision):
    ds = slot / "src"
    check(not ds.is_symlink(), "invalid build tree")
    if not ds.exists():
        subprocess.run(["git", "init", "-q", ds], check=True)
    elif (ds / "build").exists() or (ds / "output").exists():
        check((ds / "build/.bw12.json").is_file(), "unmanaged build tree")
    git = ["git", "-C", ds]
    if subprocess.run(git + ["rev-parse", "--verify", "--quiet", "HEAD"], stdout=subprocess.DEVNULL).returncode == 0:
        current = text(*git, "rev-parse", "HEAD")
        check_source(ds, current)
        if current == revision:
            return ds
    subprocess.run(git + ["fetch", "-q", "--no-tags", "--depth=1", str(source), revision], check=True)
    subprocess.run(git + ["checkout", "-q", "--detach", revision], check=True)
    check_source(ds, revision)
    return ds


def driver(ds):
    script, helper = base.bounded_driver(ds)
    for stage, anchor in (("configure", '  cmake "${cmake_options[@]}" ||'),
                          ("compile", '  cmake --build "${BUILD_DIR}"'),
                          ("install", '  cmake --install "${BUILD_DIR}"'),
                          ("package", '  echo -e "---- [TIMER] Build source:'),
                          ("finish", '  echo -e "-- build datasystem success!"')):
        check(helper.count(anchor) == 1, "unexpected CMake driver stage " + stage)
        helper = helper.replace(anchor, f'  echo "BW18_TIME {stage} $(date +%s%N)"\n' + anchor)
    return script, helper


def stages(log, ds, p):
    data = Path(log).read_text(errors="replace")
    flags = (ds / "build/CMakeCache.txt").read_text(errors="replace")
    generator = "Ninja" if p["ninja"] else "Unix Makefiles"
    check(f"CMAKE_GENERATOR:INTERNAL={generator}" in flags.splitlines(), "unexpected CMake generator")
    jobs = p["jobs"]
    check(f"BUILD_THREAD_NUM:STRING={jobs}" in flags.splitlines() and
          f"build them with {jobs} parallelism." in data, "actual DS or dependency jobs differ from plan")
    stamps = re.findall(r"^BW18_TIME (\w+) (\d+)$", data, re.M)
    check([key for key, _ in stamps] == ["configure", "compile", "install", "package", "finish"],
          "incomplete build timing markers")
    times = [int(ns) for _, ns in stamps]
    check(times == sorted(times), "build clock moved backwards")
    return {key: round((times[i + 1] - times[i]) / 1e9, 3) for i, (key, _) in enumerate(stamps[:-1])}


def ccache(p):
    if not p["ccache"]:
        return {}
    result = subprocess.run([p["ccache"], "--print-stats"], capture_output=True, text=True,
                            env=dict(os.environ, CCACHE_DIR=p["ccache_dir"]))
    if result.returncode:
        return {}
    return {name: int(n) for name, n in re.findall(r"^(\w+)\s+(\d+)$", result.stdout, re.M)
            if name in ("direct_cache_hit", "preprocessed_cache_hit", "cache_miss",
                        "cache_size_kibibyte", "files_in_cache", "cleanups_performed")}


def sdk_digest(flags):
    data = flags.read_text(errors="replace")

    def value(name):
        entries = re.findall(r"^" + name + r":[^=]+=(.+)$", data, re.M)
        check(len(entries) == 1, "missing or ambiguous " + name)
        return entries[0]

    check(value("CMAKE_BUILD_TYPE") == "Release" and value("BUILD_HETERO").lower() in ("off", "0", "false"),
          "expected Release -X off")
    check(not re.search(r"^BUILD_WITH_URMA_MOCK:BOOL=(?!0$|off$|false$)", data, re.I | re.M), "URMA mock enabled")
    sdk = Path(value("URMA_INCLUDE_DIR")) / "ub/umdk"
    lib = Path(value("URMA_LIBRARY"))
    check((sdk / "urma/urma_api.h").is_file() and lib.is_file(), "missing URMA headers or library")
    paths = [lib, *sorted(sdk.rglob("*.h"))]
    for key in ("URMA_UDMA_LIBRARY", "URMA_UBAGG_LIBRARY"):
        if re.search("^" + key + ":", data, re.M) and not value(key).endswith("-NOTFOUND"):
            paths.append(Path(value(key)))
    for key in ("CUDA_INCLUDE_DIR", "OS_TRANSPORT_INCLUDE_DIR"):
        if re.search("^" + key + ":", data, re.M):
            folder = value(key)
            if not folder.endswith("-NOTFOUND"):
                paths.append(Path(folder) / {"CUDA_INCLUDE_DIR": "cuda_runtime.h",
                                            "OS_TRANSPORT_INCLUDE_DIR": "os-transport/os_transport.h"}[key])
    return digest([(str(path.resolve()), file_hash(path)) for path in paths])


def verify(wheel, flags, revision, expected):
    check(wheel.is_file() and not wheel.is_symlink() and flags.is_file(), "missing cached wheel or flags")
    check(base.verify_release(None, wheel, flags=flags) == expected, "wheel SHA-256 mismatch")
    with zipfile.ZipFile(wheel) as package:
        entry = "yr/datasystem/.commit_id"
        check(package.namelist().count(entry) == 1 and
              ("[" + revision + "]").encode() in package.read(entry), "wheel source revision mismatch")
    return sdk_digest(flags)


def adopt(p, report):
    lines = report.read_text().splitlines()
    check(len(lines) >= 2, "incomplete BW12 report")
    previous, result = json.loads(lines[0]), json.loads(lines[-1])
    for key in ("revision", "identity", "toolchain", "deps", "local"):
        check(digest(p[key]) == digest(previous[key]), "prior build differs in " + key)
    source = Path(previous["ds"]).resolve()
    check_source(source, p["revision"])
    wheel = Path(result["wheel"])
    check(source / "output" in wheel.resolve().parents, "unexpected previous wheel location")
    flags = source / "build/CMakeCache.txt"
    check("CMAKE_INSTALL_PREFIX:PATH=" + str(wheel.parent) in flags.read_text(errors="replace").splitlines(),
          "old CMakeCache no longer describes that wheel")
    return wheel, flags, result["wheel_sha256"]


def publish(p, index, wheel, flags, expected, mode):
    sdk = verify(wheel, flags, p["revision"], expected)
    target = index.parent / (p["revision"] + "-" + str(time.time_ns()))
    target.mkdir()
    shutil.copyfile(flags, target / "CMakeCache.txt")
    if mode == "adopt":
        shutil.copyfile(wheel, target / wheel.name)
        wheel = target / wheel.name
        check(file_hash(wheel) == expected, "wheel changed during import")
    record = dict(revision=p["revision"], scope=p["scope"], wheel=str(wheel), wheel_sha256=expected,
                  flags=str(target / "CMakeCache.txt"), flags_sha256=file_hash(target / "CMakeCache.txt"),
                  sdk_sha256=sdk, origin=mode)
    marker = index.parent / "sdk.sha256"
    if marker.exists():
        check(marker.read_text() == sdk, "external SDK changed, use a new --sdk-tag")
    else:
        marker.write_text(sdk)
    with tempfile.NamedTemporaryFile(mode="w", dir=index.parent, delete=False) as tmp:
        json.dump(record, tmp)
    os.replace(tmp.name, index)
    return record


def execute(p, args):
    slot = Path(p["slot"])
    index = slot / (p["revision"] + ".json")
    slot.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        base.lock(stack, slot)
        check_source(Path(p["ds"]), p["revision"])
        if index.exists() and not args.rebuild:
            r = json.loads(index.read_text())
            check(r["scope"] == p["scope"] and r["revision"] == p["revision"], "cache key mismatch")
            flags = Path(r["flags"])
            check(file_hash(flags) == r["flags_sha256"], "saved build flags changed")
            check(verify(Path(r["wheel"]), flags, p["revision"], r["wheel_sha256"]) == r["sdk_sha256"],
                  "URMA SDK changed, start a new slot with --sdk-tag")
            return dict(r, mode="hit", seconds=0, cache_hits=[], compiled=[])
        check(not args.require_hit, "wheel cache miss, --require-hit prohibits a build")
        if args.adopt_report:
            r = publish(p, index, *adopt(p, args.adopt_report), mode="adopt")
            return dict(r, mode="adopt", seconds=0, cache_hits=[], compiled=[])
        check(args.allow_cold or not p["missing_deps"],
              "missing heavy dependencies " + ",".join(p["missing_deps"]) +
              ", verify --deps/--prior-build or use --allow-cold")
        check(not p["ninja"] or not p["missing_deps"], "first fill cold dependencies with Make")
        ds = checkout(Path(p["ds"]), slot, p["revision"])
        flags = ds / "build/CMakeCache.txt"
        mode = "incremental" if flags.exists() else "new-tree"
        if flags.is_file() and (slot / "sdk.sha256").exists():
            check((slot / "sdk.sha256").read_text() == sdk_digest(flags),
                  "external SDK changed, use a new --sdk-tag")
        before = ccache(p)
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        result = base.build(dict(p, ds=str(ds)), driver_factory=driver)
        end = resource.getrusage(resource.RUSAGE_CHILDREN)
        stage = stages(result["log"], ds, p)
        after = ccache(p)
        cpu = end.ru_utime + end.ru_stime - usage.ru_utime - usage.ru_stime
        check_source(ds, p["revision"])
        record = publish(p, index, Path(result["wheel"]), ds / "build/CMakeCache.txt", result["wheel_sha256"], mode)
        result.update(record)
        return dict(result, mode=mode, stage_s=stage, jobs=p["jobs"],
                    generator="Ninja" if p["ninja"] else "Unix Makefiles", children_cpu_s=round(cpu, 3),
                    average_cores=round(cpu / max(result["seconds"], 0.001), 2),
                    max_child_rss_kib=end.ru_maxrss,
                    ccache_delta={k: v - before[k] for k, v in after.items() if k in before})


def parser():
    ap = base.parser(__doc__)
    ap.set_defaults(mib_per_job=1536)
    ap.add_argument("--sdk-tag", default="", help="change to isolate a toolchain or external SDK change")
    ap.add_argument("--ninja", action="store_true", help="use DS Ninja generator with prebuilt dependencies")
    ap.add_argument("--allow-cold", action="store_true", help="allow a missing heavy dependency at preflight")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--adopt-report", type=Path, help="trusted BW12 report, clean original build and unchanged SDK")
    mode.add_argument("--require-hit", action="store_true", help="refuse to compile or import")
    mode.add_argument("--rebuild", action="store_true", help="ignore the wheel index and perform an incremental build")
    return ap


def main():
    os.umask(0o077)
    start = time.monotonic()
    args = parser().parse_args()
    p = prepare(args)
    print(json.dumps(p), flush=True)
    if args.run:
        result = execute(p, args)
        print(json.dumps(dict(result, total_s=round(time.monotonic() - start, 3))), flush=True)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError, zipfile.BadZipFile) as exc:
        sys.exit("BW18 build rejected: " + str(exc))
