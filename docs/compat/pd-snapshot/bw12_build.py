"""Plan (default) or run an isolated, incremental DS release build on spare NUMA nodes."""
import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import sysconfig
import tempfile
import time
import zipfile


def check(ok, why):
    if not ok:
        raise ValueError(why)


def ids(spec):
    result = set()
    if spec == "none":
        return result
    for group in spec.strip().split(","):
        check(re.fullmatch(r"\d+(-\d+)?", group), "invalid CPU/node list")
        lo, _, hi = group.partition("-")
        start, stop = int(lo), int(hi or lo)
        check(0 <= start <= stop < 2**20, "invalid CPU/node list")
        result.update(range(start, stop + 1))
    return result


def cpuset(values):
    return ",".join(map(str, sorted(values)))


def cgroup_limits(root=Path("/sys/fs/cgroup"), proc=Path("/proc/self/cgroup")):
    limits = {}
    for entry in proc.read_text().splitlines():
        if not entry.startswith("0::"):
            _, controllers, path = entry.split(":", 2)
            for key in {"cpu", "memory"} & set(controllers.split(",")):
                for mount in {controllers, key, ",".join(reversed(controllers.split(",")))}:
                    base = (root / mount).resolve()
                    leaf = (base / path.lstrip("/")).resolve()
                    for folder in (leaf, *leaf.parents):
                        if folder != base and base not in folder.parents:
                            continue
                        file = folder / ("cpu.cfs_quota_us" if key == "cpu" else "memory.limit_in_bytes")
                        if not file.is_file():
                            continue
                        quota = int(file.read_text())
                        if quota < 0 or quota >= 1 << 60:
                            continue
                        if key == "cpu":
                            limit = max(1, quota // int((folder / "cpu.cfs_period_us").read_text()))
                        else:
                            limit = max(0, quota - int((folder / "memory.usage_in_bytes").read_text())) >> 20
                        limits[key] = min(limits.get(key, limit), limit)
            continue
        leaf = (root / entry[3:].lstrip("/")).resolve()
        for d in (leaf, *leaf.parents):
            if d != root and root not in d.parents:
                continue
            for key in ("memory", "cpu"):
                path = d / (key + ".max")
                if not path.is_file():
                    continue
                fields = path.read_text().split()
                if fields[0] == "max":
                    continue
                if key == "cpu":
                    limit = max(1, int(fields[0]) // int(fields[1]))
                else:
                    limit = max(0, int(fields[0]) - int((d / "memory.current").read_text())) >> 20
                limits[key] = min(limits.get(key, limit), limit)
    return limits


def topology():
    here = Path("/sys/devices/system/node")
    allowed = os.sched_getaffinity(0)
    status = Path("/proc/self/status").read_text()
    mems = ids(re.search(r"^Mems_allowed_list:\s*(\S+)", status, re.M)[1])
    nodes = {}
    for i in mems & ids((here / "online").read_text()):
        base = here / f"node{i}"
        cpus = ids((base / "cpulist").read_text().strip() or "none") & allowed
        mem = dict(re.findall(r"(\S+):\s+(\d+) kB", (base / "meminfo").read_text()))
        if cpus and int(mem["MemTotal"]):
            nodes[i] = (cpus, (int(mem["MemFree"]) + int(mem.get("Inactive(file)", 0))) // 1024)
    return nodes


def placement(args, nodes, limits, available_mib):
    eligible = set(nodes) - ids(args.exclude_nodes)
    if args.nodes:
        selected = ids(args.nodes)
        check(selected and selected <= eligible, "build nodes overlap excludes or violate CPU/memory affinity")
    else:
        check(len(eligible) >= 2, "need two spare nodes, or explicitly select fewer with --nodes")
        selected = set(sorted(eligible, key=lambda i: (-len(nodes[i][0]), -nodes[i][1], i))[:2])
    cpus = set().union(*(nodes[i][0] for i in selected))
    free = min(sum(nodes[i][1] for i in selected), available_mib, limits.get("memory", available_mib))
    check(args.mib_per_job > 0 and (args.jobs is None or args.jobs > 0), "invalid job or memory budget")
    ceilings = dict(affinity=len(cpus), memory=(free * 85 // 100) // args.mib_per_job)
    if "cpu" in limits:
        ceilings["cpu_quota"] = limits["cpu"]
    if args.jobs:
        ceilings["requested"] = args.jobs
    jobs = min(ceilings.values())
    return dict(nodes=cpuset(selected), cpus=cpuset(cpus), cpu_count=len(cpus),
                memory_mib=free, cgroup=limits, jobs=jobs, mib_per_job=args.mib_per_job,
                ceilings=ceilings, limiting=[name for name, n in ceilings.items() if n == jobs])


def text(*cmd):
    return subprocess.check_output(cmd, text=True).strip()


def identity(ds):
    compiler = {}
    for env, default in (("CC", "cc"), ("CXX", "c++")):
        binary = shutil.which(os.getenv(env) or default)
        check(binary, "use a compiler executable for " + env)
        compiler[env] = (os.path.realpath(binary), text(binary, "-dumpmachine"),
                         text(binary, "--version").splitlines()[0])
    config = dict(machine=platform.machine(), page_size=os.sysconf("SC_PAGE_SIZE"),
                  libc=platform.libc_ver(), compiler=compiler,
                  soabi=sysconfig.get_config_var("SOABI"), python=sys.prefix,
                  cmake=text("cmake", "--version").splitlines()[0],
                  flags={k: os.getenv(k) for k in ("CFLAGS", "CXXFLAGS", "LDFLAGS", "DS_JEMALLOC_LG_PAGE",
                                                   "CMAKE_PREFIX_PATH", "DS_VERSION", "CMAKE_TOOLCHAIN_FILE")})
    for name in ("cmake/util.cmake", "cmake/dependency.cmake", "cmake/options.cmake"):
        config[name] = hashlib.sha256((ds / name).read_bytes()).hexdigest()
    abi = {k: v for k, v in config.items() if k != "python"}
    return hashlib.sha256(json.dumps(abi, sort_keys=True).encode()).hexdigest(), config


def inspect_cache(deps, key):
    marker = deps / ".bw12-abi"
    if marker.exists():
        check(marker.read_text() == key, "dependency ABI mismatch, use another --cache or --deps")

    present = []
    if deps.is_dir():
        for directory in deps.iterdir():
            match = re.fullmatch(r"(.+)_([0-9a-f]{64})", directory.name)
            if not match:
                continue
            entries = list(directory.glob("*_install.txt"))
            check(not directory.is_symlink() and len(entries) == 1 and
                  entries[0].name.lower() == match[1].lower() + "_install.txt" and
                  hashlib.sha256(entries[0].read_bytes()).hexdigest() == match[2],
                  "incomplete or inconsistent dependency cache, isolate it before reuse: " + directory.name)
            present.append(match[1])
    return sorted(present)


def bounded_driver(ds):
    driver = (ds / "build.sh").read_text()
    helper = (ds / "scripts/build_cmake.sh").read_text()
    include = 'source "${DATASYSTEM_DIR}/scripts/build_cmake.sh"'
    warmup = 'bash "${DATASYSTEM_DIR}/scripts/build_thirdparty.sh" "${BUILD_DIR}" "${BUILD_THREAD_NUM}" "${cmake_options[@]}"'
    check(driver.count(include) == 1 and helper.count(warmup) == 1 and
          "include(cmake/dependency.cmake)" in (ds / "CMakeLists.txt").read_text(),
          "unrecognized DS build graph, review prebuild parallelism first")
    # Use the same dependency graph as CMake < 3.28. Avoid N independent make -j jobs per package.
    return (driver.replace(include, 'source "$BW12_CMAKE_DRIVER"'),
            helper.replace(warmup, 'echo "BW12: native dependencies, one package at a time"'))


def plan(args):
    ds, cache = args.ds.resolve(), args.cache.resolve()
    check((ds / "build.sh").is_file(), "missing DS checkout")
    check(not os.getenv("DS_PACKAGE"), "DS_PACKAGE is a release packaging override, clear it before use")
    local = args.local_libs.resolve() if args.local_libs else None
    check(not local or (local / "opensource_third_party").is_dir(), "invalid DS_LOCAL_LIBS_DIR")
    key, toolchain = identity(ds)
    deps = args.deps.resolve() if args.deps else cache / "deps" / key
    check(not args.deps or deps.is_dir(), "--deps expects an existing, trusted DS_OPENSOURCE_DIR")
    ccache = (args.ccache_dir or cache / "ccache").resolve()
    for folder in (ds, cache, deps, local, ccache, sys.prefix):
        check(not folder or not re.search(r"[\s;]", str(folder)), "DS build paths must not contain whitespace or ';'")
    available = int(re.search(r"MemAvailable:\s+(\d+)", Path("/proc/meminfo").read_text())[1]) // 1024
    result = placement(args, topology(), cgroup_limits(), available)
    version = re.search(r"version (\d+)\.(\d+)", toolchain["cmake"])
    bounded = tuple(map(int, version.groups())) >= (3, 28)
    if bounded:
        bounded_driver(ds)
    result.update(ds=str(ds), revision=text("git", "-C", ds, "rev-parse", "HEAD"),
                  cache=str(cache), deps=str(deps), local=str(local) if local else None,
                  ccache=shutil.which("ccache"), ccache_dir=str(ccache), toolchain=toolchain, identity=key,
                  bounded_prebuild=bounded, available_deps=inspect_cache(deps, key))
    return result


def lock(stack, directory):
    fd = os.open(directory, os.O_DIRECTORY | os.O_RDONLY)
    stack.callback(os.close, fd)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


def reserve(ds, p):
    build = ds / "build"
    marker = build / ".bw12.json"
    record = {k: p[k] for k in ("identity", "deps", "ds", "local", "ccache")}
    record["python"] = p["toolchain"]["python"]
    check(not build.is_symlink() and not (ds / "output").is_symlink(), "use a dedicated DS checkout")
    if marker.exists():
        check(json.loads(marker.read_text()) == record, "toolchain or build cache changed, use a fresh checkout")
    else:
        check(not build.exists() and not (ds / "output").exists(), "use a fresh checkout, keep previous builds intact")
        build.mkdir()
        marker.write_text(json.dumps(record))


def verify_release(ds, wheel, *, flags=None):
    cache = (flags or ds / "build/CMakeCache.txt").read_bytes()
    for name in ("BUILD_WITH_URMA", "BUILD_PIPLN_H2D", "BUILD_PYTHON_API"):
        values = re.findall(rb"^" + name.encode("ascii") + rb":BOOL=([^\n]*)$", cache, re.M)
        check(len(values) == 1 and values[0].rstrip(b"\r").lower() in (b"1", b"on", b"true"),
              "inactive or ambiguous build flag " + name)
    required = {"datasystem_worker", "lib/libdatasystem.so", "lib/libdatasystem_worker.so", "lib/libds_client_py.so"}
    with zipfile.ZipFile(wheel) as package:
        for item in required:
            name = "yr/datasystem/" + item
            check(name in package.namelist() and package.getinfo(name).file_size > 0, "missing wheel entry " + item)
    sha = hashlib.sha256()
    with wheel.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            sha.update(chunk)
    return sha.hexdigest()


def build(p, *, driver_factory=None):
    ds, cache, deps = (Path(p[k]) for k in ("ds", "cache", "deps"))
    check(p["jobs"] > 0, "insufficient free memory for one job")
    check(shutil.which("numactl"), "numactl required to isolate CPU and memory")
    check(p["local"] or p["available_deps"], "no local archives or previous dependency cache")
    with ExitStack() as stack:
        lock(stack, ds)
        deps.mkdir(parents=True, exist_ok=True)
        lock(stack, deps)
        inspect_cache(deps, p["identity"])
        marker = deps / ".bw12-abi"
        if not marker.exists():
            marker.write_text(p["identity"])
        cache.mkdir(parents=True, exist_ok=True)
        reserve(ds, p)
        stamp = f"{p['revision'][:10]}-{time.time_ns()}"
        output = ds / "output" / stamp
        env = os.environ.copy()
        env.update(DS_OPENSOURCE_DIR=str(deps), CCACHE_DIR=p["ccache_dir"],
                   CCACHE_COMPILERCHECK="content", CMAKE_BUILD_PARALLEL_LEVEL=str(p["jobs"]))
        if p["local"]:
            env["DS_LOCAL_LIBS_DIR"] = p["local"]
        bind = ["numactl", "--physcpubind=" + p["cpus"], "--membind=" + p["nodes"]]
        cmd = bind + ["bash"]
        if driver_factory or p["bounded_prebuild"]:
            tmp = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=cache)))
            driver, helper = (driver_factory or bounded_driver)(ds)
            (tmp / "build.sh").write_text(driver)
            (tmp / "cmake.sh").write_text(helper)
            env.update(BW12_BUILD_DRIVER=str(tmp / "build.sh"), BW12_CMAKE_DRIVER=str(tmp / "cmake.sh"))
            cmd += ["-c", 'source "$BW12_BUILD_DRIVER"']
        cmd += [str(ds / "build.sh"), "-r", "-M", "on", "-T", "on", "-X", "off", "-P", sys.prefix,
                "-j", str(p["jobs"]), "-i", "on"]
        if p.get("ninja"):
            cmd += ["-n", "on"]
        cmd += ["-o", str(output)]
        log = cache / f"build-{stamp}.log"
        print(json.dumps(dict(command=cmd, log=str(log), output=str(output))), flush=True)
        start = time.monotonic()
        with log.open("x") as f:
            rc = subprocess.run(cmd, cwd=ds, env=env, stdout=f, stderr=subprocess.STDOUT).returncode
        check(rc == 0, f"build failed ({rc}), see {log}")
        info = log.read_text(errors="replace")
        check("Cache the third party libs to " + str(deps) + "," in info, "unexpected DS cache, inspect build log")
        wheels = sorted(output.glob("*.whl"))
        check(len(wheels) == 1, "need one fresh wheel, inspect " + str(output))
        summary = dict(seconds=round(time.monotonic() - start, 3), wheel=str(wheels[0]),
                       wheel_sha256=verify_release(ds, wheels[0]),
                       cache_hits=sorted(set(re.findall(r"-- ([\w.-]+) found in " + re.escape(str(deps)) + "/", info))),
                       compiled=sorted(set(re.findall(r"-- Compiling ([\w.-]+) in ", info))))
        if driver_factory:
            return dict(summary, log=str(log))
        print(json.dumps(summary), flush=True)


def parser(description=__doc__):
    ap = argparse.ArgumentParser(description=description)
    ap.add_argument("--ds", required=True, type=Path)
    ap.add_argument("--cache", type=Path, required=True)
    ap.add_argument("--exclude-nodes", required=True, help="benchmark NUMA ids, or explicitly 'none'")
    ap.add_argument("--nodes", help="set of permitted build nodes to select instead of auto-picking two")
    ap.add_argument("--jobs", type=int, help="additional concurrency ceiling")
    ap.add_argument("--ccache-dir", type=Path, help="use an existing private ccache directory")
    ap.add_argument("--mib-per-job", type=int, default=2048)
    ap.add_argument("--local-libs", type=Path, default=os.getenv("DS_LOCAL_LIBS_DIR"))
    deps = ap.add_mutually_exclusive_group()
    deps.add_argument("--deps", type=Path, help="existing exclusive, ABI-matched DS_OPENSOURCE_DIR")
    deps.add_argument("--prior-build", type=Path, help="derive default DS_OPENSOURCE_DIR from trusted CMake build dir")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="show plan only (default)")
    mode.add_argument("--run", action="store_true", help="run the reviewed plan and build")
    return ap


def main():
    args = parser().parse_args()
    os.umask(0o077)
    if args.prior_build:
        directory = args.prior_build.resolve()
        check((directory / "CMakeCache.txt").is_file(), "--prior-build needs CMakeCache.txt")
        args.deps = Path("/tmp") / hashlib.sha256(os.fsencode(directory)).hexdigest()
    p = plan(args)
    print(json.dumps(p), flush=True)
    if args.run:
        build(p)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError, zipfile.BadZipFile) as exc:
        sys.exit(str(exc))
