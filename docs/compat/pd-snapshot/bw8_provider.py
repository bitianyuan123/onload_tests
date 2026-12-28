#!/usr/bin/env python3
"""Build a private, opt-in UDMA provider against its installed UMDK source RPM."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shlex
import shutil
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
PROVIDER = Path("lib/urma/liburma-udma.so")
CORE = Path("lib/liburma.so")
SOURCES = {
    "B089": "87995d1d7d537606f43d96323e16b968105b1b68478444a9a7dffe1de5ab76b1",
    "B131": "35783ef16dcb54c2f47a91112ed812305830232a02fa3964473d6b4c2f08696e",
}
ARCHIVES = {
    "B131": "5b8b19bf68c81e82da8e327f0009c201e5c9273a159342d1a99a0ddbee00bb7e",
}
GUARDS = {
    "udma_u_segment.c": {"unregister_seg": "target_seg", "unimport_seg": "target_seg"},
    "udma_u_jetty.c": {"delete_jetty_prepare": "jetty", "unimport_jetty": "target_jetty",
                       "modify_jetty": "jetty", "free_jetty": "jetty"},
    "udma_u_jfs.c": {"post_sq_wr": "sq"},
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for data in iter(lambda: f.read(1 << 20), b""):
            h.update(data)
    return h.hexdigest()


def patch_digest():
    files = ("bw8_provider.py", "bw8_provider.h", "bw8_provider.inc", "bw8_provider_test.c",
             "bw8_load_test.c")
    return hashlib.sha256("".join(sha(HERE / name) for name in files).encode()).hexdigest()


def stage(source, dest):
    urma = source / "src/urma"
    drv = dest / "udma"
    shutil.copytree(urma / "hw/udma", drv)
    for file, guards in GUARDS.items():
        path = drv / file
        s = path.read_text()
        for name, arg in guards.items():
            pattern = r"(?m)^((?:static )?(?:int|urma_status_t) udma_u_" + name + r"\([^;{}]*\)\s*\{)"
            guard = "\n    if (bw8_borrowed(" + arg + ")) {"
            if arg == "sq":
                guard += "\n        if (bad_wr) *bad_wr = wr;"
            guard += "\n        return URMA_FAIL;\n    }"
            s, n = re.subn(pattern, lambda m: m[1] + guard, s)
            require(n == 1, "incompatible source: " + file + "/" + name)
        s = "#include <stdbool.h>\nbool bw8_borrowed(const void *);\n" + s
        if file == "udma_u_jfs.c":
            s += '\n#include "bw8_provider.inc"\n'
        path.write_text(s)
    for ext in (".h", ".inc"):
        shutil.copy2(HERE / ("bw8_provider" + ext), drv)
    core = urma / "lib/urma/core"
    dirs = [drv, drv / "include", drv / "kernel_headers", core, core / "include", urma / "common/include"]
    return drv, ["-I" + str(d) for d in dirs]


def cc_flags():
    return ["-O2", "-std=gnu99", "-DUB_ARCH_ARM64", "-fPIC", "-fno-common", "-pthread",
            "-Wall", "-Werror=implicit-function-declaration", "-fstack-protector-strong",
            "-D_FORTIFY_SOURCE=2", "-ftrapv", "-fno-strict-aliasing"]


def run(*cmd):
    return subprocess.check_output(cmd, text=True).strip()


def selftest(source, compiler, runner):
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        drv, inc = stage(source, root)
        exe = root / "queue-test"
        subprocess.run([*compiler, *cc_flags(), *inc, "-ffunction-sections", "-fdata-sections",
                        "-Wl,--gc-sections", HERE / "bw8_provider_test.c", "-o", exe], check=True)
        subprocess.run([*runner, exe], check=True)


def source_digest(source):
    base = source / "src/urma"
    h = hashlib.sha256()
    for sub in ("hw/udma", "lib/urma/core", "common/include"):
        for path in sorted((base / sub).rglob("*")):
            if path.suffix in {".c", ".h"} and path.is_file():
                h.update(str(path.relative_to(base)).encode() + b"\0" + sha(path).encode())
    return h.hexdigest()


def optional_text(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return None


def source_rpm(path):
    names = set(run("rpm", "-qf", "--qf", "%{SOURCERPM}\n", path).splitlines())
    require(len(names) == 1 and next(iter(names)).endswith(".src.rpm"), "missing or ambiguous RPM source")
    return names.pop()


def installed(core):
    require(platform.machine() == "aarch64", "live provider requires an aarch64 host")
    core = core.resolve(strict=True)
    provider = (core.parent / "urma/liburma-udma.so").resolve(strict=True)
    common = (core.parent / "liburma_common.so.0").resolve(strict=True)
    ummu = (core.parent / "libummu.so.1").resolve(strict=True)

    pkg = source_rpm(core)
    require(pkg == source_rpm(provider) == source_rpm(common), "mixed core, provider or common RPMs")
    match = re.fullmatch(r"umdk-25\.12\.0-(B089|B131)(?:\.[A-Za-z0-9_]+)*\.src\.rpm", pkg)
    require(match is not None, "unsupported installed UMDK: " + pkg)
    return dict(source_rpm=pkg, version=match[1], core_path=str(core), core_sha256=sha(core),
                stock_provider_sha256=sha(provider), common_sha256=sha(common), ummu_rpm=source_rpm(ummu),
                ummu_sha256=sha(ummu), kernel=platform.release(),
                bios_version=optional_text("/sys/class/dmi/id/bios_version"),
                udma=optional_text("/sys/module/udma/version"), ubcore=optional_text("/sys/module/ubcore/version"))


def private_files(root):
    root = root.resolve(strict=True)
    require(not any(c in str(root) for c in ":;") and len(os.fsencode(root / PROVIDER)) < 254,
            "unsuitable private driver search path")
    require((root / CORE).resolve(strict=True) == root / CORE and
            (root / PROVIDER).resolve(strict=True) == root / PROVIDER, "indirect private library path")
    require(set((root / "lib/urma").iterdir()) == {root / PROVIDER}, "extra provider(s)")
    require(set((root / "lib").iterdir()) == {root / CORE, root / "lib/urma", root / "lib/liburma.so.0"}
            and (root / "lib/liburma.so.0").resolve(strict=True) == root / CORE, "changed library path")
    return dict(core_sha256=sha(root / CORE), provider_sha256=sha(root / PROVIDER), patch_sha256=patch_digest())


def check(root, files_only=False):
    meta = json.loads((root / "manifest.json").read_bytes())
    v = meta["version"]
    require(v in SOURCES and meta["source_sha256"] == SOURCES[v], "unknown source fingerprint")
    require(meta.get("archive_sha256") is None or meta["archive_sha256"] == ARCHIVES.get(v),
            "unrecognized archive")
    for name, val in private_files(root).items():
        require(meta[name] == val, "private tree mismatch: " + name)
    if not files_only:
        for name, val in installed(Path(meta["core_path"])).items():
            require(meta[name] == val, "installed stack mismatch: " + name)
    return meta


def build(source, archive, core, out):
    host = installed(core)
    v = host["version"]
    src = source_digest(source)
    require(src == SOURCES[v], "mismatched UMDK sources for " + v + ": " + src)
    archive_hash = None
    if archive:
        archive_hash = sha(archive)
        require(archive_hash == ARCHIVES.get(v), "only the official B131 archive is pinned")
    flags = cc_flags() + ["-Wl,-z,defs", "-Wl,-z,now", "-Wl,-z,relro", "-shared"]
    require(not out.exists() and not out.is_symlink(), "choose a new private directory")
    selftest(source, ["cc"], [])
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory(dir=out) as temp:
        drv, inc = stage(source, Path(temp))
        (out / PROVIDER).parent.mkdir(parents=True)
        shutil.copyfile(host["core_path"], out / CORE)
        (out / "lib/liburma.so.0").symlink_to("liburma.so")
        live = Path(host["core_path"]).parent
        subprocess.run(["cc", *flags, *inc, *sorted(drv.glob("*.c")), out / CORE,
                        live / "liburma_common.so.0", live / "libummu.so.1", "-o", out / PROVIDER], check=True)
        require("bw8_provider_v1" in run("nm", "-D", "--defined-only", out / PROVIDER),
                "missing template API")
        loader = Path(temp) / "load-test"
        subprocess.run(["cc", "-Wall", "-O2", *inc, HERE / "bw8_load_test.c", out / CORE,
                        "-ldl", "-o", loader], check=True)
        env = dict(os.environ, LD_LIBRARY_PATH=str(out / "lib"), HS_BW8_EXCLUSIVE="1",
                   HS_BW8_PROVIDER_SO=str(out / PROVIDER))
        subprocess.run([loader], env=env, check=True)
    files = private_files(out)
    require(files["core_sha256"] == host["core_sha256"], "installed core changed")
    meta = dict(host, **files, source_sha256=src, archive_sha256=archive_hash,
                cc=run("cc", "--version").splitlines()[0], flags=flags)
    (out / "manifest.json").write_text(json.dumps(meta, indent=2, sort_keys=True) + "\n")
    return check(out)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="cmd", required=True)
    make, verify, test = (commands.add_parser(n) for n in ("build", "check", "selftest"))
    for action in (make, test):
        action.add_argument("--source", type=Path, required=True)
    for action in (make, verify):
        action.add_argument("--out", type=Path, required=True)
    make.add_argument("--core", type=Path, default=Path("/usr/lib64/liburma.so.0"))
    make.add_argument("--archive", type=Path)
    verify.add_argument("--files-only", action="store_true")
    test.add_argument("--cc", default="cc")
    test.add_argument("--runner", default="")
    a = parser.parse_args()
    if a.cmd == "selftest":
        return selftest(a.source.resolve(), shlex.split(a.cc), shlex.split(a.runner))
    if a.cmd == "check":
        info = check(a.out, a.files_only)
    else:
        info = build(a.source.resolve(), a.archive, a.core, a.out.absolute())
    print(json.dumps(info, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as e:
        raise SystemExit("BW8 provider: " + str(e))
