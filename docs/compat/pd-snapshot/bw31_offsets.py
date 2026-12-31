"""Inspect stripped-ELF hotspots without granting symbol coverage or exporting absolute addresses."""

import argparse
from collections import Counter, defaultdict
import ctypes
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory

import bw25_system as system
from bw23_system import check, clean_label, invoke
import profile_samples


def count(lines, phases, begin, end, expected):
    counts, unknown, offsets = Counter(), Counter(), defaultdict(Counter)
    for line in lines:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        stamp = re.match(r"^\s*(\d+)\.(\d{9}):\s+(.*)$", line)
        check(stamp, "malformed_time")
        t = int(stamp[1]) * 10**9 + int(stamp[2])
        if not begin <= t < end:
            continue
        sample = profile_samples.SAMPLE.fullmatch(stamp[3].strip())
        check(sample, "malformed_perf_sample")
        name = phases.at(t)
        counts[name] += 1
        loc = profile_samples.LOCATION.fullmatch(sample[2])
        if loc and not loc[1].startswith(("[unknown]", "0x")):
            continue
        unknown[name] += 1
        item = re.fullmatch(r"(/.*)\+0x([a-fA-F0-9]+)", sample[3])
        if item:
            offsets[name][item[1], int(item[2], 16)] += 1
    check(dict(counts) == {k: row["samples"] for k, row in expected.items()}
          and all(unknown[k] == row["unresolved"] for k, row in expected.items()), "changed_sample_totals")
    return offsets


def local_dispatch():
    library = ctypes.CDLL(None)
    result = defaultdict(list)
    with open("/proc/self/maps") as stream:
        mappings = [s.split(maxsplit=5) for s in stream]
    for name in ("memcpy", "memmove", "memset", "memcmp"):
        entry = ctypes.cast(getattr(library, name), ctypes.c_void_p).value
        for mapping in mappings:
            begin, end = (int(v, 16) for v in mapping[0].split("-"))
            if begin <= entry < end and len(mapping) == 6:
                offset = entry - begin + int(mapping[2], 16)
                result[os.path.realpath(mapping[5].strip())].append([name, offset])
                break
    return result


def program(*cmd):
    return subprocess.check_output(cmd, text=True, errors="replace", stderr=subprocess.DEVNULL,
                                   env=dict(os.environ, LC_ALL="C"), timeout=4)


def elf_metadata(path, functions):
    meta = {"module": clean_label(Path(path).name)}
    segments = []
    if Path(path).is_file():
        try:
            notes = program("readelf", "-nW", path)
            build = re.search(r"Build ID: ([a-f0-9]+)", notes)
            meta["offline_build_id"] = build[1] if build else None
            for line in program("readelf", "-lW", path).splitlines():
                values = line.split()
                if values[:1] == ["LOAD"] and "E" in "".join(values[6:-1]):
                    segments.append(tuple(int(values[i], 16) for i in (1, 2, 4)))
            meta["observer_dispatch_file_offsets"] = functions.get(os.path.realpath(path), [])
        except (OSError, ValueError, subprocess.SubprocessError):
            meta["gap"] = "local_elf_unavailable"
    return meta, segments


def mnemonic(path, segments, offset):
    for start, addr, size in segments:
        if start <= offset < start + size:
            pc = offset - start + addr
            try:
                text = program("objdump", "-d", "--no-show-raw-insn", "--start-address=" + hex(pc),
                               "--stop-address=" + hex(pc + 32), path)
            except (OSError, subprocess.SubprocessError):
                return None
            op = re.search(rf"^\s*0*{pc:x}:\s+((?:(?:lock|rep|repz|repnz)\s+)?[a-z][a-z0-9._]+)\b",
                           text, re.MULTILINE)
            return op[1] if op else None
    return None


def summarize(offsets, expected, top):
    functions = local_dispatch()
    cache, objects, output, names = {}, {}, {}, {}
    for phase, data in expected.items():
        hot = []
        for (path, offset), n in offsets[phase].most_common(top):
            if path not in objects:
                objects[path] = elf_metadata(path, functions)
                names[path] = str(len(names))
            if (path, offset) not in cache:
                cache[path, offset] = mnemonic(path, objects[path][1], offset)
            hot.append(dict(module=names[path], file_offset=offset, samples=n, mnemonic=cache[path, offset]))
        output[phase] = dict(samples=data["samples"], unresolved=data["unresolved"],
                             with_offset=sum(offsets[phase].values()), top=hot)
    return dict(modules={names[k]: meta for k, (meta, _) in objects.items()}, phases=output)


def inspect(path, kind, top):
    doc = system.read(path / "evidence.private")
    check((path / "app.exit").read_text().strip() == "0", "application_failed")
    phases, mark, actual = system.workload(path, doc["scope"])
    check(all(doc.get(k) == v for k, v in actual.items()), "changed_ledger")
    row, = (r for r in doc["records"] if r["kind"] == kind)
    detail = row["detail"]
    folder = path / (kind + ".private")
    pid, tid, _ = (folder / "focus").read_text().split()
    check(int(pid) == mark["pid"] and "target_filter" in detail, "require_targeted_capture")
    system.verify_perf_target(folder, detail, kind, row["target"], pid, tid)
    target = ["--tid", tid] if row["target"] == "thread" else ["--pid", pid]
    with TemporaryDirectory() as tmp:
        trace = invoke(Path(tmp), "decode", ["perf", "script", *target, "-G", "--ns", "-i",
                       str(folder / "perf.data"), "-F", "time,event,ip,sym,symoff,dso,dsoff"], 90)
        with trace.open(errors="replace") as src:
            offsets = count(src, phases, detail["begin_ns"], detail["end_ns"], detail["phases"])
    return dict(case=doc["case"], kind=kind, ledger=actual["ledger_sha256"], attribution="offsets_only",
                capture_status=row["status"], **summarize(offsets, detail["phases"], top))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("capture", type=Path)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--kind", choices=("cpu", "cache"), required=True)
    p.add_argument("--top", type=int, choices=range(1, 17), default=8)
    args = p.parse_args()
    os.umask(0o077)
    result = inspect(args.capture, args.kind, args.top)
    system.write(args.out, result)
    print(system.encode({k: result[k] for k in ("case", "kind", "ledger", "attribution")}))


if __name__ == "__main__":
    main()
