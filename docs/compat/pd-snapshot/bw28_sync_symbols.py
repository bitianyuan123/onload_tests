"""Resolve sampled return PCs against the same on-disk ELF. All paths and PCs remain local."""

from collections import Counter, defaultdict
import json
import os
from pathlib import Path
import re
import struct
import subprocess

from bw23_system import clean_label

FRAME = re.compile(r"^\s*([\da-fA-F]+)\s+(.+) \((.*)\)\s*$")


def save_maps(root, pid):
    lines = Path(f"/proc/{pid}/maps").read_text().splitlines()
    (root / "symbols.maps.private").write_text(
        "\n".join(line for line in lines if "x" in line.split(None, 2)[1])
    )


def executable(path):
    with path.open("rb") as stream:
        header = stream.read(64)
        if len(header) != 64 or header[:6] != b"\x7fELF\x02\x01":
            return
        offset = struct.unpack_from("<Q", header, 32)[0]
        stride, n = struct.unpack_from("<HH", header, 54)
        if n > 512 or stride != 56:
            return
        stream.seek(offset)
        for _ in range(n):
            kind, flags, off, base, _, length, _, _ = struct.unpack("<IIQQQQQQ", stream.read(56))
            if kind == 1 and flags & 1:
                yield off, off + length, base


def symbols(root):
    mappings = []
    for line in (root / "symbols.maps.private").read_text().splitlines():
        row = line.split(None, 5)
        if len(row) != 6 or not row[5].startswith("/") or row[5].endswith(" (deleted)"):
            continue
        lo, hi = map(lambda v: int(v, 16), row[0].split("-"))
        mappings.append((lo, hi, int(row[2], 16), row[3], int(row[4]), Path(row[5])))
    frequencies = Counter()
    depth = -1
    with (root / "syncstack").open(errors="replace") as source:
        for line in source:
            if line.startswith("SYNC "):
                depth = 0
                continue
            m = FRAME.fullmatch(line)
            if m and depth >= 0:
                pc = int(m[1], 16)
                if not pc:
                    depth = -1
                    continue
                if m[2].startswith(("0x", "[unknown]")) or (depth and m[2].endswith("+0")):
                    frequencies[pc, int(bool(depth))] += 1
                depth += 1
    grouped = defaultdict(list)
    for (pc, adjust), _ in frequencies.most_common(2048):
        for lo, hi, off, dev, inode, path in mappings:
            if lo <= pc - adjust < hi:
                grouped[(path, dev, inode)].append((f"{pc}-{adjust}", off + pc - adjust - lo))
                break
    lookup = {}
    for (path, dev, inode), positions in list(grouped.items())[:12]:
        try:
            st = path.stat()
            if (os.major(st.st_dev), os.minor(st.st_dev), st.st_ino) != (
                *[int(x, 16) for x in dev.split(":")],
                inode,
            ):
                continue
            pcs = {}
            for lo, hi, base in executable(path):
                for key, off in positions:
                    if lo <= off < hi:
                        pcs[key] = hex(base + off - lo)
            if not pcs:
                continue
            out = subprocess.run(
                ["addr2line", "-f", "-C", "-e", str(path)],
                input="\n".join(pcs.values()) + "\n",
                text=True,
                capture_output=True,
                timeout=3,
                env=dict(os.environ, DEBUGINFOD_URLS="", LC_ALL="C"),
                check=True,
            )
            lines = out.stdout.splitlines()
            if len(lines) != 2 * len(pcs):
                continue
            for key, fn in zip(pcs, lines[::2], strict=True):
                if fn not in ("??", "?"):
                    lookup[key] = clean_label(fn)
        except (OSError, struct.error, subprocess.SubprocessError, UnicodeError):
            continue
    (root / "symbols.private").write_text(json.dumps(lookup))


def frames(row, lookup):
    result = []
    depth = 0
    for entry in row.splitlines():
        m = FRAME.fullmatch(entry)
        if m:
            if not int(m[1], 16):
                break
            key = f"{int(m[1], 16)}-{int(bool(depth))}"
            name = lookup.get(key, m[2])
            if key not in lookup and depth and name.endswith("+0"):
                name = "[redacted]"
            depth += 1
        else:
            continue
        if re.search("[a-zA-Z_]", name) and not name.startswith(("[unknown]", "0x", "Unknown")):
            result.append(clean_label(name))
    return tuple(result[:12])
