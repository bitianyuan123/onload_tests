"""Compare DataSystem's real URMA adapter with a liburma dynamic symbol table."""

import argparse
import hashlib
import json
import os
import re
import subprocess
from pathlib import Path


def audit(source, library):
    shim = source / "src/datasystem/common/rdma/urma_dlopen_util.cpp"
    code = shim.read_text()
    code = re.sub(r"//[^\n]*|/\*.*?\*/", "", code, flags=re.S)
    direct = set(re.findall(r"\b(urma_[a-z0-9_]+)\s*\(", code))
    wrapped = direct or set(re.findall(r'"(urma_[a-z0-9_]+)"', code))
    if not wrapped:
        raise ValueError(f"No URMA adapter symbols found in {shim}")
    table = subprocess.check_output(
        ["readelf", "--wide", "--dyn-syms", library],
        text=True,
        env=dict(os.environ, LC_ALL="C"),
    )
    exported = set()
    for line in table.splitlines():
        fields = line.split()
        if len(fields) < 8 or fields[3] not in ("FUNC", "IFUNC"):
            continue
        binding, visibility, section, symbol = fields[4:8]
        if (
            binding not in ("GLOBAL", "WEAK")
            or visibility not in ("DEFAULT", "PROTECTED")
            or section == "UND"
        ):
            continue
        name = symbol.split("@@", 1)[0]
        if name.startswith("urma_"):
            exported.add(name)
    return {
        "library": str(library.resolve()),
        "sha256": hashlib.sha256(library.read_bytes()).hexdigest(),
        "adapter": "direct" if direct else "dlopen",
        "wrapped": len(wrapped),
        "matched": len(wrapped & exported),
        "missing": sorted(wrapped - exported),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path, help="DataSystem source tree")
    parser.add_argument(
        "--library", required=True, type=Path, help="liburma.so from the target release"
    )
    args = parser.parse_args()
    report = audit(args.source, args.library)
    print(json.dumps(report, indent=2))
    return int(bool(report["missing"]))


if __name__ == "__main__":
    raise SystemExit(main())
