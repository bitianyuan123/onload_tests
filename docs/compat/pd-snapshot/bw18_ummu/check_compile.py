"""Compile-only check with stand-in layouts. This cannot validate target ABI or attachment."""
import itertools
from pathlib import Path
import subprocess
import tempfile

if __package__:
    from .prepare import plan, render, SYMBOLS
else:
    from prepare import plan, render, SYMBOLS

MOCKS = """
struct mock_cfg { unsigned long va, len; };
struct mock_caps { unsigned char sva_sep_mode_en; };
struct mock_dev { unsigned long d; int ub_dev; unsigned int chip_id, die_id; struct mock_caps caps; };
struct mock_matt { unsigned int l_tid, r_tid; };
struct mock_domain { unsigned long pgsize_bitmap; };
"""


def check_compile():
    symbols = {s:1 for v in SYMBOLS.values() for s in v}
    variants = set()
    with tempfile.TemporaryDirectory() as tmp:
        src = Path(tmp) / "probe.bt"
        obj = Path(tmp) / "probe.o"
        for prefix, maps, leaf, roles, token in itertools.product((False,True), repeat=5):
            opts = [k for k, b in zip(("maps","leaf","roles","token"), (maps,leaf,roles,token)) if not b]
            info = plan(symbols, prefix, opts)
            if info["bits"] in variants:
                continue
            variants.add(info["bits"])
            text = render(info).replace("arg7", "arg5")
            for real, fake in (("ubcore_seg_cfg","mock_cfg"), ("udma_dev","mock_dev"),
                               ("ummu_matt_domain","mock_matt"), ("iommu_domain","mock_domain")):
                text = text.replace("struct " + real, "struct " + fake)
            src.write_text(MOCKS + text)
            process = subprocess.run(["bpftrace", "--emit-elf", str(obj), str(src), "0", "1073741824"],
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            if process.returncode:
                raise SystemExit(process.stdout)
    print("mock layout, arg7 replaced for build host, compiled variants:", len(variants))


if __name__ == "__main__":
    check_compile()
