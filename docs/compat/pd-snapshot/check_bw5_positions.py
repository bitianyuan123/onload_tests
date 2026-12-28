"""Cross-check the C probe's source offsets against the actual SDK harness. No network or registered memory."""
import argparse
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import numpy as np

from indexed_bandwidth import inputs

SOURCE = r"""
#define SPARSE_FAKE
#define main sparse_main
#include "urma_sparse_probe.c"
#undef main
int main(void)
{
    unsigned pos[8192];
    for (unsigned pat = 1; pat <= 2; ++pat) {
        for (unsigned large = 0; large <= 1; ++large) {
            shape s = {.rows=large ? 8192 : 256, .pages=large ? 2048 : 128,
                       .pattern=pat, .requests=large ? 1 : 4};
            for (unsigned j = 0; j < 64; ++j) {
                positions(&s, j, pos);
                if (fwrite(pos, sizeof(*pos), s.rows, stdout) != s.rows) return 1;
            }
        }
    }
    return 0;
}
"""


def compare(values):
    offset = 0
    for order in ("input", "sorted"):
        for requests, pages, rows in ((4, 128, 64), (1, 2048, 8192)):
            cfg = SimpleNamespace(requests=requests, pages=pages, rows=rows, pattern="scatter")
            for phase in range(64):
                table, _ = inputs(cfg, phase)
                expected = [slot*pages*64 + pos for slot, pos, _ in table.tolist()]
                if order == "sorted":
                    parents = {}
                    for pos in expected:
                        parents.setdefault(pos // 4096, []).append(pos)
                    expected = [pos for group in parents.values() for pos in sorted(group)]
                end = offset + rows * requests
                if not np.array_equal(expected, values[offset:end]):
                    raise ValueError((order, requests, rows, phase))
                offset = end
    if len(values) != offset:
        raise ValueError("unexpected extra positions")
    print(f"256 traces, {offset} source positions match")


if __name__ == "__main__":
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("source", type=Path, help="B089 source containing src/urma")
    root = args.parse_args().source / "src/urma"
    inc = [root/"tools/urma_perftest", root/"lib/urma/core/include", root/"lib/urma/bond/include",
           root/"common/include", Path(__file__).resolve().parent]
    with TemporaryDirectory() as temp:
        binary = Path(temp)/"positions"
        subprocess.run([os.environ.get("HOSTCC", "cc"), "-O2", "-std=gnu99", "-pthread",
                        *[f"-I{p}" for p in inc], "-x", "c", "-", "-o", binary], input=SOURCE,
                       text=True, check=True)
        compare(np.frombuffer(subprocess.check_output([binary]), dtype=np.uint32))
