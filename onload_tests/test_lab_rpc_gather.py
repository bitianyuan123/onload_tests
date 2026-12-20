"""Compile the actual patch planner without linking a DS worker or a URMA SDK."""

import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path


class PackedGather(unittest.TestCase):
    @unittest.skipUnless(shutil.which("c++"), "need a C++17 compiler")
    def test_every_supported_interval_count(self):
        patch = Path(__file__).resolve().parents[1] / "patches/lab-ds-packed-gather.patch"
        lines = patch.read_text().splitlines()
        planner = lines[lines.index("+struct PackedGather {"):lines.index("+}  // namespace")]
        source = """
#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <vector>
struct LocalSgeInfo { uint64_t writeSize; };
""" + "\n".join(line[1:] for line in planner) + """
int main()
{
    std::vector<LocalSgeInfo> spans;
    std::vector<size_t> best(10001);
    for (size_t n = 1; n <= 10000; ++n) {
        spans.push_back({584});
        const size_t posts = (n + 255) / 256;
        best[n] = n;
        for (size_t j = 1; j <= 256 && j <= n; ++j) {
            if ((n - j + 255) / 256 + 1 == posts) {
                best[n] = std::min(best[n], best[n-j] + (j + 12) / 13);
            }
        }
        const bool align = PackedGather::Align(spans);
        const auto plan = PackedGather::Plan(spans, align);
        size_t calls = 0;
        for (size_t left = n; left;) {
            const size_t batch = PackedGather::Batch(left, align);
            assert(batch && batch <= left && batch <= 256);
            left -= batch;
            ++calls;
        }
        assert(calls == posts && plan.wrs == best[n]);
        if (n == 260) assert(plan.wrs == 20 && PackedGather::Plan(spans, false).wrs == 21);
    }
    spans.assign(260, {1});
    spans[255] = spans[256] = {1024};
    assert(PackedGather::Plan(spans, true).maxBytes > PackedGather::Plan(spans, false).maxBytes);
    assert(!PackedGather::Align(spans));
}
"""
        with tempfile.TemporaryDirectory() as tmp:
            exe = str(Path(tmp) / "gather")
            subprocess.run(["c++", "-std=c++17", "-Wall", "-Werror", "-O1", "-x", "c++", "-", "-o", exe],
                           input=source, text=True, check=True, timeout=30)
            subprocess.run([exe], check=True, timeout=30)
