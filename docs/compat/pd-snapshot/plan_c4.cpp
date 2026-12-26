// Standalone host measurement. Timing excludes selection, SDK, provider and GPU.
#include <algorithm>
#include <chrono>
#include <iostream>
#include "datasystem/common/object_cache/native_row_plan.h"

using namespace datasystem::native_rows;

int main(int argc, char **argv)
{
    const std::string_view only = argc == 2 ? argv[1] : "both";
    if (argc > 2 || (only != "both" && only != "c4" && only != "interleaved")) {
        return 2;
    }
    const Layout native{ 64, 37440, { { 0, 576, 576 }, { 36864, 8, 8 } } };
    const Layout packed{ 64, 37376, { { 0, 584, 576 }, { 576, 584, 8 } } };
    const Layout target{ 1, 584, { { 0, 576, 576 }, { 576, 8, 8 } } };
    const std::vector<uint64_t> bounds{ 149504 };
    std::cout << "pass,layout,planes,ranges,bytes,build_p50_ns,build_p99_ns\n";
    for (int pass : { 0, 1 }) {
        for (int arm : { pass, 1 - pass }) {
            if (only != "both" && only != (arm ? "interleaved" : "c4")) {
                continue;
            }
            const auto &src = arm ? packed : native;
            const std::vector<uint64_t> lengths(8, 64 * src.bytes);
            std::vector<int64_t> times;
            for (int step = 0; step < 544; ++step) {
                std::vector<Row> rows;
                for (int slot = 0; slot < 4; ++slot) {
                    for (int i = 0; i < 64; ++i) {
                        const int page = (step * 17 + i * 67) % 128;
                        rows.push_back({ slot, 64 * page + (step + slot + i * 13) % 64, slot * 64 + i });
                    }
                }
                auto selected = Select(rows, 64, 256);
                std::vector<Slice> slices;
                for (const auto &[slot, page, mask, last] : selected->pages) {
                    slices.push_back({ slot * 2 + page / 64, page % 64 * src.bytes });
                }
                const auto start = std::chrono::steady_clock::now();
                const auto plan = Build(*selected, lengths, slices, src, target, bounds);
                const auto elapsed = std::chrono::steady_clock::now() - start;
                if (!plan || plan->ranges.size() != (arm ? 256U : 512U) || plan->size != 149504
                    || plan->copied != plan->size || plan->c4Planes != (arm && C4PlanesEnabled())) {
                    return 1;
                }
                for (const auto &span : plan->spans) {
                    if (span[0] < 0 || span[0] + span[2] > 149504) {
                        return 2;
                    }
                }
                if (step >= 32) {
                    times.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
                }
            }
            std::sort(times.begin(), times.end());
            std::cout << pass << ',' << (arm ? "interleaved" : "c4") << ',' << (arm && C4PlanesEnabled())
                      << ',' << (arm ? 256 : 512) << ",149504," << times[255] << ',' << times[506] << '\n';
        }
    }
}
