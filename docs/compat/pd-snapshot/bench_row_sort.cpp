// SPDX-License-Identifier: Apache-2.0
// Sort-only replay. Allocation of the input and the independent ordering oracle are outside the timer.
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <random>
#include <string_view>
#include <vector>
#include "datasystem/common/object_cache/native_row_plan.h"

namespace {
using namespace datasystem::native_rows;
using Pieces = std::vector<PackedPiece>;

// Reproduce BW2's fixed 16-bit histogram and guarded pass count without its range-merging change.
void FieldSort(Pieces &pieces)
{
    if (pieces.size() < 512) {
        std::sort(pieces.begin(), pieces.end());
        return;
    }
    static thread_local Pieces scratch;
    static thread_local std::vector<uint32_t> offsets;
    scratch.resize(pieces.size(), PackedPiece{ 0, 0, 0 });
    uint64_t highest = 0;
    for (const auto &p : pieces) {
        highest = std::max(highest, p.word);
    }
    unsigned passes = 1;
    while (passes < 4 && (highest >> (16 * passes))) {
        ++passes;
    }
    for (unsigned pass = 0; pass < passes; ++pass) {
        const auto shift = 16 * pass;
        const auto &src = pass % 2 ? scratch : pieces;
        auto &dst = pass % 2 ? pieces : scratch;
        offsets.assign(1U << 16, 0);
        for (const auto &p : src) {
            ++offsets[(p.word >> shift) & 65535];
        }
        uint32_t sum = 0;
        for (auto &offset : offsets) {
            const auto count = offset;
            offset = sum;
            sum += count;
        }
        for (const auto &p : src) {
            dst[offsets[(p.word >> shift) & 65535]++] = p;
        }
    }
    if (passes % 2) {
        pieces.swap(scratch);
    }
}

Pieces Input(std::string_view shape, size_t n, size_t step)
{
    std::mt19937_64 random(1494 + step);
    std::array<uint16_t, 32> parents{};
    uint16_t next = 0;
    Pieces pieces;
    pieces.reserve(n);
    for (size_t i = 0; i < n; ++i) {
        if (shape == "bw2") {
            const auto page = (step * 17 + i * 67) % 2048;
            const auto row = (step + i * 13 + i / 2048 * 31) % 64;
            auto &id = parents[page / 64];
            if (!id) {
                id = ++next;
            }
            pieces.emplace_back(id - 1, (page % 64 * 64 + row) * 584, i * 2);
            continue;
        }
        size_t pos = i;
        if (shape == "random") {
            pos = random() % (2048 * 64);
        } else if (shape == "hot") {
            pos = random() % 32;
        } else if (shape == "reverse") {
            pos = n - i - 1;
        } else if (shape == "last_unordered" && i + 1 == n) {
            pos = 1;
        }
        pieces.emplace_back(pos / 4096, pos % 4096 * 584, i * 2);
    }
    return pieces;
}

void Replay(const char *shape, size_t n)
{
    constexpr size_t warmup = 6, steps = 129;
    std::array<std::vector<int64_t>, 3> timings;
    Pieces working;
    for (size_t step = 0; step < warmup + steps; ++step) {
        auto input = Input(shape, n, step);
        auto expected = input;
        std::sort(expected.begin(), expected.end());
        for (size_t i = 0; i < timings.size(); ++i) {
            const auto mode = (i + step) % timings.size();
            working = input;
            auto start = std::chrono::steady_clock::now();
            if (!std::is_sorted(working.begin(), working.end())) {
                if (mode == 0) {
                    std::sort(working.begin(), working.end());
                } else if (mode == 1) {
                    FieldSort(working);
                } else {
                    SortPieces(working);
                }
            }
            auto stop = std::chrono::steady_clock::now();
            if (!std::equal(working.begin(), working.end(), expected.begin(), expected.end(),
                            [](auto &a, auto &b) { return a.word == b.word; })) {
                throw std::runtime_error("packed ordering mismatch");
            }
            if (step >= warmup) {
                timings[mode].push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start).count());
            }
        }
    }
    std::printf("%s,%zu,%zu", shape, n, steps);
    for (auto &v : timings) {
        std::sort(v.begin(), v.end());
        std::printf(",%lld,%lld", static_cast<long long>(v[(steps * 50 - 1) / 100]),
                    static_cast<long long>(v[(steps * 95 - 1) / 100]));
    }
    std::puts("");
}
}  // namespace

int main()
{
    if (!RadixSortEnabled()) {
        std::fputs("Set DS_NATIVE_READ_RADIX_SORT=1 to compare the enabled production sort.\n", stderr);
        return 2;
    }
    std::puts("pattern,pieces,windows,std_p50_ns,std_p95_ns,bw2_p50_ns,bw2_p95_ns,adaptive_p50_ns,adaptive_p95_ns");
    for (size_t n : { 256, 512, 744, 1024, 2048, 8192 }) {
        for (const char *shape : { "bw2", "random", "hot", "sorted", "reverse", "last_unordered" }) {
            Replay(shape, n);
        }
    }
}
