// SPDX-License-Identifier: MIT
// Single-thread host benchmark of native_rows::Build on indexed_bandwidth.compact_scatter inputs.
#include <cstdio>
#include "datasystem/common/object_cache/native_row_plan.h"

using namespace datasystem::native_rows;

namespace {
using Clock = std::chrono::steady_clock;
constexpr uint64_t PAGES = 2048;
constexpr size_t WARMUP = 16;
constexpr size_t SAMPLES = 256;

uint64_t Percentile(std::vector<uint64_t> &ns, size_t pct)
{
    std::sort(ns.begin(), ns.end());
    return ns[(pct * ns.size() - 1) / 100];
}

void Compare(const Plan &a, const Plan &b)
{
    if (a.size != b.size || a.copied != b.copied || a.spans != b.spans || a.sizes != b.sizes
        || a.ranges.size() != b.ranges.size() || a.c4Planes != b.c4Planes) {
        throw std::runtime_error("plan mismatch");
    }
    for (size_t i = 0; i < a.ranges.size(); ++i) {
        const auto &x = a.ranges[i];
        const auto &y = b.ranges[i];
        if (std::tie(x.key, x.offset, x.length) != std::tie(y.key, y.offset, y.length)) {
            throw std::runtime_error("range mismatch");
        }
    }
}

void Run(int64_t requests, int64_t count, uint64_t stride)
{
    const Layout src{ 64, 64 * stride, { { 0, stride, 576 }, { 576, stride, 8 } } };
    const Layout dst{ 1, 584, { { 0, 576, 576 }, { 576, 8, 8 } } };
    const std::vector<uint64_t> bounds{ requests * count * dst.bytes };
    const RowPolicy profile{ 0, 0, RowTimings{ true } };
    std::vector<uint64_t> build, sort, merge;
    for (int64_t step = 0; step < static_cast<int64_t>(SAMPLES + WARMUP); ++step) {
        std::vector<Row> rows;
        for (int64_t slot = 0; slot < requests; ++slot) {
            for (int64_t i = 0; i < count; ++i) {
                const auto page = (step * 17 + i * 67) % PAGES;
                const auto row = (step + slot + i * 13 + i / PAGES * 31) % 64;
                rows.push_back({ slot, static_cast<int64_t>(page * 64 + row), slot * count + i });
            }
        }
        auto selection = Select(rows, src.rows, rows.size());
        std::vector<uint64_t> ordinals(requests * (PAGES / 64));
        std::vector<uint64_t> lengths;
        std::vector<Slice> slices;
        for (const auto &page : selection->pages) {
            const auto slot = std::get<0>(page);
            const auto index = std::get<1>(page);
            auto &key = ordinals[slot * (PAGES / 64) + index / 64];
            if (!key) {
                lengths.push_back(64 * src.bytes);
                key = lengths.size();
            }
            slices.push_back({ key - 1, index % 64 * src.bytes });
        }
        const auto start = Clock::now();
        auto plan = Build(*selection, lengths, slices, src, dst, bounds, profile);
        const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
        auto ref = BuildSorted<Piece>(*selection, lengths, slices, src, dst, bounds);
        if (!plan || !ref) {
            throw std::runtime_error("invalid workload");
        }
        Compare(*plan, *ref);
        if (step >= static_cast<int64_t>(WARMUP)) {
            build.push_back(elapsed);
            sort.push_back(plan->times.sort);
            merge.push_back(plan->times.merge);
        }
    }
    std::printf("%d,%llu,%lld,%lld,%zu", RowSortEnabled(), static_cast<unsigned long long>(stride),
                static_cast<long long>(requests), static_cast<long long>(count), build.size());
    for (auto *series : { &build, &sort, &merge }) {
        const auto median = Percentile(*series, 50);
        const auto tail = Percentile(*series, 99);
        std::printf(",%llu,%llu", static_cast<unsigned long long>(median), static_cast<unsigned long long>(tail));
    }
    std::puts("");
}
}  // namespace

int main()
{
    if (!DensePlanEnabled() || !RadixSortEnabled()) {
        std::fputs("Set DS_NATIVE_READ_DENSE_PLAN=1 and DS_NATIVE_READ_RADIX_SORT=1\n", stderr);
        return 2;
    }
    std::puts("row_sort,stride,requests,rows_per_request,samples,build_p50_ns,build_p99_ns,sort_p50_ns,"
              "sort_p99_ns,merge_p50_ns,merge_p99_ns");
    for (uint64_t stride : { 584, 640, 1024 }) {
        for (int64_t count : { 1024, 4096, 8192 }) {
            Run(1, count, stride);
        }
        Run(4, 64, stride);
        Run(64, 128, stride);
    }
}
