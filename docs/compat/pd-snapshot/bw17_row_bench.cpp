// SPDX-License-Identifier: MIT
// Same indexed workload in separate processes with DS_NATIVE_READ_FAST_ROWS=0/1.
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <stdexcept>
#include <thread>

#include "datasystem/common/object_cache/native_row_index.h"

using namespace datasystem::native_rows;
namespace {
constexpr size_t SAMPLES = 256;
constexpr size_t WARMUP = 16;
constexpr int64_t PAGES = 2048;
constexpr int64_t EXTENT = 64;
const Layout source{ 64, 37376, { { 0, 584, 576 }, { 576, 584, 8 } } };
const Layout target{ 1, 584, { { 0, 576, 576 }, { 576, 8, 8 } } };

Tables History(const std::shared_ptr<Domain> &domain, int64_t requests)
{
    Tables layers(1);
    for (int64_t req = 0; req < requests; ++req) {
        auto table = std::make_shared<Table>(domain, source.rows);
        auto scope = std::make_shared<Scope>(domain);
        auto &layer = layers.front();
        layer.emplace(req, table);
        for (int64_t page = 0; page < PAGES; page += EXTENT) {
            auto key = std::to_string(req * PAGES + page) + std::string(72, 'p');
            auto grant = std::make_shared<Grant>(scope, key, EXTENT * source.bytes, source.bytes);
            for (int64_t p = 0; p < EXTENT; ++p) {
                table->Set(page + p, grant, p * source.bytes, UINT64_MAX);
            }
        }
    }
    return layers;
}

uint64_t Check(const Plan &plan, size_t n, uint64_t hash, bool sorted)
{
    if (plan.directJoined != (sorted && FastRowsEnabled()) || plan.size != n * target.bytes || plan.copied != plan.size || plan.spans.size() != n * 2
        || plan.fastIndexed != FastRowsEnabled() || plan.fastJoined != FastRowsEnabled()) {
        throw std::runtime_error("incorrect row count or path");
    }
    auto feed = [&](uint64_t x) { hash = (hash ^ x) * 1099511628211ULL; };
    for (const auto &key : plan.keys) {
        for (unsigned char c : key) {
            feed(c);
        }
    }
    for (const auto &range : plan.ranges) {
        feed(range.key);
        feed(range.offset);
        feed(range.length);
    }
    for (const auto &span : plan.spans) {
        feed(span[0]);
        feed(span[1]);
        feed(span[2]);
    }
    return hash;
}

void Run(int64_t requests, int64_t count, bool sorted)
{
    const auto domain = std::make_shared<Domain>();
    const auto layers = History(domain, requests);
    const size_t n = requests * count;
    const std::vector<uint64_t> bounds{ n * target.bytes };
    const RowPolicy policy{ 0, 0, RowTimings{ true } };
    using Samples = std::array<uint64_t, SAMPLES>;
    std::array<Samples, 8> times{};
    std::vector<Row> rows(n);
    uint64_t checksum = 0;
    for (int64_t step = 0; step < static_cast<int64_t>(SAMPLES + WARMUP); ++step) {
        for (int64_t slot = 0; slot < requests; ++slot) {
            for (int64_t i = 0; i < count; ++i) {
                const auto page = (step * 17 + i * 67) % PAGES;
                const auto row = (step + slot + i * 13 + i / PAGES * 31) % 64;
                rows[slot * count + i] = { slot, page * 64 + row, slot * count + i };
            }
        }
        if (sorted) {
            std::sort(rows.begin(), rows.end());
        }
        const auto start = policy.times.Now();
        const auto selected = Select(rows, source.rows, n);
        const auto selectedAt = policy.times.Now();
        const auto lease = Lookup(domain, *selected, layers, source, target, bounds, policy);
        const auto built = policy.times.Now();
        if (!lease || !ValidReadPlan(*lease->plan)) {
            throw std::runtime_error("invalid plan");
        }
        const auto end = policy.times.Now();
        checksum = Check(*lease->plan, n, checksum, sorted);
        if (step >= static_cast<int64_t>(WARMUP)) {
            const auto &t = lease->plan->times;
            const uint64_t sample[] = { end - start, selectedAt - start, t.snapshot, t.dedup, t.build,
                                        t.sort, t.merge, end - built };
            for (size_t i = 0; i < times.size(); ++i) {
                times[i][step - WARMUP] = sample[i];
            }
        }
    }
    std::printf("%d,%d,%lld,%lld,%zu,%llu", FastRowsEnabled(), sorted, static_cast<long long>(requests),
                static_cast<long long>(count), SAMPLES, static_cast<unsigned long long>(checksum));
    for (auto &series : times) {
        std::sort(series.begin(), series.end());
        std::printf(",%llu,%llu", static_cast<unsigned long long>(series[(SAMPLES - 1) / 2]),
                    static_cast<unsigned long long>(series[(99 * SAMPLES - 1) / 100]));
    }
    std::puts("");
}
}  // namespace

int main()
{
    if (!DensePlanEnabled() || !RadixSortEnabled() || !RowSortEnabled() || C4PlanesEnabled()) {
        std::fputs("Require dense plan, radix sort and row sort, with C4 planes off\n", stderr);
        return 2;
    }
    std::thread([] {}).join();
    std::puts("fast,sorted,batch,miss,samples,checksum,total50_ns,total99_ns,select50_ns,select99_ns,"
              "snapshot50_ns,snapshot99_ns,dedup50_ns,dedup99_ns,build50_ns,build99_ns,sort50_ns,"
              "sort99_ns,merge50_ns,merge99_ns,validate50_ns,validate99_ns");
    for (bool sorted : { false, true }) {
        Run(1, 200, sorted);
        Run(4, 64, sorted);
        Run(16, 200, sorted);
        Run(64, 128, sorted);
        Run(1, 8192, sorted);
    }
}
