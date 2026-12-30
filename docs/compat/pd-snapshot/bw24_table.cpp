// SPDX-License-Identifier: MIT
// CPU-only replay of bw20_linear.window. No payload allocation, Worker, GPU or network.
#include <chrono>
#include <iomanip>
#include <iostream>
#ifdef BW24_COUNT_HOT_PATH
#include "bw24_table_pmu.h"
#endif
#include "datasystem/common/object_cache/native_row_index.h"

namespace {
using namespace datasystem::native_rows;
using Clock = std::chrono::steady_clock;
constexpr size_t BATCH = 256;
constexpr size_t WIDTH = 64;
constexpr size_t WINDOW = 8192;
constexpr size_t STEPS = 128;
constexpr uint64_t PAGE = WIDTH * 656;
static_assert(BATCH * WIDTH == WINDOW * 2);

void Check(bool ok, const char *message)
{
    if (!ok) {
        throw std::runtime_error(message);
    }
}

struct Sample {
    double snapshot[2]{};
    double release[2]{};
    std::array<double, STEPS> total{};
    size_t grantCount = 0;
    size_t hashCount[2]{};
};

struct Replay {
    const size_t pages;
    const bool aligned;
    const uint32_t seed;
    const std::shared_ptr<Domain> domain = std::make_shared<Domain>(true);
    const std::shared_ptr<Table> table = std::make_shared<Table>(domain, WIDTH);
    const Tables tables{ { { 0, table } } };
    std::vector<std::shared_ptr<Grant>> grants;
    Sample sample;
#ifdef BW24_COUNT_HOT_PATH
    TablePmu pmu;
#endif

    Replay(size_t context, bool align, uint32_t start) : pages(context / WIDTH), aligned(align), seed(start)
    {
        Check(context == 16384 || context == 131072, "context must be 16384 or 131072");
        size_t covered = 0, split = 0, direct = 0;
        uint64_t chunk = UINT64_MAX;
        for (size_t rank = 0; rank < BATCH; ++rank) {
            const auto scope = std::make_shared<Scope>(domain);
            for (size_t page = 0; page < pages; ++page) {
                const auto logical = Base(rank) + page;
                if (page % WIDTH == 0) {
                    grants.push_back(std::make_shared<Grant>(scope, std::to_string(grants.size()), WIDTH * PAGE, PAGE));
                    split += chunk == logical / WIDTH;
                }
                if (chunk != logical / WIDTH) {
                    chunk = logical / WIDTH;
                    ++covered;
                    direct += chunk < table->DirectLimit();
                }
                table->Set(logical, grants.back(), page % WIDTH * PAGE, UINT64_MAX);
            }
        }
        const auto stats = table->StorageStats();
        Check(stats.at("chunks") == covered && stats.at("direct_chunks") == direct, "directory coverage");
        Check(stats.at("dense_chunks") == (domain->compactChunks ? 0 : split), "unexpected expansion");
        Check(stats.at("two_run_chunks") == (domain->compactChunks ? split : 0), "unexpected split");
    }

    size_t Base(size_t rank) const
    {
        return aligned ? WIDTH + rank * (pages + WIDTH) : 1 + rank * (pages + 2);
    }

    void Window(int step, size_t half)
    {
        Selection selection;
        selection.pageRows = WIDTH;
        selection.pages.reserve(WINDOW);
        std::vector<size_t> physical;
        physical.reserve(WINDOW);
        const auto limit = table->DirectLimit();
        for (size_t index = 0; index < WINDOW; ++index) {
            const auto rank = (half * WINDOW + index) / WIDTH;
            const auto i = index % WIDTH;
            const auto page = (seed + step * 17 + rank * 31 + i * 67) % pages;
            const auto row = (seed + step + rank + i * 13) % WIDTH;
            const auto logical = Base(rank) + page;
            selection.pages.emplace_back(0, logical, uint64_t{ 1 } << row, row);
            physical.push_back(rank * pages + page);
            if (step >= 0) {
                sample.hashCount[half] += logical / WIDTH >= limit;
            }
        }
        RowPolicy policy{};
        std::vector<size_t> local;
        std::vector<Slice> slices;
        slices.reserve(WINDOW);
        Indexed lease(domain);
#ifdef BW24_COUNT_HOT_PATH
        if (step >= 0) {
            pmu.Count(true);
        }
#endif
        const auto before = Clock::now();
        const bool ok = lease.Snapshot(selection, tables, PAGE, local, slices, policy);
        const auto pinned = Clock::now();
        lease.Release();
        const auto end = Clock::now();
#ifdef BW24_COUNT_HOT_PATH
        if (step >= 0) {
            pmu.Count(false);
        }
#endif
        Check(ok && local.empty() && slices.size() == WINDOW, "short snapshot");
        Check(lease.pinnedScopes.size() == (domain->batchScope ? WINDOW / WIDTH : 0), "wrong scope count");
        for (size_t i = 0; i < WINDOW; ++i) {
            const auto &grant = lease.grants.at(slices[i][0]);
            Check(grant == grants.at(physical[i] / WIDTH) && slices[i][1] == physical[i] % WIDTH * PAGE,
                  "wrong grant or offset");
            Check(!grant->active && !grant->scope->active, "unbalanced release");
        }
        if (step >= 0) {
            using Us = std::chrono::duration<double, std::micro>;
            sample.grantCount += lease.grants.size();
            sample.snapshot[half] += Us(pinned - before).count();
            sample.release[half] += Us(end - pinned).count();
            sample.total[step] += Us(end - before).count();
        }
    }

    void Run()
    {
        const auto version = table->Revision();
        for (int step = -8; step < static_cast<int>(STEPS); ++step) {
            Window(step, 0);
            Window(step, 1);
        }
        Check(version == table->Revision(), "table changed during replay");
        for (const auto &grant : grants) {
            Check(!grant->active && !grant->scope->active, "active grant after drain");
        }
        const auto m = table->StorageStats();
        std::sort(sample.total.begin(), sample.total.end());
        std::cout << pages * WIDTH << ',' << aligned << ',' << seed << ',' << m.at("compact_chunks") << ','
                  << m.at("wide_directory") << ',' << m.at("batch_scope") << ',' << m.at("shared_snapshot") << ','
                  << m.at("chunks") << ',' << m.at("two_run_chunks") << ',' << m.at("dense_chunks") << ','
                  << m.at("direct_chunks") << ',' << m.at("direct_slots") << ',' << m.at("storage_bytes") << ','
                  << sample.hashCount[0] << ',' << sample.hashCount[1] << ',' << sample.grantCount << ','
                  << std::fixed << std::setprecision(3)
                  << sample.snapshot[0] / STEPS << ',' << sample.snapshot[1] / STEPS << ','
                  << sample.release[0] / STEPS << ',' << sample.release[1] / STEPS << ','
                  << sample.total[(STEPS - 1) / 2] << ',' << sample.total[(STEPS * 99 + 99) / 100 - 1];
#ifdef BW24_COUNT_HOT_PATH
        pmu.Report();
#endif
        std::cout << '\n';
    }
};
}  // namespace

int main(int argc, char **argv)
{
    try {
        Check(argc == 4, "expected CONTEXT ALIGNED SEED");
        const auto seed = std::stoull(argv[3]);
        Check(seed <= UINT32_MAX, "seed out of range");
        Replay(std::stoul(argv[1]), std::stoi(argv[2]) != 0, seed).Run();
        return 0;
    } catch (const std::exception &error) {
        std::cerr << "BW24 table check failed: " << error.what() << '\n';
        return 1;
    }
}
