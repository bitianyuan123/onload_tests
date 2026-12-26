// SPDX-License-Identifier: Apache-2.0
// Run the production scheduler with deterministic completions. No network or timers.
#include <cassert>
#include <cstdlib>
#include <iostream>
#include "datasystem/common/rdma/native_read_plan.h"

namespace {
using namespace datasystem;
using namespace datasystem::urma_read;

struct Result {
    bool IsOk() const { return true; }
    bool IsError() const { return false; }
};

void Replay(size_t rows, size_t burst, size_t paths, size_t queues, bool refill)
{
    constexpr size_t chain = 32, budget = 512, width = 584;
    Plan plan;
    plan.parallelRails = paths > 1;
    plan.fanout = plan.ports = paths;
    plan.submitters = 4;
    plan.postBurst = burst;
    for (size_t i = 0; i < rows; ++i) {
        const auto r = i % paths;
        const auto src = 4096 + i * 1024;
        if (!plan.Add(r, 4096, src, 32768 + i * width, width, 4096)) std::abort();
    }
    auto depth = plan.BoundedDepth(chain, 16, budget);
    plan.Schedule(queues, chain, depth, 1, 0, 0, 0);
    NativeReadStats stats;
    std::vector<bool> seen(rows);
    auto submit = [&](size_t r, const Piece *p, size_t n, Submitted &out) {
        for (size_t i = 0; i < n; ++i) {
            auto id = (p[i].destination - 32768) / width;
            assert(id < rows && !seen.at(id) && id % paths == r);
            assert(p[i].source == 4096 + id * 1024 && p[i].size == width);
            seen.at(id) = true;
        }
        out.jettyId = out.lane;
        out.count = n;
        out.bytes = n * width;
        return Result{};
    };
    auto post = [&](size_t r, const Piece *p, size_t n, Submitted &out) {
        ++stats.posts;
        return submit(r, p, n, out);
    };
    auto parallel = [&](size_t, PostTask<Result> *tasks, size_t n) {
        for (size_t i = 0; i < n; ++i) {
            for (auto *p = tasks + i; p; p = p->next) {
                ++p->posts;
                p->result = submit(p->rail, p->pieces, p->count, *p->out);
            }
        }
    };
    auto wait = [](size_t, const Submitted &out, uint64_t &done) {
        done += out.count;
        return Result{};
    };
    auto ready = [](const Submitted &) { return true; };
    Execute<Result>(plan, stats, post, wait, chain, depth, refill, +ready, parallel);
    assert(stats.completed == rows && stats.wrs == rows && stats.drained && stats.peakOutstandingWrs <= budget);
    assert(std::count(seen.begin(), seen.end(), true) == static_cast<ptrdiff_t>(rows));
    std::cout << rows << ',' << paths << ',' << queues << ',' << burst << ',' << refill << ',' << stats.posts << ','
              << stats.parallelGroups << ',' << stats.parallelPosts << ',' << stats.peakOutstandingWrs << '\n';
}
}  // namespace

int main()
{
    std::cout << "rows,paths,queues_per_path,burst,refill,posts,dispatches,parallel_posts,peak_wr\n";
    for (size_t rows : {256, 745, 8192}) {
        for (size_t paths : {1, 4}) {
            for (size_t queues : {1, 4, 8}) {
                if (paths == 1 && queues == 1) continue;
                for (bool refill : {false, true}) {
                    for (size_t burst : {1, 2, 4}) {
                        Replay(rows, burst, paths, queues, refill);
                    }
                }
            }
        }
    }
}
