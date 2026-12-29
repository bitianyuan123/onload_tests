// SPDX-License-Identifier: MIT
// g++ -I"$DS/src" -std=c++17 -O3 -pthread bw20_cq_bench.cpp -o /tmp/bw20cq
// /tmp/bw20cq > bw20cq.csv && /tmp/bw20cq --runs > bw20cq-runs.csv
// CPU only. Replay route registration, completion dispatch and erase on one thread.
// No provider, hardware, RPC, waiting or payload transfer.
#include <cstdio>
#include <stdexcept>
#include <string_view>
#include <unordered_set>
#include "datasystem/common/rdma/native_read_plan.h"

namespace {
using namespace datasystem::urma_read;

struct Signal {
    explicit Signal(int) {}
    std::mutex mutex;
    std::condition_variable cv;
    void NotifyAll() {}
};

struct MockEvent {};
using Group = CompletionGroup<Signal>;
using Routes = ReadRoutes<MockEvent, int, Group, ChainTrace>;

constexpr size_t POLL = 64;
constexpr size_t ITERATIONS = 1000;
constexpr size_t ROUNDS = 24;

void Require(bool condition)
{
    if (!condition) {
        throw std::runtime_error("incomplete CQ replay");
    }
}

void Replay(size_t chains, size_t polls, bool runs)
{
    const size_t width = POLL * polls / chains;
    Require(width && width <= MAX_CHAIN);
    const Endpoint peer{ "host.domain.example:5678", "f0e0e935-4529-4d29-88e2-706f9f08a848", 512, 4096 };
    const auto owner = std::make_shared<int>(4);
    Routes routes(true);
    std::array<std::shared_ptr<Group>, 8> active;
    std::unordered_set<uint64_t> legacy;
    std::array<uint64_t, 2 * POLL> keys;
    for (size_t i = 0; i < POLL * polls; ++i) {
        keys[i] = (i % chains) * MAX_CHAIN + i / chains;
    }
    std::array<std::vector<double>, 4> samples;
    for (size_t r = 0; r < (ROUNDS + 2) * 4; ++r) {
        const auto mode = std::min(r % 8, 7 - r % 8);
        const bool grouped = mode & 1;
        const bool folded = mode & 2;
        uint64_t published = 0;
        const auto start = TraceNowNs();
        for (size_t rep = 0; rep < ITERATIONS; ++rep) {
            for (size_t i = 0; i < chains; ++i) {
                active[i] = grouped ? Group::NewInBlock(width, peer)
                                    : std::make_shared<Group>(width, peer.address, peer.instanceId, peer.lazyWake);
                auto result = routes.Insert(MAX_CHAIN * i, width, owner, active[i], nullptr, 7,
                                            [](size_t) { return 584U; });
                Require(result == Routes::Registration::REGISTERED);
            }
            for (size_t p = 0; p < polls; ++p) {
                const auto *begin = keys.data() + p * POLL;
                if (folded) {
                    Require(routes.DispatchFolded(begin, POLL, PollTiming{}, legacy, false, published) == chains);
                } else if (!runs || !routes.DispatchRun(begin, POLL, PollTiming{}, legacy)) {
                    routes.DispatchBatch(begin, POLL, PollTiming{}, legacy, false);
                }
            }
            for (size_t i = 0; i < chains; ++i) {
                Require(active[i]->Ready() && routes.EraseChain(MAX_CHAIN * i, width));
            }
        }
        const auto elapsed = TraceNowNs() - start;
        Require(legacy.empty() && !routes.Size() && published == (folded ? ITERATIONS * chains : 0));
        if (r >= 8) {
            samples[mode].push_back(static_cast<double>(elapsed) / (ITERATIONS * polls));
        }
    }
    for (size_t mode = 0; mode < samples.size(); ++mode) {
        auto &s = samples[mode];
        std::sort(s.begin(), s.end());
        Require(s.size() == ROUNDS);
        std::printf("%zu,%zu,%zu,%zu,%zu,%u,%zu,%zu,%.2f,%.2f\n", chains, width, polls, mode & 1, mode >> 1,
                    static_cast<unsigned>(runs), ROUNDS, ITERATIONS, s[ROUNDS / 2], s[ROUNDS * 9 / 10]);
    }
}
}  // namespace

int main(int argc, char **argv)
{
    const bool runs = argc == 2 && std::string_view(argv[1]) == "--runs";
    if (argc != 1 && !runs) {
        std::fputs("usage: bw20cq [--runs]\n", stderr);
        return 2;
    }
    std::puts("chains,width,polls,group_block,cq_fold,cqe_runs,rounds,iterations,median_ns_per_poll,p90_ns_per_poll");
    for (size_t n : { 1, 2, 4, 8 }) {
        Replay(n, 1, runs);
        Replay(n, 2, runs);
    }
}
