// SPDX-License-Identifier: Apache-2.0
// Synthetic completion accounting only. No URMA traffic or timing of a DS RPC.
#include "datasystem/common/rdma/native_read_plan.h"
#include <cstdio>
#include <cstdlib>
#include <unordered_set>
using namespace datasystem::urma_read;
struct Signal {
    explicit Signal(int) {}
    void NotifyAll() {}
    bool IsError() const { return true; }
    Signal WaitFor(std::chrono::milliseconds) { return *this; }
};
struct Event {};
using Group = CompletionGroup<Signal>;
using Routes = ReadRoutes<Event, int, Group, ChainTrace>;
constexpr size_t rows = 8192;
constexpr size_t window = 512;
constexpr size_t pollSize = 32;
static double RunWindow(size_t chain) {
    std::atomic<uint64_t> sequence{0};
    auto routes = std::make_unique<Routes>();
    auto owner = std::make_shared<int>(7);
    std::array<std::shared_ptr<Group>, window / 32> groups;
    std::array<uint64_t, window> ids;
#ifndef ROUTES_ONLY
    std::array<Submitted, window / 32> flight;
#endif
    std::unordered_set<uint64_t> fallback;
    const auto start = std::chrono::steady_clock::now();
    for (size_t n = 0; n < 64 * rows / window; n++) {
        for (size_t i = 0; i < window; i += chain) {
            auto base = ReserveRouteIds(sequence, chain);
#ifndef ROUTES_ONLY
            auto &work = flight[i / chain];
            work = Submitted{};
            work.count = chain;
#ifdef BASELINE
            for (size_t j = 0; j < chain; j++)
                work.keys[j] = base + j;
#else
            work.firstId = base;
#endif
            asm volatile("" ::"r"(&work) : "memory");
#endif
            auto &g = groups[i / chain];
            g = std::make_shared<Group>(chain, "127.0.0.1:1001", "instance-abcdefghijklmnop", true);
            for (size_t j = 0; j < chain; j++)
                ids[i + j] = base + j;
            if (routes->Insert(base, chain, owner, g, nullptr, 0, [](size_t) { return 584U; }) !=
                Routes::Registration::REGISTERED)
                abort();
        }
        for (size_t i = 0; i < window; i += pollSize)
            routes->DispatchBatch(ids.data() + i, pollSize, PollTiming{}, fallback, false);
        if (!fallback.empty())
            abort();
        for (size_t i = 0; i < window; i += chain) {
            if (!groups[i / chain]->Success(chain, 0))
                abort();
#if defined(BASELINE) && defined(ROUTES_ONLY)
            if (!routes->Erase(ids[i], chain))
                abort();
#elif defined(ROUTES_ONLY)
            if (!routes->EraseChain(ids[i], chain))
                abort();
#elif defined(BASELINE)
            if (!routes->Erase(flight[i / chain].keys[0], flight[i / chain].count))
                abort();
#else
            if (!routes->EraseChain(flight[i / chain].firstId, flight[i / chain].count))
                abort();
#endif
        }
        if (routes->Size())
            abort();
    }
    return std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - start).count() / 64;
}
int main() {
    printf("sizeof(Submitted)=%zu bytes\n", sizeof(Submitted));
#ifdef BASELINE
    size_t modes = 1;
#else
    size_t modes = 3;
#endif
    std::array<std::vector<double>, 3> v;
    for (size_t i = 0; i < 16; i++)
        for (size_t j = 0; j < modes; j++) {
            size_t mode = (i + j) % modes;
            double x = RunWindow(32U << mode);
            if (i)
                v[mode].push_back(x);
        }
    for (size_t i = 0; i < modes; i++) {
        auto &t = v[i];
        std::sort(t.begin(), t.end());
        printf("chain=%u synthetic route us/8192 p50=%.2f min=%.2f max=%.2f\n", 32U << i, t[7], t.front(),
               t.back());
    }
}
