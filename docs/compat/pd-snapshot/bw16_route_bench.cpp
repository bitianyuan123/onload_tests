// SPDX-License-Identifier: Apache-2.0
#include "datasystem/common/rdma/native_read_plan.h"
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <thread>
#include <unordered_set>
using namespace datasystem::urma_read;
struct Result {
    bool IsError() const { return true; }
};
struct Signal {
    explicit Signal(int) {}
    void NotifyAll() {}
    Result WaitFor(std::chrono::milliseconds) { return {}; }
};
struct E {
};
using G = CompletionGroup<Signal>;
using Routes = ReadRoutes<E, int, G, ChainTrace>;
int main(int argc, char **argv)
{
    if (argc != 5 || (std::string(argv[2]) != "16" && std::string(argv[2]) != "64"))
        return 2;
    for (auto index : {1, 3, 4})
        if (std::string(argv[index]) != "0" && std::string(argv[index]) != "1")
            return 2;
    std::thread([] {}).join();
    int iswide = std::atoi(argv[1]);
    int cqe = std::atoi(argv[2]);
    int run = std::atoi(argv[3]);
    int stride = std::atoi(argv[4]);
    int nwr = 128;
    auto owner = std::make_shared<int>(1);
#ifdef OLD_ROUTE
    if (iswide)
        return 2;
    Routes routes;
#else
    Routes routes(iswide);
#endif
    std::unordered_set<uint64_t> legacy;
    std::array<uint64_t, 8192> keys;
    std::array<std::shared_ptr<G>, 64> groups;
    uint64_t start = 0;
    auto bench = [&] {
        uint64_t base = start;
        for (int i = 0; i < 64; i++) {
            auto group = std::make_shared<G>(128, "host-address", "unique-endpoint-instance-hash", true);
            auto first = base + nwr * i;
            for (int j = 0; j < nwr; j++)
                keys[nwr * i + j] = first + j;
            if (routes.Insert(first, nwr, owner, group, nullptr, 7, [&](size_t j) {
                    return stride > 0 ? 584U : 584U + unsigned(j & 1);
                }) != Routes::Registration::REGISTERED)
                std::abort();
            groups[i] = std::move(group);
        }
        for (int i = 0; i < 8192; i += cqe) {
            auto p = keys.data() + i;
            if (!run || !routes.DispatchRun(p, cqe, PollTiming{}, legacy))
                routes.DispatchBatch(p, cqe, PollTiming{}, legacy, false);
        }
        if (!legacy.empty())
            std::abort();
        for (int i = 0; i < 64; i++) {
            if (!groups[i]->Success(nwr, 0) || !routes.EraseChain(base + nwr * i, nwr))
                std::abort();
            groups[i].reset();
        }
        start += 8192;
    };
    for (int i = 0; i < 12; i++)
        bench();
    unsigned repeats = 180;
    auto a = std::chrono::steady_clock::now();
    for (unsigned i = 0; i < repeats; i++)
        bench();
    auto b = std::chrono::steady_clock::now();
    std::cout << std::chrono::duration_cast<std::chrono::nanoseconds>(b - a).count() / (1000. * repeats) << "\n";
}
