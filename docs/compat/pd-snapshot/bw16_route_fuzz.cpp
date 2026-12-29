// SPDX-License-Identifier: Apache-2.0
#ifdef NDEBUG
#error "Run without NDEBUG"
#endif
#include "datasystem/common/rdma/native_read_plan.h"
#include <cassert>
#include <cstdio>
#include <numeric>
#include <random>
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
int main()
{
    std::mt19937 rng(209852);
    auto owner = std::make_shared<int>(1);
    for (auto wide : {false, true}) {
        Routes routes(wide);
        for (unsigned n = 2; n <= 128; n++)
            for (unsigned used = 1; used <= n; used++) {
                auto group = std::make_shared<G>(n, "h", "i", true);
                auto first = uint64_t(used) * 65536 + (wide ? 0 : 32);
                auto trace = std::make_shared<ChainTrace>(n);
                assert(routes.Insert(first, n, owner, group, trace, 7, [&](size_t i) {
                    return 584u + unsigned(i % ((n & 3) + 1));
                }) == Routes::Registration::REGISTERED);
                assert(!routes.Contains(first + n));
                for (unsigned j = n; j > used; --j)
                    assert(routes.Erase(first + j - 1));
                assert(routes.Size() == used);
                std::unordered_set<uint64_t> pending;
                std::vector<uint64_t> keys(used);
                std::iota(keys.begin(), keys.end(), first);
                if (used % 3)
                    std::shuffle(keys.begin(), keys.end(), rng);
                for (size_t i = 0; i < used;) {
                    size_t k = std::min(size_t(used) - i, size_t(1 + rng() % 64));
                    routes.DispatchBatch(keys.data() + i, k, PollTiming{}, pending, false);
                    routes.DispatchRun(keys.data() + i, k, PollTiming{}, pending);
                    i += k;
                }
                assert(pending.empty());
                assert(trace->pending == n - used);
                assert(group->Success(used, 0) == (used == n));
                assert(routes.EraseChain(first, used));
                assert(routes.Size() == 0);
            }
    }
}
