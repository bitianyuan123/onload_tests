#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <unordered_set>
#include <thread>
#include "datasystem/common/rdma/urma_resource.h"
using namespace datasystem;
using namespace datasystem::urma_read;
using Group = CompletionGroup<Event>;
using Routes = ReadRoutes<UrmaEvent, int, Group, ChainTrace>;
using Block = EventBlock<UrmaEvent>;
struct Benchmark
{
    Routes routes;
    DirectEvents<UrmaEvent> direct;
    std::shared_ptr<int> owner = std::make_shared<int>(1);
    std::unordered_set<uint64_t> ready;
    std::atomic<uint64_t> ids{0};
    void run(int mode, int n, int cycles)
    {
        for (int r = 0; r < cycles; ++r)
        {
            uint64_t keys[32];
            const auto base = mode == 3 ? ReserveRouteIds(ids, n) : ids.fetch_add(n, std::memory_order_relaxed);
            auto group = std::make_shared<Group>(n, "peer", "id");
            for (int i = 0; i < n; ++i) keys[i] = base + i;
            if (mode == 2)
            {
                auto events = std::make_shared<Block>(n);
                for (int i = 0; i < n; ++i)
                {
                    auto &event = (*events)[i].emplace(base + i, std::weak_ptr<UrmaJetty>{}, std::string{},
                                                       std::string{}, 584, UrmaEvent::OperationType::READ, nullptr);
                    event.AttachReadGroup(group, i);
                }
                if (!direct.TryInsert(keys, n, events)) std::abort();
                events.reset();
                for (int i = 0; i < n; i++) ready.insert(keys[i]);
                while (!ready.empty())
                {
                    auto it = ready.begin();
                    std::shared_ptr<UrmaEvent> event;
                    if (!direct.Find(*it, event)) std::abort();
                    event->NotifyAll();
                    event->CompleteReadGroup();
                    ready.erase(it);
                }
                if (!direct.Erase(keys, n)) std::abort();
            }
            else
            {
                auto ok = routes.Insert(base, n, owner, group, nullptr, GetSteadyClockTimeStampUs(),
                                        [](size_t) { return 584u; });
                if (ok != Routes::Registration::REGISTERED) std::abort();
                for (int i = 0; i < n; i += 16)
                    routes.DispatchBatch(keys + i, std::min(n - i, 16), PollTiming{}, ready, false);
                if (!routes.Erase(base, n) || !ready.empty()) std::abort();
            }
        }
    }
};
int main(int argc, char **argv)
{
    std::thread([] {}).join();
    Benchmark bench;
    if (argc == 2)
    {
        int mode = std::atoi(argv[1]);
        if (mode != 2 && mode != 3) return 1;
        bench.run(mode, 16, 200000);
        std::printf("completed 200000 chains mode=%d\n", mode);
        return 0;
    }
    std::printf("bytes route_table=%zu direct_table=%zu event=%zu\n", sizeof(Routes), sizeof(bench.direct),
                sizeof(UrmaEvent));
    for (int n : {2, 8, 16, 32})
    {
        uint64_t samples[2][9]{};
        for (int m = 2; m < 4; m++) bench.run(m, n, 100);
        for (int j = 0; j < 9; j++)
            for (int k = 0; k < 2; k++)
            {
                int mode = 2 + ((j + k) % 2);
                int count = 5000;
                auto start = ThreadTimeNs();
                bench.run(mode, n, count);
                samples[mode - 2][j] = ThreadElapsedNs(start) / count;
            }
        for (auto &a : samples) std::sort(std::begin(a), std::end(a));
        std::printf("WR=%d thread_ns/chain mode2=%lu mode3=%lu\n", n, samples[0][4], samples[1][4]);
    }
}
