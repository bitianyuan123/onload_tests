// Exercises the DS issuer and its actual team and TBB fallback. CPU memcpy and immediate CQ observations stand in for URMA.
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <sys/mman.h>
#include <sys/resource.h>
#include "tbb/parallel_for.h"
#include "tbb/task_arena.h"
#include "datasystem/common/rdma/native_read_executor.h"
#include "datasystem/common/rdma/native_read_pipeline.h"

namespace {
using namespace datasystem;
using namespace datasystem::urma_read;
constexpr size_t rows = 4096, depth = 16, width = 64, readers = 2;
struct Success {
    bool IsOk() const { return true; }
    bool IsError() const { return false; }
};

void Check(bool ok)
{
    if (!ok) throw std::runtime_error("SHM issuer invariant failed");
}

uint64_t Now(clockid_t id)
{
    timespec t{};
    Check(clock_gettime(id, &t) == 0);
    return t.tv_sec * 1000000000ULL + t.tv_nsec;
}

struct Storage {
    const size_t stride;
    const size_t length;
    char *src;
    char *dst;
    Plan plan;

    explicit Storage(size_t bytes) : stride(bytes), length(2 * rows * bytes)
    {
        src = static_cast<char *>(mmap(nullptr, length, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0));
        Check(src != MAP_FAILED);
        dst = src + rows * stride;
        memset(dst, 0, rows * stride);
        for (size_t i = 0; i < rows; ++i) {
            uint32_t id = i + 1;
            memset(src + i * stride, id % 251, stride);
            memcpy(src + i * stride, &id, sizeof(id));
            plan.rails[0].push_back({1, (i * 67 % rows) * stride, i * stride, static_cast<uint32_t>(stride)});
        }
        Check(!mprotect(src, rows * stride, PROT_READ));
    }
    ~Storage() { munmap(src, length); }
    Storage(const Storage &) = delete;

    void Verify()
    {
        for (const auto &p : plan.rails[0]) Check(!memcmp(dst + p.destination, src + p.source, p.size));
    }
};

struct alignas(128) Totals {
    size_t calls = 0, busy = 0, shared = 0;
};

void Run(PipelineWorkers &team, tbb::task_arena &arena, size_t sq, size_t bytes, size_t reps, int trial)
{
    std::atomic<uint64_t> loads{0};
    std::array<std::thread, readers> threads;
    std::array<Totals, readers> totals{};
    pthread_barrier_t gate;
    Check(!pthread_barrier_init(&gate, nullptr, readers + 1));
    for (size_t r = 0; r < readers; ++r) {
        threads[r] = std::thread([&, r] {
            Storage mem(bytes);
            auto &p = mem.plan;
            auto &total = totals[r];
            auto run = [&](size_t turn) {
                NativeReadStats stats;
                p.callerWindow = false;
                p.submitters = readers;
                p.Schedule(readers, width, depth, 1, 0, 0, (r + turn) % readers);
                auto post = [&](NativeReadStats &part, auto &, size_t, const Piece *src, size_t n, Submitted &out) {
                    Check(out.strictWindow && n == width);
                    for (size_t i = 0; i < n; ++i) {
                        const auto &piece = src[i];
                        memcpy(mem.dst + piece.destination, mem.src + piece.source, piece.size);
                    }
                    ++part.posts;
                    out.count = n;
                    out.jettyId = (out.laneBase + out.lane) % readers;
                    return Success{};
                };
                auto wait = [](NativeReadStats &, auto &, size_t, const Submitted &work, uint64_t &done) {
                    done += work.count;
                    return Success{};
                };
                auto ready = [](const Submitted &) { return true; };
                const auto remaining = [] { return 1000; };
                if (sq) {
                    Check(CallerWindow::Eligible(p, sq, 0));
                    CallerWindow selected(loads, p, sq, stats);
                    auto send = [&](size_t rail, const Piece *first, size_t n, Submitted &work) {
                        return post(stats, remaining, rail, first, n, work);
                    };
                    auto reap = [&](size_t rail, const Submitted &work, uint64_t &done) {
                        return wait(stats, remaining, rail, work, done);
                    };
                    Execute<Success>(p, stats, send, reap, width, depth, true, +ready);
                    total.shared += stats.callerSqShared;
                } else {
                    auto launch = [&](size_t n, auto work) {
                        auto rank = [&](size_t i) { work(i, remaining); };
                        if (team.TryRun(n, rank)) return;
                        ++total.busy;
                        arena.execute([&] {
                            tbb::task_group_context isolated(tbb::task_group_context::isolated);
                            tbb::parallel_for(size_t{0}, n, rank, tbb::simple_partitioner{}, isolated);
                        });
                    };
                    const auto cfg = PipelineConfig::Select(p, depth);
                    Check(cfg.posters == readers);
                    RunPipelines<Success>(p, cfg, stats, launch, post, wait, +ready);
                }
                Check(stats.drained && stats.wrs == rows && stats.completed == rows && stats.posts == rows / width);
                ++total.calls;
            };
            for (size_t i = 0; i < 8; ++i) run(i);
            mem.Verify();
            memset(mem.dst, 0, rows * bytes);
            total = {};
            pthread_barrier_wait(&gate);
            pthread_barrier_wait(&gate);
            for (size_t i = 0; i < reps; ++i) run(i);
            pthread_barrier_wait(&gate);
            pthread_barrier_wait(&gate);
            mem.Verify();
        });
    }
    pthread_barrier_wait(&gate);
    rusage before{}, after{};
    getrusage(RUSAGE_SELF, &before);
    auto cpu = Now(CLOCK_PROCESS_CPUTIME_ID), wall = Now(CLOCK_MONOTONIC);
    pthread_barrier_wait(&gate);
    pthread_barrier_wait(&gate);
    wall = Now(CLOCK_MONOTONIC) - wall;
    cpu = Now(CLOCK_PROCESS_CPUTIME_ID) - cpu;
    getrusage(RUSAGE_SELF, &after);
    pthread_barrier_wait(&gate);
    for (auto &t : threads) t.join();
    pthread_barrier_destroy(&gate);
    Check(!loads.load());
    size_t calls = 0, busy = 0, shared = 0;
    for (const auto &v : totals) {
        calls += v.calls;
        busy += v.busy;
        shared += v.shared;
    }
    std::cout << trial << ',' << bytes << ',' << sq << ',' << calls << ',' << busy << ',' << shared << ','
              << wall << ',' << cpu << ',' << after.ru_nvcsw - before.ru_nvcsw << ','
              << after.ru_nivcsw - before.ru_nivcsw << '\n';
}
} // namespace

int main(int argc, char **argv)
{
    Check(argc == 2);
    PipelineWorkers team(argv[1], readers, "0", nullptr);
    Check(team.Valid());
    tbb::task_arena arena(readers);
    std::cout << "trial,bytes,caller_sqs,windows,team_busy,shared,wall_ns,cpu_ns,voluntary,involuntary\n";
    for (size_t bytes : {4, 656}) {
        for (int t = 0; t < 4; ++t) {
            for (size_t mode : {0, 1, 2, 2, 1, 0}) Run(team, arena, mode, bytes, bytes == 4 ? 512 : 64, t);
        }
    }
}
