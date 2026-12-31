// Replay the production scheduler with deferred SHM copies. This does not model device or network latency.
#include <array>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

#include "datasystem/common/rdma/native_read_pipeline.h"
#ifdef BW25_RING_PULL
#include "datasystem/common/object_cache/native_row_pipeline.h"
#endif

namespace {
using namespace datasystem;
using namespace datasystem::urma_read;
constexpr size_t STEPS = 128;

void Check(bool ok, const char *reason)
{
    if (!ok) {
        throw std::runtime_error(reason);
    }
}

struct Success {
    bool IsOk() const { return true; }
    bool IsError() const { return false; }
};

struct Sample {
    uint64_t posts = 0;
    uint64_t refills = 0;
    uint64_t wrs = 0;
    uint64_t ns = 0;
    uint64_t pulls = 0;
    uint64_t pulled = 0;
};

void Replay(size_t bytes, size_t batch)
{
    const size_t rows = batch * 64;
    const size_t length = bytes * rows;
    const auto page = sysconf(_SC_PAGESIZE);
    Check(page > 0, "cannot determine system page size");
    const auto pitch = ((length + page - 1) / page) * page;
    auto *src = static_cast<uint8_t *>(mmap(nullptr, pitch * 2, PROT_READ | PROT_WRITE,
                                           MAP_SHARED | MAP_ANONYMOUS, -1, 0));
    Check(src != MAP_FAILED, "SHM allocation failed");
    auto *dst = src + pitch;
    const auto child = fork();
    if (child == 0) {
        for (size_t i = 0; i < length; ++i) {
            src[i] = (i + i / bytes * 7 + (i >> 14)) % 251;
        }
        _exit(0);
    }
    int status = 0;
    Check(child > 0 && waitpid(child, &status, 0) == child && status == 0, "SHM producer failed");
    Check(src[1] == 1 && mprotect(src, pitch, PROT_READ) == 0, "shared source missing or not read-only");

    Plan plan;
    plan.submitters = 4;
    plan.fanout = plan.ports = 2;
    plan.parallelRails = true;
    plan.reapBurst = 4;
    for (size_t i = 0; i < rows; ++i) {
        const size_t remote = (i * 269 + 71) % rows;
        plan.rails[i % 2].push_back({ reinterpret_cast<uintptr_t>(src),
                                      reinterpret_cast<uintptr_t>(src + remote * bytes),
                                      reinterpret_cast<uintptr_t>(dst + i * bytes), static_cast<uint32_t>(bytes) });
    }
    plan.Schedule(4, 64, 16, 1, 0, 0, 2);
    const auto cfg = PipelineConfig::Select(plan, 16);
    Check(cfg.posters == 4, "expected four independent slices");

#ifdef BW25_RING_PULL
    native_rows::ReadLanes readers({ -1, -1, -1, -1 }, false, false);
    auto launch = [&](size_t n, auto work) {
        std::array<std::future<void>, 4> jobs;
        try {
            for (size_t i = 0; i < n; ++i) {
                jobs[i] = readers.Next()->Post([&, i] { work(i, i); });
            }
            for (auto &job : jobs) {
                job.get();
            }
        } catch (...) {
            for (auto &job : jobs) {
                if (job.valid()) {
                    job.wait();
                }
            }
            throw;
        }
    };
#else
    // Run posters serially to isolate queue accounting. Alternate ready SQs to exercise non-FIFO reaping.
    auto launch = [](size_t n, auto work) {
        for (size_t i = 0; i < n; ++i) {
            work(i, i);
        }
    };
#endif
    auto post = [bytes](NativeReadStats &part, size_t, size_t, const Piece *pieces, size_t n, Submitted &s) {
        ++part.posts;
        s.jettyId = (s.laneBase + s.lane) % 4;
        s.firstId = reinterpret_cast<uintptr_t>(pieces);
        s.count = n;
        s.bytes = n * bytes;
        return Success{};
    };
    auto wait = [](NativeReadStats &, size_t, size_t, const Submitted &s, uint64_t &done) {
        const auto *p = reinterpret_cast<const Piece *>(s.firstId);
        for (size_t i = 0; i < s.count; ++i) {
            std::memcpy(reinterpret_cast<void *>(p[i].destination), reinterpret_cast<const void *>(p[i].source),
                        p[i].size);
        }
        done += s.count;
        return Success{};
    };
    auto ready = [](const Submitted &s) { return (s.jettyId & 1) == 0; };
    std::array<Sample, 2> arms{};
    for (size_t step = 0; step < STEPS; ++step) {
        const bool ring = step % 4 == 1 || step % 4 == 2;
#ifdef BW25_RING_PULL
        plan.sqRing = true;
        plan.ringPull = ring ? BW25_RING_PULL : 0;
#else
        plan.sqRing = ring;
#endif
        NativeReadStats stats;
        std::memset(dst, 0, length);
        const auto begin = TraceNowNs();
        RunPipelines<Success>(plan, cfg, stats, launch, post, wait, +ready);
        auto &sample = arms[ring];
        sample.ns += TraceNowNs() - begin;
        Check(stats.wrs == rows && stats.completed == rows && stats.drained, "incomplete WR accounting");
        Check(stats.sqRingBatches == static_cast<uint64_t>(plan.sqRing) &&
                  stats.sqRingPosts == (plan.sqRing ? stats.posts : 0), "ring activation mismatch");
#ifdef BW25_RING_PULL
        constexpr size_t window = 16 * 64;
        constexpr size_t chunk = BW25_RING_PULL * 64;
        const size_t extra = ring && rows / 2 > window ? rows / 2 - window : 0;
        Check(stats.sqRingPullPieces == extra * 2 && stats.sqRingPulls == 2 * ((extra + chunk - 1) / chunk),
              "missing, duplicated or unexpected claim");
        sample.pulls += stats.sqRingPulls;
        sample.pulled += stats.sqRingPullPieces;
#endif
        Check(stats.bytes == length && stats.railBytes[0] == length / 2 && stats.railBytes[1] == length / 2,
              "uneven or incomplete transfer");
        sample.posts += stats.posts;
        sample.wrs += stats.wrs;
        sample.refills += stats.sqRingRefills;
        for (size_t i = 0; i < rows; ++i) {
            const auto *expected = src + ((i * 269 + 71) % rows) * bytes;
            Check(std::memcmp(dst + i * bytes, expected, bytes) == 0, "SHM payload mismatch");
        }
    }
    const auto &base = arms[0];
    const auto &ring = arms[1];
    Check(base.posts == ring.posts && base.wrs == ring.wrs, "unmatched A/B workload");
#ifndef BW25_RING_PULL
    Check(!base.refills, "baseline unexpectedly used ring refill");
#endif
    Check(batch < 64 || ring.refills > 0, "deep ring did not refill");
    Check(munmap(src, pitch * 2) == 0, "SHM unmap failed");
    constexpr auto runs = STEPS / 2;
    std::cout << bytes << ',' << batch << ',' << runs << ',' << base.wrs << ',' << base.posts << ','
              << ring.refills << ',' << base.ns / runs << ',' << ring.ns / runs << ',' << rows * STEPS;
#ifdef BW25_RING_PULL
    std::cout << ',' << BW25_RING_PULL << ',' << ring.pulls << ',' << ring.pulled;
#endif
    std::cout << '\n';
}
}  // namespace

int main()
{
    try {
        std::cout << "bytes,batch,steps_per_arm,wrs_per_arm,posts_per_arm,ring_refills,"
#ifdef BW25_RING_PULL
                     "static_ring_mean_ns,pull_ring_mean_ns,verified_rows,pull_chains,pulls,pulled_pieces\n";
#else
                     "serial_base_mean_ns,serial_ring_mean_ns,verified_rows\n";
#endif
        for (size_t batch : { 16, 64, 256 }) {
            for (size_t bytes : { 584, 656 }) {
                Replay(bytes, batch);
            }
        }
    } catch (const std::exception &e) {
        std::cerr << "Ring replay failed: " << e.what() << '\n';
        return 1;
    }
}
