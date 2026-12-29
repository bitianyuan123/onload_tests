// SPDX-License-Identifier: MIT
// CPU-only. Uses public URMA descriptor layouts. No queue, DMA, polling or URMA library.
#include <ub/umdk/urma/urma_types.h>
#include "datasystem/common/rdma/native_read_wr.h"
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <stdexcept>
#include <vector>

namespace {
using Chain = datasystem::urma_read::ReadDescriptors<urma_jfs_wr_t, urma_sge_t, 128>;

struct Row {
    uint64_t source;
    uint64_t destination;
    uint32_t size;
    uint32_t scaleDelta;
};

void Require(bool ok)
{
    if (!ok) {
        throw std::runtime_error("invalid READ template replay");
    }
}

struct Case {
    const char *name;
    size_t limit;
    uint32_t width;
    bool planes;
    std::vector<size_t> counts;
};

std::vector<size_t> Sizes(size_t limit, size_t requests, size_t misses)
{
    std::vector<size_t> counts;
    // One of four issuers. All requests are combined before the SQ assignment.
    for (size_t step = 0; step < 128; ++step) {
        const size_t rows = requests * misses + ((step * 73 + 17) % (requests * misses / 2 + 1));
        const size_t width = std::min(limit, rows / 4);
        const size_t chains = (rows + width - 1) / width;
        // Sample the last rank, which receives the residual chain.
        counts.insert(counts.end(), chains / 4 - 1, width);
        counts.push_back(rows - width * (chains - 1));
    }
    return counts;
}

struct Result {
    uint64_t wrs = 0;
    uint64_t hits = 0;
    uint64_t checksum = 0;
};

template <bool Verify>
Result Run(const Case &c, size_t repetitions)
{
    Chain chain;
    urma_target_seg_t sources[2]{};
    urma_target_seg_t window{};
    urma_target_jetty_t target{};
    Result ret;
    std::array<Row, 128> rows;
    for (size_t i = 0; i < rows.size(); ++i) {
        rows[i] = Row{ 0x10000 + ((i * 97) % 128) * c.width, 0x20000 + i * c.width, c.width,
                       c.planes ? 100000U : 0U };
    }
    for (size_t r = 0; r < repetitions; ++r) {
        for (const auto count : c.counts) {
            ret.hits += chain.PrepareFixed(count, c.planes, 0, URMA_OPC_READ);
            const auto first = ret.wrs;
            auto *source = &sources[first & 1];
            for (size_t i = 0; i < count; ++i) {
                chain.Bind(i, rows[i], source, &window, c.planes);
            }
            for (size_t i = 0; i < count; ++i) {
                chain.wrs[i].tjetty = &target;
                chain.wrs[i].user_ctx = first + i;
            }
            // The provider is intentionally excluded. Require all descriptor writes to be visible.
            asm volatile("" : : "r"(chain.wrs.data()) : "memory");
            if constexpr (Verify) {
                auto *wr = chain.wrs.data();
                for (size_t i = 0; i < count; ++i, wr = wr->next) {
                    Require(wr == &chain.wrs[i] && wr->opcode == URMA_OPC_READ && wr->flag.bs.complete_enable
                            && wr->user_ctx == first + i && wr->tjetty == &target);
                    const auto &src = wr->rw.src;
                    const auto &dst = wr->rw.dst;
                    Require(src.num_sge == 1 && src.sge->addr == rows[i].source && src.sge->len == c.width
                            && src.sge->tseg == source && dst.num_sge == (c.planes ? 2U : 1U)
                            && dst.sge->addr == rows[i].destination && dst.sge->tseg == &window
                            && dst.sge->len == (c.planes ? 576 : c.width));
                    if (c.planes) {
                        Require(dst.sge[1].addr == rows[i].destination + rows[i].scaleDelta && dst.sge[1].len == 8
                                && dst.sge[1].tseg == &window);
                    }
                }
                Require(!wr);
            }
            ret.checksum += chain.wrs[count - 1].user_ctx + chain.wrs[0].rw.src.sge->addr;
            ret.wrs += count;
        }
    }
    return ret;
}

void Bench(const Case &c)
{
    constexpr size_t repeats = 32;
    constexpr size_t samples = 21;
    const auto oracle = Run<true>(c, repeats);
    std::vector<double> timing;
    for (size_t i = 0; i < samples; ++i) {
        const auto start = std::chrono::steady_clock::now();
        const auto out = Run<false>(c, repeats);
        const auto end = std::chrono::steady_clock::now();
        Require(out.hits == oracle.hits && out.wrs == oracle.wrs && out.checksum == oracle.checksum);
        timing.push_back(std::chrono::duration<double, std::nano>(end - start).count() / out.wrs);
    }
    std::sort(timing.begin(), timing.end());
    std::printf("%s,%zu,%u,%u,%zu,%zu,%zu,%zu,%zu,%.3f,%.3f\n", c.name, c.limit, c.width, c.planes,
                c.counts.size() * repeats, oracle.wrs, oracle.hits, oracle.checksum, samples,
                timing[samples / 2], timing[samples * 9 / 10]);
}
}  // namespace

int main()
{
    std::puts("shape,chain,width,planes,posts,wrs,template_hits,checksum,samples,p50_ns_per_wr,p90_ns_per_wr");
    for (size_t limit : { 64, 128 }) {
        for (bool planes : { false, true }) {
            const auto width = planes ? 584U : 656U;
            Bench({ "full", limit, width, planes, std::vector<size_t>(128, limit) });
            Bench({ "small", limit, width, planes, Sizes(limit, 1, 64) });
            Bench({ "medium", limit, width, planes, Sizes(limit, 4, 64) });
            Bench({ "large", limit, width, planes, Sizes(limit, 64, 128) });
        }
    }
}
