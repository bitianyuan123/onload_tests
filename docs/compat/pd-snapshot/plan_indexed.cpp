// Host-only replay of selection, scoped lookup and plan construction, including destruction.
#include <algorithm>
#include <chrono>
#include <iostream>
#include <string>
#include <thread>
#include "datasystem/common/object_cache/native_row_index.h"

using namespace datasystem::native_rows;
using Clock = std::chrono::steady_clock;

namespace {
uint64_t Ns(Clock::time_point a, Clock::time_point b)
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(b - a).count();
}

void Run(const std::string &layout, const Layout &src, const std::string &pattern, int batch, int misses)
{
    auto domain = std::make_shared<Domain>();
    Tables layers(1);
    const size_t n = batch * misses;
    const std::vector<uint64_t> bounds{ n * 584 };
    const Layout dst{ 1, 584, { { 0, 576, 576 }, { 576, 8, 8 } } };
    for (int slot = 0; slot < batch; ++slot) {
        auto table = std::make_shared<Table>(domain, 64);
        layers[0].emplace(slot, table);
        auto scope = std::make_shared<Scope>(domain);
        for (int k = 0; k < 2; ++k) {
            auto key = std::to_string(slot * 2 + k) + std::string(63, 'P');
            auto grant = std::make_shared<Grant>(scope, key, src.bytes * 64, src.bytes);
            for (int i = 0; i < 64; ++i) {
                table->Set(k * 64 + i, grant, i * src.bytes, UINT64_MAX);
            }
        }
    }
    std::array<std::vector<uint64_t>, 4> times;
    std::vector<Row> rows(n);
    uint64_t checksum = 0;
    for (int step = 0; step < 544; ++step) {
        for (int s = 0; s < batch; ++s) {
            for (int i = 0; i < misses; ++i) {
                const int j = pattern == "hot" ? i % 8 : i;
                const int scattered = ((step * 17 + j * 67) % 128) * 64 + (step + s + j * 13) % 64;
                const int source = pattern == "contiguous" ? (step % 128) * 64 + i : scattered;
                rows[s * misses + i] = { s, source, s * misses + i };
            }
        }
        auto a = Clock::now();
        auto selection = Select(rows, 64, n);
        auto b = Clock::now();
        auto index = Lookup(domain, *selection, layers, src, dst, bounds);
        auto c = Clock::now();
        if (!index || index->plan->copied != n * 584 || index->plan->spans.size() != n * 2
            || index->plan->size != (pattern == "hot" ? batch * std::min(misses, 8) * 584U : n * 584)) {
            throw std::runtime_error("incorrect plan");
        }
        checksum += index->plan->size + index->plan->ranges.size();
        selection.reset();
        index.reset();
        auto d = Clock::now();
        if (step >= 32) {
            times[0].push_back(Ns(a, b));
            times[1].push_back(Ns(b, c));
            times[2].push_back(Ns(c, d));
            times[3].push_back(Ns(a, d));
        }
    }
    std::cout << layout << ',' << pattern << ',' << batch << 'x' << misses << ',' << checksum;
    for (auto &series : times) {
        std::sort(series.begin(), series.end());
        std::cout << ',' << series[255] << ',' << series[506];
    }
    std::cout << '\n';
}
}  // namespace

int main(int argc, char **argv)
{
    std::thread([] {}).join();  // Also exercise real shared_ptr atomics on glibc.
    const int rounds = argc == 2 ? std::stoi(argv[1]) : 1;
    if (rounds < 1 || rounds > 100) {
        return 2;
    }
    std::cout << "layout,pattern,shape,checksum,select50,select99,lookup50,lookup99,release50,release99,total50,total99\n";
    for (int k = 0; k < rounds; ++k) {
        for (const auto &pattern : { "scatter", "contiguous", "hot" }) {
            for (int m : { 1, 8, 64 }) {
                Run("c4", { 64, 37440, { { 0, 576, 576 }, { 36864, 8, 8 } } }, pattern, m == 1 ? 1 : 4, m);
                Run("interleaved", { 64, 37376, { { 0, 584, 576 }, { 576, 584, 8 } } }, pattern, m == 1 ? 1 : 4, m);
            }
        }
    }
}
