// SPDX-License-Identifier: MIT
// CPU-only replay. Synthetic long keys and grant metadata, no Worker, device or payload.
#include <cstdio>
#include <thread>
#include "datasystem/common/object_cache/native_row_index.h"
#include "datasystem/common/rdma/native_read_plan.h"

namespace {
using namespace datasystem::native_rows;
#ifdef BW20_LINEAR_BYTES
constexpr uint64_t ROW = BW20_LINEAR_BYTES;
static_assert(ROW == 584 || ROW == 656);
#else
constexpr uint64_t ROW = 584;
#endif
constexpr uint64_t PAGE = ROW * 64;
constexpr uint64_t EXTENT = PAGE * 64;
constexpr int STEPS = 128;
#if defined(BW20_LINEAR_BYTES) && !defined(BW21_DUAL)
const Layout source{ 64, PAGE, { { 0, ROW, ROW } } };
const Layout target{ 1, ROW, { { 0, ROW, ROW } } };
#else
const Layout source{ 64, PAGE, { { 0, ROW, 576 }, { 576, ROW, 8 } } };
const Layout target{ 1, ROW, { { 0, 576, 576 }, { 576, 8, 8 } } };
#endif

struct Remote {
    uint64_t offset;
    std::string peer = "test-worker";
    std::string instance = "test-instance-id";
    const Remote &request_address() const { return *this; }
    const std::string &host() const { return peer; }
    unsigned port() const { return 123; }
    uint64_t seg_va() const { return 1ULL << 32; }
    uint64_t seg_data_offset() const { return offset; }
    std::string_view client_id() const { return {}; }
};

struct Span {
    const Remote &remote;
    uint64_t offset;
    uint64_t length;
    const std::string &instanceId;
};

using Bindings = std::unordered_map<std::string, Remote>;

#ifdef BW20_LINEAR_BYTES
using Index = BindingIndex<Bindings>;
#else
struct Index {};
#endif

std::vector<Span> Resolve(const Plan &plan, const Bindings &bindings, bool reuse, [[maybe_unused]] Index &index)
{
    std::vector<std::string> cold;
    std::vector<const Remote *> grants;
#ifdef BW20_LINEAR_BYTES
    if (!plan.parents.empty()) {
        size_t hits = 0;
        grants = index.Resolve(bindings, plan.parents, hits);
        if (grants.empty()) {
            throw std::runtime_error("missing indexed grant");
        }
        reuse = true;
    } else
#endif
    if (reuse) {
        grants = ResolvePlanBindings(plan.keys, bindings, cold);
    } else {
        for (const auto &key : plan.keys) {
            if (!bindings.count(key)) {
                cold.push_back(key);
            }
        }
    }
    if (!cold.empty()) {
        throw std::runtime_error("missing binding");
    }
    auto last = bindings.end();
    std::vector<Span> spans;
    spans.reserve(plan.ranges.size());
    for (auto &range : plan.ranges) {
        if (range.offset >= EXTENT || range.length > EXTENT - range.offset) {
            throw std::runtime_error("invalid range");
        }
        if (!reuse && (last == bindings.end() || last->first != plan.keys[range.key])) {
            last = bindings.find(plan.keys[range.key]);
        }
        const auto &remote = reuse ? *grants[range.key] : last->second;
        spans.push_back({ remote, range.offset, range.length, remote.instance });
    }
    return spans;
}

void Replay(int64_t requests, int64_t misses, int64_t pages, int64_t active, bool reuse, int fuse)
{
    Index index;
#ifdef BW20_LINEAR_BYTES
    auto domain = std::make_shared<Domain>(PhysicalIndexEnabled());
#else
    auto domain = std::make_shared<Domain>();
#endif
    Tables layers(1);
    Bindings bindings;
    for (int64_t slot = 0; slot < requests; ++slot) {
        auto table = std::make_shared<Table>(domain, source.rows);
        layers.front().emplace(slot, table);
        auto scope = std::make_shared<Scope>(domain);
        for (int64_t p = 0; p < pages; p += 64) {
            auto key = std::to_string(slot * pages + p) + std::string(72, 'p');
            bindings.emplace(key, Remote{ bindings.size() * EXTENT });
            auto grant = std::make_shared<Grant>(scope, key, EXTENT, PAGE);
            for (int i = 0; i < 64; ++i) {
                table->Set(p + i, grant, i * PAGE, UINT64_MAX);
            }
        }
    }
    const RowPolicy policy{ 0, 0, RowTimings{ true } };
    const std::vector<uint64_t> bounds{ requests * misses * ROW };
    std::vector<Row> rows(requests * misses);
#ifdef BW21_PROFILE
    constexpr size_t PHASES = 10;
#else
    constexpr size_t PHASES = 4;
#endif
    std::array<std::array<uint64_t, STEPS>, PHASES> times{};
    uint64_t hash = 0, keys = 0, masks = 0, fused = 0;
    auto feed = [&](uint64_t v) { hash = (hash ^ v) * 1099511628211ULL; };
    for (int step = 0; step < STEPS + 16; ++step) {
        for (int64_t s = 0; s < requests; ++s) {
            for (int64_t i = 0; i < misses; ++i) {
                auto p = (step * 17 + i * 67) % active;
                auto r = (step + s + i * 13 + i / active * 31) % 64;
                rows[s * misses + i] = { s, p * 64 + r, s * misses + i };
            }
        }
        const auto t0 = policy.times.Now();
        auto selected = Select(rows, source.rows, rows.size());
#ifdef BW21_PROFILE
        auto ts = policy.times.Now();
#endif
        auto lease = Lookup(domain, *selected, layers, source, target, bounds, policy);
        if (!lease || !ValidReadPlan(*lease->plan) || lease->plan->size != bounds.front()) {
            throw std::runtime_error("bad row plan");
        }
        const auto t1 = policy.times.Now();
        auto spans = Resolve(*lease->plan, bindings, reuse, index);
        const auto t2 = policy.times.Now();
        datasystem::urma_read::Plan plan;
        const bool selectedFuse = fuse == 1 || (fuse == 2 && datasystem::urma_read::PreferFusedPlan(spans));
        if (!datasystem::urma_read::Build(spans, 1ULL << 30, bounds.front(), UINT32_MAX, 1, 0, plan, 16384, 0,
                                          false, false, selectedFuse) || plan.PieceCount() != rows.size()) {
            throw std::runtime_error("bad transport plan");
        }
        const auto t3 = policy.times.Now();
        for (auto &piece : plan.rails[0]) {
            feed(piece.source);
            feed(piece.destination);
            feed(piece.size);
        }
        for (const auto &span : lease->plan->spans) {
            feed(span[0]);
            feed(span[1]);
            feed(span[2]);
        }
        if (step >= 16) {
            keys += lease->plan->sizes.size();
            masks += lease->plan->maskedJoined;
            fused += plan.fusedChecks != 0;
            times[0][step-16] = t1-t0;
            times[1][step-16] = t2-t1;
            times[2][step-16] = t3-t2;
            times[3][step-16] = t3-t0;
#ifdef BW21_PROFILE
            const auto &x = lease->plan->times;
            times[4][step-16] = ts-t0;
            times[5][step-16] = x.snapshot;
            times[6][step-16] = x.dedup;
            times[7][step-16] = x.build;
            times[8][step-16] = x.sort;
            times[9][step-16] = x.merge;
#endif
        }
    }
    std::printf("%ld,%ld,%ld,%ld,%lu,%lu,%lu,%lu", requests, misses, pages, active, keys, masks, fused, hash);
    for (auto &v : times) {
        std::sort(v.begin(), v.end());
        std::printf(",%lu", v[STEPS/2-1]);
    }
    std::puts("");
}
}  // namespace

int main()
{
    auto enabled = [](const char *k) { return std::getenv(k) && std::string_view(std::getenv(k)) == "1"; };
    const bool reuse = enabled("DS_NATIVE_READ_BOUND_PLAN");
    const auto *mode = std::getenv("DS_NATIVE_READ_FUSED_PLAN");
    const int fuse = mode ? std::stoi(mode) : 0;
    std::thread([] {}).join();
#ifdef BW21_PROFILE
    std::puts("batch,miss,pages,working_pages,total_keys,mask_hits,fused_hits,checksum,index_ns,bind_ns,plan_ns,total_ns,select_ns,snapshot_ns,dedup_ns,build_ns,sort_ns,merge_ns");
    Replay(16, 64, 256, 256, reuse, fuse);
    Replay(256, 32, 64, 64, reuse, fuse);
    Replay(64, 128, 2048, 2048, reuse, fuse);
#else
    std::puts("batch,miss,pages,working_pages,total_keys,mask_hits,fused_hits,checksum,index_ns,bind_ns,plan_ns,total_ns");
#endif
    Replay(4, 64, 128, 128, reuse, fuse);
    Replay(1, 8192, 2048, 2048, reuse, fuse);
    Replay(64, 128, 256, 256, reuse, fuse);
    Replay(80, 64, 128, 128, reuse, fuse);
    Replay(80, 64, 4096, 128, reuse, fuse);
    Replay(80, 64, 4096, 4096, reuse, fuse);
}
