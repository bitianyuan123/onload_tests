// Real DS planning, physical lookup, WR construction and scheduling. SHM stores one identity per row.
#include <algorithm>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <sys/mman.h>
#include <sys/resource.h>
#include <time.h>
#include "datasystem/common/object_cache/native_row_index.h"
#include "datasystem/common/rdma/native_read_pipeline.h"
#include "datasystem/common/rdma/native_read_wr.h"

namespace {
using namespace datasystem;
using namespace datasystem::urma_read;
namespace nr = datasystem::native_rows;
constexpr uint64_t Width = 656, Extent = 4096, Rows = 64, Base = 0x100000000, Target = 0x100000;
void Check(bool ok, const char *why)
{
    if (!ok) throw std::runtime_error(why);
}

struct Peer {
    uint64_t offset;
    std::string instance = "issuer";
    uint64_t seg_va() const { return Base; }
    uint64_t seg_data_offset() const { return offset; }
    const Peer &request_address() const { return *this; }
    std::string_view host() const { return "shm"; }
    int port() const { return 1; }
    std::string_view client_id() const { return {}; }
};

struct Span {
    const Peer &remote;
    uint64_t offset, length;
    const std::string &instanceId;
};

struct Success {
    bool IsOk() const { return true; }
    bool IsError() const { return false; }
};
struct TestSegment {};
struct TestSge {
    uint64_t addr;
    uint32_t len;
    TestSegment *tseg;
};
struct TestWr {
    struct {
        struct {
            unsigned complete_enable;
        } bs;
    } flag;
    struct {
        struct {
            TestSge *sge;
            unsigned num_sge;
        } src, dst;
    } rw;
    uint64_t user_ctx;
    int opcode;
    TestWr *next;
};
using TestDescriptors = ReadDescriptors<TestWr, TestSge, MAX_CHAIN>;

uint64_t Cpu()
{
    timespec t{};
    Check(!clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t), "thread clock");
    return t.tv_sec * 1000000000ULL + t.tv_nsec;
}

struct SharedRows {
    const uint64_t size;
    uint32_t *tags;
    explicit SharedRows(size_t rows) : size(rows * sizeof(uint32_t))
    {
        tags = static_cast<uint32_t *>(mmap(nullptr, size, PROT_READ | PROT_WRITE,
                                            MAP_SHARED | MAP_ANONYMOUS, -1, 0));
        Check(tags != MAP_FAILED, "mmap");
    }
    ~SharedRows() { munmap(tags, size); }
    SharedRows(const SharedRows &) = delete;
};

struct Replay {
    const size_t batch, context, chunk;
    SharedRows source, dest;
    std::shared_ptr<nr::Domain> domain;
    std::shared_ptr<nr::Table> table;
    nr::Tables layers;
    std::vector<std::shared_ptr<nr::Scope>> owners;
    std::unordered_map<std::string, Peer> bindings;
    nr::BindingIndex<decltype(bindings)> index;
    const nr::Layout linear{Rows, Rows * Width, {{0, Width, Width}}};
    const std::vector<uint64_t> bounds;
    TestDescriptors descriptors;
    TestSegment segment;
    std::vector<uint32_t> pending;

    Replay(size_t b, size_t ctx, size_t n, bool shared)
        : batch(b), context(ctx), chunk(n), source(b * ctx), dest(n),
          domain(std::make_shared<nr::Domain>(true, nullptr, true, true, shared, true, true)),
          table(std::make_shared<nr::Table>(domain, Rows)), layers{{{0, table}}},
          bounds{(b + 1) * Rows * Width}, pending(n)
    {
        for (size_t i = 0; i < batch * context; ++i) source.tags[i] = i + 1;
        Check(!mprotect(source.tags, source.size, PROT_READ), "freeze source");
        for (size_t r = 0; r < batch; ++r) {
            owners.push_back(std::make_shared<nr::Scope>(domain));
            for (size_t off = 0; off < context; off += Extent) {
                auto name = "extent/" + std::string(64, 'e') + "/" + std::to_string(r * context + off);
                auto g = std::make_shared<nr::Grant>(owners.back(), name, Extent * Width, Rows * Width);
                bindings.emplace(name, Peer{(r * context + off) * Width});
                for (size_t j = 0; j < Extent / Rows; ++j) {
                    table->Set(1 + r * (context / Rows + 2) + off / Rows + j, g, j * Rows * Width, UINT64_MAX);
                }
            }
        }
    }

    void Run(size_t step, size_t start)
    {
        nr::PairSnapshot pairs{chunk, std::make_unique<int32_t[]>(chunk * 2)};
        std::vector<uint32_t> expected(chunk);
        for (size_t k = 0; k < chunk; ++k) {
            const auto r = (start + k) / Rows, i = (start + k) % Rows;
            auto page = (13 + step * 17 + r * 31 + i * 67) % (context / Rows);
            auto pos = page * Rows + (13 + step + r + i * 13) % Rows;
            pairs.data[2 * k] = Rows + r * (context + 128) + pos;
            pairs.data[2 * k + 1] = Rows + start + k;
            expected[k] = r * context + pos + 1;
        }
        nr::RowPolicy policy;
        policy.times.enabled = true;
        auto now = [&] { return policy.times.Now(); };
        memset(dest.tags, 0, dest.size);
        rusage a{}, b{};
        getrusage(RUSAGE_THREAD, &a);
        auto cpu = Cpu();
        auto t0 = now();
        auto sel = nr::SelectRows(pairs, Rows, (batch + 1) * Rows, true);
        auto t1 = now();
        Check(sel && sel->items.size() == chunk, "selection");
        auto batchPlan = nr::Lookup(domain, *sel, layers, linear, linear, bounds, policy);
        auto t2 = now();
        Check(batchPlan && batchPlan->plan && batchPlan->count == chunk, "snapshot");
        auto &p = *batchPlan->plan;
        Check(nr::ValidReadPlan(p, UINT8_MAX) && p.size == chunk * Width && p.spans.size() == chunk, "plan");
        auto t3 = now();
        size_t hits = 0, identities = 0;
        auto refs = index.Resolve(bindings, p.parents, hits, &identities);
        Check(refs.size() == p.KeyCount(), "binding");
        auto t4 = now();
        std::vector<Span> spans;
        ReadVectorCache<Span> spanCache(&spans);
        spans.reserve(p.ranges.size());
        for (const auto &piece : p.ranges) {
            const auto &ref = *refs.at(piece.key);
            spans.push_back({ref, piece.offset, piece.length, ref.instance});
        }
        Plan plan;
        ReadVectorCache<Piece, MAX_PACKED_RAILS> railCache(plan.rails.data());
        Check(Build(spans, Target, p.size, UINT32_MAX, 1, 0, plan, 0, 1, false, true, true), "route");
        plan.submitters = 4;
        plan.sqRing = true;
        plan.reapBurst = 4;
        plan.Schedule(4, 64, 16, 1, 0, 0, 0);
        auto cfg = PipelineConfig::Select(plan, 16);
        auto t5 = now();
        auto launch = [](size_t n, auto work) {
            for (size_t i = 0; i < n; ++i) work(i, i);
        };
        auto post = [&](NativeReadStats &part, size_t, size_t, const Piece *pieces, size_t n, Submitted &s) {
            ++part.posts;
            s.jettyId = (s.laneBase + s.lane) % 4;
            s.firstId = (pieces->destination - Target) / Width;
            s.count = n;
            s.bytes = n * Width;
            descriptors.PrepareFixed(n, false, false, 1);
            for (size_t i = 0; i < n; ++i) {
                descriptors.Bind(i, pieces[i], &segment, &segment, false);
                auto &wr = descriptors.wrs[i];
                wr.user_ctx = s.firstId + i;
                auto &src = *wr.rw.src.sge, &dst = *wr.rw.dst.sge;
                Check(src.addr >= Base && src.addr - Base < batch * context * Width && !((src.addr - Base) % Width)
                      && dst.addr == Target + Width * wr.user_ctx && wr.user_ctx < chunk
                      && src.len == Width && dst.len == Width && wr.flag.bs.complete_enable, "descriptor");
                pending[wr.user_ctx] = (src.addr - Base) / Width;
            }
            return Success{};
        };
        auto wait = [&](NativeReadStats &, size_t, size_t, const Submitted &s, uint64_t &done) {
            for (size_t k = s.firstId; k < s.firstId + s.count; ++k) {
                Check(!dest.tags[k], "duplicate completion");
                dest.tags[k] = source.tags[pending[k]];
            }
            done += s.count;
            return Success{};
        };
        NativeReadStats stats;
        RunPipelines<Success>(plan, cfg, stats, launch, post, wait,
                              +[](const Submitted &s) { return (s.jettyId & 1) == 0; });
        auto t6 = now();
        Check(stats.wrs == chunk && stats.completed == chunk && stats.drained, "completion accounting");
        batchPlan->Release();
        auto t7 = now();
        cpu = Cpu() - cpu;
        getrusage(RUSAGE_THREAD, &b);
        for (size_t k = 0; k < chunk; ++k) {
            auto [src, dst, len] = p.spans[k];
            Check(src >= 0 && static_cast<uint64_t>(src) < p.size && !(src % Width) && len == Width &&
                  static_cast<uint64_t>(dst) == (Rows + start + k) * Width &&
                  dest.tags[src / Width] == expected[k], "wrong request, row or offset");
        }
        auto &t = p.times;
        std::cout << step << ',' << start << ',' << refs.size() << ',' << hits << ',' << identities << ','
                  << stats.posts << ',' << stats.wrs << ',' << cpu << ',' << t7 - t0 << ',' << t1 - t0
                  << ',' << t2 - t1 << ',' << t.snapshot << ',' << t.lockWait << ',' << t.dedup << ','
                  << t.build << ',' << t.sort << ',' << t.merge << ',' << t3 - t2 << ',' << t4 - t3
                  << ',' << t5 - t4 << ',' << t6 - t5 << ',' << t7 - t6 << ','
                  << b.ru_minflt - a.ru_minflt << ',' << b.ru_nvcsw - a.ru_nvcsw << ','
                  << b.ru_nivcsw - a.ru_nivcsw << ',' << plan.fusedChecks << '\n';
    }
};
} // namespace

int main(int argc, char **argv)
{
    Check(argc == 6, "batch context chunk steps shared");
    size_t b = std::stoul(argv[1]), ctx = std::stoul(argv[2]), n = std::stoul(argv[3]), steps = std::stoul(argv[4]);
    Check(b && b <= 256 && ctx >= Extent && ctx <= 131072 && !(ctx % Extent) &&
          n && n <= 8192 && !(b * Rows % n) && steps && steps <= 4096, "shape");
    Replay test(b, ctx, n, std::stoul(argv[5]) != 0);
    std::cout << "step,start,parents,hits,identities,posts,wrs,cpu,wall,select,lookup,snapshot,lock,dedup,"
                 "build,sort,merge,validate,bind,route,issue_and_tags,release,minflt,voluntary,preempted,grant_checks\n";
    for (size_t i = 0; i < steps; ++i) {
        for (size_t j = 0; j < b * Rows; j += n) test.Run(i, j);
    }
    test.table->Clear();
    for (auto &o : test.owners) Check(o->Close(), "pinned scope");
}
