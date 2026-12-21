#include "lab_issuer_io.h"
#include "spans.h"

#include <atomic>
#include <cerrno>
#include <ctime>
#include <new>

namespace {
constexpr uint32_t pages = 64, pitch = 37440;
enum Counter { Bytes = 7, Metadata = 16, TransferNs, LookupNs, Total };
using Read = int (*)(const void *, const uint32_t *, uint32_t, uint64_t, uint64_t *);

struct IO {
    const void *const *leases;
    void *dst;
    uint32_t capacity;
    const void *table;
    Read submit;
    uint64_t stats[Total]{};
    int error = 0;
    std::atomic<uint32_t> completed{0};
};

uint64_t now() {
    timespec ts{};
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return uint64_t(ts.tv_sec)*1000000000 + ts.tv_nsec;
}
}

extern "C" void *hisparse_lab_io_create(const void *const *leases, void *dst, uint32_t capacity,
                                        const void *table, Read submit) {
    if (!dst || !capacity || bool(leases) == bool(table) || bool(submit) != bool(table)) return nullptr;
    return new (std::nothrow) IO{leases, dst, capacity, table, submit};
}

extern "C" int hisparse_lab_io_read(void *io, const uint32_t *ranges, uint32_t count, uint32_t bytes) {
    auto *p = static_cast<IO *>(io);
    if (!p) return -EINVAL;
    if (p->error) return p->error;
    const auto start = now();
    if (!ranges || !count || count > 1024 || !bytes || bytes > p->capacity || bytes > 512*584 ||
        bytes % 584) return p->error = -EINVAL;
    uint64_t selected = 0;
    uint32_t next = 0;
    for (uint32_t i = 0; i < count; ++i) {
        const auto *r = ranges + 4*i;
        if (r[0] >= pages || !r[3] || r[1] > pitch || r[3] > pitch - r[1] ||
            r[2] != next || r[3] > bytes - next) return p->error = -ERANGE;
        next += r[3];
        selected |= uint64_t{1} << r[0];
    }
    if (next != bytes) return p->error = -EINVAL;
    p->stats[Metadata] = __builtin_popcountll(selected);
    const auto validated = now();
    if (p->submit) {
        p->error = p->submit(p->table, ranges, count, selected, p->stats);
        if (p->error) return p->error;
        if (p->stats[Bytes] != bytes) return p->error = EPROTO;
    } else {
        const auto size = hisparse_pack_pages(p->leases, pages, pitch, p->dst, bytes, ranges, count);
        if (size != static_cast<int>(bytes)) return p->error = -EINVAL;
        p->stats[Bytes] = bytes;
    }
    p->stats[LookupNs] = validated - start;
    p->stats[TransferNs] = now() - start;
    p->completed.store(p->completed.load(std::memory_order_relaxed) + 1, std::memory_order_release);
    return 0;
}

extern "C" uint32_t hisparse_lab_io_completed(void *io) {
    return io ? static_cast<IO *>(io)->completed.load(std::memory_order_acquire) : 0;
}

// Snapshot only after the request's ACK, before posting another request, or after join.
extern "C" int hisparse_lab_io_snapshot(void *io, uint64_t *stats, uint32_t *sequence) {
    auto *p = static_cast<IO *>(io);
    if (!p || !stats || !sequence) return -EINVAL;
    *sequence = p->completed.load(std::memory_order_acquire);
    for (int i = 0; i < Total; ++i) stats[i] = p->stats[i];
    return p->error;
}

extern "C" void hisparse_lab_io_destroy(void *io) {
    delete static_cast<IO *>(io);
}
