#include "lab_issuer_io.h"
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <ctime>
#include <new>
#include <pthread.h>
#include <sched.h>
#include <sys/syscall.h>
#include <unistd.h>

extern "C" uint32_t hisparse_lab_wait_backoff(const uint32_t *, uint32_t, uint32_t, uint32_t,
                                             uint32_t, uint64_t *);
extern "C" void hisparse_lab_ack(uint32_t *, uint32_t, uint32_t);
extern "C" int hisparse_lab_credit(const uint32_t *, uint32_t, uint64_t);

namespace {
constexpr unsigned pitch = 37440, scale = 36864;
constexpr uint32_t bypass = UINT32_MAX;

uint64_t clockNs(clockid_t id = CLOCK_MONOTONIC)
{
    timespec t{};
    clock_gettime(id, &t);
    return uint64_t(t.tv_sec) * 1000000000 + t.tv_nsec;
}

struct Plan {
    uint64_t rows[64], occupied[64], destinations[8];
    uint16_t target[4096], order[64];
    uint32_t cacheSlot[512], ranges[1024][4];
    unsigned pages, count, bytes;

    bool build(const uint32_t *tickets, unsigned n, unsigned capacity, uint32_t *scatter)
    {
        if (!n || n > 512 || !capacity || capacity >= 4096 || capacity % 64) return false;
        std::memset(rows, 0, sizeof(rows));
        std::memset(occupied, 0, sizeof(occupied));
        std::memset(destinations, 0, sizeof(destinations));
        pages = count = bytes = 0;
        unsigned admitted = 0;
        for (unsigned i = 0; i < n; ++i) {
            unsigned word = tickets[2*i], slot = tickets[2*i+1];
            unsigned row = word >> 16, dst = word & 65535, page = row / 64;
            if (row >= 4096 || dst >= 512) return false;
            uint64_t bit = uint64_t(1) << (row % 64), destBit = uint64_t(1) << (dst % 64);
            if ((rows[page] & bit) || (destinations[dst/64] & destBit)) return false;
            if (!rows[page]) order[pages++] = page;
            rows[page] |= bit;
            destinations[dst/64] |= destBit;
            if (slot != bypass) {
                uint64_t slotBit = uint64_t(1) << (slot % 64);
                if (slot >= capacity || (occupied[slot/64] & slotBit)) return false;
                occupied[slot/64] |= slotBit;
                ++admitted;
            }
            target[row] = dst;
            cacheSlot[dst] = slot;
        }
        if (admitted != std::min(n, capacity)) return false;
        for (unsigned p = 0; p < pages; ++p) {
            unsigned page = order[p];
            for (unsigned size : {576u, 8u}) {
                unsigned plane = size == 8 ? scale : 0;
                for (uint64_t bits = rows[page]; bits; bits &= bits-1) {
                    unsigned r = __builtin_ctzll(bits);
                    unsigned src = plane + r*size, dst = target[64*page+r];
                    if (count && ranges[count-1][0] == page && ranges[count-1][1] + ranges[count-1][3] == src) {
                        ranges[count-1][3] += size;
                    } else {
                        auto &range = ranges[count++];
                        range[0] = page; range[1] = src; range[2] = bytes; range[3] = size;
                    }
                    *scatter++ = bytes;
                    *scatter++ = dst/64*pitch + plane + dst%64*size;
                    *scatter++ = size;
                    bytes += size;
                }
            }
        }
        return bytes == 584*n;
    }

    void refill(const uint8_t *src, uint8_t *dst, unsigned n, const uint32_t *scatter) const
    {
        for (unsigned i = 0; i < 2*n; ++i, scatter += 3) {
            const unsigned size = scatter[2], pos = scatter[1], plane = size == 8 ? scale : 0;
            const unsigned slot = cacheSlot[pos/pitch*64 + (pos%pitch-plane)/size];
            if (slot != bypass)
                std::memcpy(dst + slot/64*pitch + plane + slot%64*size, src + scatter[0], size);
        }
    }
};

struct Config {
    void *io;
    uint32_t *mail;
    uint8_t *slab;
    uint64_t scratch, capacity, timeout;
    uint32_t spins, park, early;
    int32_t cpu;
};

struct Batch {
    uint64_t seq, rows, begin, planned, visible, credit, end, cpu, pages, ranges;
};

struct Issuer {
    Config cfg;
    uint32_t maxPark;
    pthread_t thread;
    std::atomic<long> tid{0};
    uint64_t polling[2]{}, threadNs = 0;
    alignas(128) Batch last{};
    Plan plan;
    int failure = 0;

    int run(uint32_t seq, uint32_t previous)
    {
        auto *m = cfg.mail;
        auto &b = last;
        const uint64_t startCpu = clockNs(CLOCK_THREAD_CPUTIME_ID);
        b.begin = clockNs();
        b.seq = seq;
        b.rows = m[1];
        if (seq != previous + 1 || seq > INT32_MAX || b.rows > 512 ||
            !plan.build(m + 64, b.rows, cfg.capacity, m + 1088)) return -1;
        b.pages = plan.pages;
        b.ranges = plan.count;
        b.planned = clockNs();
        int rc = hisparse_lab_io_read(cfg.io, &plan.ranges[0][0], plan.count, plan.bytes);
        b.visible = clockNs();
        if (rc) return rc > 0 ? 1 : -2;
        if (cfg.early && hisparse_lab_credit(m, seq, b.begin + cfg.timeout)) return -3;
        b.credit = cfg.early ? clockNs() : b.visible;
        plan.refill(cfg.slab, cfg.slab + cfg.scratch, b.rows, m + 1088);
        b.end = clockNs();
        b.cpu = clockNs(CLOCK_THREAD_CPUTIME_ID) - startCpu;
        return 0;
    }

    static void *loop(void *ptr)
    {
        auto &self = *static_cast<Issuer *>(ptr);
        const auto &cfg = self.cfg;
        const auto start = clockNs(CLOCK_THREAD_CPUTIME_ID);
        pthread_setname_np(pthread_self(), "c4-read");
        self.tid.store(syscall(SYS_gettid), std::memory_order_release);
        uint32_t prev = 0;
        while (auto seq = hisparse_lab_wait_backoff(cfg.mail, prev, cfg.spins, cfg.park,
                                                    self.maxPark, self.polling)) {
            self.failure = self.run(seq, prev);
            hisparse_lab_ack(cfg.mail, seq, self.failure != 0);
            if (self.failure) break;
            prev = seq;
        }
        self.threadNs = clockNs(CLOCK_THREAD_CPUTIME_ID) - start;
        return nullptr;
    }
};
}

extern "C" int hisparse_lab_issuer_start_backoff(const Config *cfg, void **out, uint64_t *tid,
                                                  uint32_t maxPark)
{
    if (!cfg || !out || *out || !tid || !cfg->io || !cfg->mail || !cfg->slab ||
        reinterpret_cast<uintptr_t>(cfg->mail) % 128 || cfg->scratch < 512*584 ||
        cfg->scratch % 8 || !cfg->capacity || cfg->capacity % 64 || cfg->capacity >= 4096 ||
        cfg->early > 1 || maxPark < cfg->park || maxPark > 10000000 || (!cfg->park && maxPark) ||
        maxPark >= cfg->timeout || cfg->timeout > 5000000000ull ||
        cfg->cpu < -1 || cfg->cpu >= CPU_SETSIZE || cfg->mail[0] || cfg->mail[2] || cfg->mail[32] ||
        cfg->mail[34]) return EINVAL;
    auto *x = new(std::nothrow) Issuer;
    if (!x) return ENOMEM;
    x->cfg = *cfg;
    x->maxPark = maxPark;
    pthread_attr_t attr;
    int rc = pthread_attr_init(&attr);
    if (!rc) {
        if (cfg->cpu >= 0) {
            cpu_set_t cpus;
            CPU_ZERO(&cpus);
            CPU_SET(cfg->cpu, &cpus);
            rc = pthread_attr_setaffinity_np(&attr, sizeof(cpus), &cpus);
        }
        if (!rc) rc = pthread_create(&x->thread, &attr, Issuer::loop, x);
        pthread_attr_destroy(&attr);
    }
    if (rc) { delete x; return rc; }
    while (!(*tid = x->tid.load(std::memory_order_acquire))) sched_yield();
    *out = x;
    return 0;
}

extern "C" int hisparse_lab_issuer_start(const Config *cfg, void **out, uint64_t *tid)
{
    return hisparse_lab_issuer_start_backoff(cfg, out, tid, cfg ? cfg->park : 0);
}

// The caller holds the stream between replays. The ACK publishes exactly one immutable batch.
extern "C" int hisparse_lab_issuer_result(void *ptr, uint32_t previous, Batch *out)
{
    if (!ptr || !out) return -1;
    auto &x = *static_cast<Issuer *>(ptr);
    auto seq = __atomic_load_n(x.cfg.mail+32, __ATOMIC_ACQUIRE);
    if (seq == previous) return 0;
    if (seq != previous+1 || x.failure || x.last.seq != seq) return -1;
    *out = x.last;
    return 1;
}

extern "C" int hisparse_lab_issuer_stop(void *ptr, uint64_t *stats)
{
    if (!ptr || !stats) return EINVAL;
    auto *x = static_cast<Issuer *>(ptr);
    __atomic_store_n(x->cfg.mail+34, 1u, __ATOMIC_RELEASE);
    timespec until{};
    clock_gettime(CLOCK_REALTIME, &until);
    until.tv_sec += 10;
    int rc = pthread_timedjoin_np(x->thread, nullptr, &until);
    if (rc) return rc;
    stats[0] = x->polling[0];
    stats[1] = x->polling[1];
    stats[2] = x->threadNs;
    stats[3] = x->last.seq;
    stats[4] = x->failure > 0;
    stats[5] = std::abs(x->failure);
    delete x;
    return 0;
}
