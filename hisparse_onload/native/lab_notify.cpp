#include <algorithm>
#include <cstdint>
#include <ctime>
#include <sched.h>

extern "C" uint32_t hisparse_lab_load(const uint32_t *addr) {
    return __atomic_load_n(addr, __ATOMIC_ACQUIRE);
}

extern "C" void hisparse_lab_store(uint32_t *addr, uint32_t value) {
    __atomic_store_n(addr, value, __ATOMIC_RELEASE);
}

extern "C" void hisparse_lab_ack(uint32_t *mail, uint32_t seq, uint32_t status) {
    mail[33] = status;
    hisparse_lab_store(mail + 32, seq);
}

extern "C" uint32_t hisparse_lab_wait_backoff(const uint32_t *mail, uint32_t previous,
                                             uint32_t spins, uint32_t park_ns, uint32_t max_park_ns,
                                             uint64_t *stats) {
    timespec pause{0, static_cast<long>(park_ns)};
    uint64_t polls = 0, parks = 0;
    uint32_t left = spins;
    for (;;) {
        const uint32_t seq = __atomic_load_n(mail, __ATOMIC_ACQUIRE);
        ++polls;
        const bool stop = __atomic_load_n(mail + 34, __ATOMIC_ACQUIRE);
        if (seq != previous || stop) {
            stats[0] += polls;
            stats[1] += parks;
            return stop ? 0 : seq;
        }
        if (!left && park_ns) {
            if (!nanosleep(&pause, nullptr) && pause.tv_nsec < max_park_ns)
                pause.tv_nsec = std::min<long>(2 * pause.tv_nsec, max_park_ns);
            ++parks;
            left = spins;
        } else {
            if (left) --left;
#if defined(__aarch64__)
            __asm__ volatile("yield");
#elif defined(__x86_64__) || defined(__i386__)
            __asm__ volatile("pause");
#endif
        }
    }
}

extern "C" uint32_t hisparse_lab_wait(const uint32_t *mail, uint32_t previous,
                                     uint32_t spins, uint32_t park_ns, uint64_t *stats) {
    return hisparse_lab_wait_backoff(mail, previous, spins, park_ns, park_ns, stats);
}

extern "C" int hisparse_lab_credit(const uint32_t *mail, uint32_t seq, uint64_t deadline)
{
    if (!mail || !seq || !deadline) return -1;
    uint64_t nextYield = 0;
    for (unsigned probe = 0;; ++probe) {
        uint32_t credit = __atomic_load_n(mail + 2, __ATOMIC_ACQUIRE);
        if (credit == seq) return 0;
        if (credit != seq-1 || __atomic_load_n(mail + 34, __ATOMIC_ACQUIRE)) return -1;
        if (!(probe & 255u)) {
            timespec t{};
            clock_gettime(CLOCK_MONOTONIC, &t);
            const auto now = uint64_t(t.tv_sec)*1000000000 + t.tv_nsec;
            if (now >= deadline) return -1;
            if (now >= nextYield) {
                if (nextYield) sched_yield();
                nextYield = now + 50000;
            }
        }
#if defined(__aarch64__)
        __asm__ volatile("yield");
#elif defined(__x86_64__) || defined(__i386__)
        __asm__ volatile("pause");
#endif
    }
}
