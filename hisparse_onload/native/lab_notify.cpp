#include <cstdint>
#include <ctime>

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

extern "C" uint32_t hisparse_lab_wait(const uint32_t *mail, uint32_t previous,
                                     uint32_t spins, uint32_t park_ns, uint64_t *stats) {
    const timespec pause{0, static_cast<long>(park_ns)};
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
            nanosleep(&pause, nullptr);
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
