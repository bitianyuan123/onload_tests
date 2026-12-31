// CPU-only diagnostic for the production poller sleep policy. No queue, CQE or URMA traffic.
#include <chrono>
#include <iostream>
#include <stdexcept>
#include <sys/resource.h>
#include "datasystem/common/rdma/native_poll.h"

using datasystem::urma_read::PollControl;
using Clock = std::chrono::steady_clock;

static void Check(bool pass)
{
    if (!pass) {
        throw std::runtime_error("unexpected poll control state");
    }
}

static void Sample(uint32_t idleUs, bool idle)
{
    PollControl poll;
    poll.config.spin = 2;
    poll.config.idleUs = idleUs;
    poll.config.stats = 1;
    const timespec delay{ 0, 1000 };
    struct rusage before{}, after{};
    Check(getrusage(RUSAGE_THREAD, &before) == 0);
    const auto start = Clock::now();
    const auto end = start + std::chrono::milliseconds(120);
    do {
        poll.Rest(delay, idle);
    } while (Clock::now() < end);
    const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
    Check(getrusage(RUSAGE_THREAD, &after) == 0);
    const auto &s = poll.stats;
    Check(s.futexWaits == s.rests && s.rests && s.idleRests == (idle ? s.rests : 0));
    auto usec = [](const timeval &tv) { return tv.tv_sec * 1000000L + tv.tv_usec; };
    const auto cpu = usec(after.ru_utime) + usec(after.ru_stime) - usec(before.ru_utime) - usec(before.ru_stime);
    std::cout << idle << ',' << idleUs << ',' << elapsed << ',' << cpu << ',' << s.futexWaits << ','
              << s.futexTimeouts << ',' << s.idleTimeouts << ',' << after.ru_nvcsw - before.ru_nvcsw << '\n';
}

int main()
{
    PollControl poll;
    setenv("DS_URMA_POLL_SPIN", "2", 1);
    setenv("DS_URMA_POLL_IDLE_US", "1001", 1);
    Check(!poll.config.Configure(false, false, 0, 1));
    setenv("DS_URMA_POLL_IDLE_US", "256", 1);
    Check(poll.config.Configure(false, false, 0, 1) && poll.config.idleUs == 256);
    Check(!poll.config.Configure(false, true, 0, 1));
    setenv("DS_URMA_POLL_SPIN", "0", 1);
    Check(!poll.config.Configure(false, false, 0, 1));
    std::cout << "idle,idle_us,wall_ns,thread_cpu_us,futex_waits,timeouts,idle_timeouts,voluntary_switches\n";
    for (bool idle : { false, true }) {
        for (uint32_t us : { 0, 256, 256, 0 }) {
            Sample(us, idle);
        }
    }
}
