// SealWriters scheduling only. The SHM records and sleeps do not simulate store durability or transport.
#include <cstring>
#include <iostream>
#include <numeric>
#include <sys/mman.h>
#include "datasystem/common/object_cache/native_seal_batch.h"

namespace {
using datasystem::native_rows::SealWriters;
constexpr size_t pages = 32, bytes = 64 * 656, groups = 64;
enum class Delay { None, Uniform, LateData };
enum class Fault { None, FailedData, Existing, FailedReceipt, Throw };

void Check(bool ok)
{
    if (!ok) throw std::runtime_error("SHM seal invariant failed");
}

uint64_t Now(clockid_t clock = CLOCK_MONOTONIC)
{
    timespec t{};
    Check(!clock_gettime(clock, &t));
    return t.tv_sec * 1000000000ULL + t.tv_nsec;
}

struct Page {
    char data[bytes];
};

struct Receipt {
    uint64_t generation, ordinal;
    char record[112];
};

struct Storage {
    Page source[pages], stored[pages];
    Receipt receipts[pages];
};

struct alignas(64) Result {
    bool created = false;
    bool confirmed = false;
    uint64_t sleepNs = 0;

    void DelayUs(size_t usec)
    {
        if (usec) {
            auto start = Now();
            std::this_thread::sleep_for(std::chrono::microseconds(usec));
            sleepNs += Now() - start;
        }
    }
};

struct Measurement {
    uint64_t wall = 0, cpu = 0, slept = 0;
};

Measurement Batch(Storage &memory, SealWriters &writers, uint64_t generation, bool fused, Delay delay, Fault fault)
{
    constexpr size_t bad = 9;
    std::array<Result, pages> results{};
    memset(memory.receipts, 0, sizeof(memory.receipts));
    for (size_t i = 0; i < pages; ++i) memcpy(memory.source[i].data, &generation, sizeof(generation));
    auto write = [&](size_t i) {
        auto &result = results[i];
        if (i == bad && fault == Fault::Throw) throw std::domain_error("injected write failure");
        if (i == bad && (fault == Fault::FailedData || fault == Fault::Existing)) return;
        memcpy(&memory.stored[i], &memory.source[i], bytes);
        result.DelayUs(delay == Delay::Uniform ? 20 : delay == Delay::LateData && i + 1 == pages ? 500 : 0);
        result.created = true;
    };
    auto confirm = [&](size_t i) {
        auto &result = results[i];
        if (!result.created || (i == bad && fault == Fault::FailedReceipt)) return;
        result.DelayUs(delay == Delay::None ? 0 : 20);
        memory.receipts[i] = Receipt{generation, i, {}};
        result.confirmed = true;
    };
    auto cpu = Now(CLOCK_PROCESS_CPUTIME_ID);
    auto start = Now();
    try {
        if (fused) {
            writers.Run(pages, [&](size_t i) {
                write(i);
                confirm(i);
            });
        } else {
            writers.Run(pages, write);
            writers.Run(pages, confirm);
        }
    } catch (const std::domain_error &) {
        Check(fault == Fault::Throw && writers.Stats().at("seal_native_active") == 0);
        Check(memory.receipts[bad].generation == 0);
        return {};
    }
    auto wall = Now() - start;
    cpu = Now(CLOCK_PROCESS_CPUTIME_ID) - cpu;
    uint64_t slept = 0;
    bool publishable = true;
    for (size_t i = 0; i < pages; ++i) {
        const auto &result = results[i];
        Check(result.created == (i != bad || (fault != Fault::FailedData && fault != Fault::Existing)));
        Check(result.confirmed == (i != bad || fault == Fault::None));
        publishable &= result.confirmed;
        if (result.created) Check(!memcmp(&memory.source[i], &memory.stored[i], bytes));
        if (result.confirmed) {
            Check(memory.receipts[i].generation == generation && memory.receipts[i].ordinal == i);
        } else {
            Check(memory.receipts[i].generation == 0);
        }
        slept += result.sleepNs;
    }
    Check(fault != Fault::Throw && publishable == (fault == Fault::None));
    return {wall, cpu, slept};
}

void Run(Storage &memory, SealWriters &writers, uint64_t &generation, size_t trial, bool fused, Delay delay)
{
    for (size_t i = 0; i < 4; ++i) Batch(memory, writers, ++generation, fused, delay, Fault::None);
    const auto before = writers.Stats();
    uint64_t cpu = 0, wall = 0, slept = 0;
    std::array<uint64_t, groups> elapsed{};
    for (auto &value : elapsed) {
        const auto m = Batch(memory, writers, ++generation, fused, delay, Fault::None);
        value = m.wall;
        wall += m.wall;
        cpu += m.cpu;
        slept += m.slept;
    }
    const auto after = writers.Stats();
    const auto delta = [&](const char *key) { return after.at(key) - before.at(key); };
    Check(delta("seal_native_batches") == groups * (fused ? 1 : 2));
    Check(delta("seal_native_keys") == groups * pages * (fused ? 1 : 2));
    Check(after.at("seal_native_active") == 0 && after.at("seal_native_writers") == 2);
    std::sort(elapsed.begin(), elapsed.end());
    std::cout << trial << ',' << static_cast<int>(delay) << ',' << fused << ',' << groups << ','
              << delta("seal_native_batches") << ',' << wall << ',' << cpu << ',' << slept << ','
              << elapsed[(groups - 1) / 2] << ',' << elapsed[(95 * groups + 99) / 100 - 1] << ','
              << elapsed.back() << ',' << delta("seal_native_submit_ns") << ',' << delta("seal_native_queue_ns")
              << ',' << delta("seal_native_worker_cpu_ns") << ',' << after.at("seal_native_peak") << '\n';
}
}  // namespace

int main(int argc, char **argv)
{
    Check(argc == 3);
    auto *raw = mmap(nullptr, sizeof(Storage), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    Check(raw != MAP_FAILED);
    auto &memory = *new (raw) Storage{};
    for (size_t i = 0; i < pages; ++i) memset(&memory.source[i], i + 1, bytes);
    uint64_t generation = 0;
    setenv("DS_NATIVE_SEAL_PROFILE", "1", 1);
    SealWriters writers({std::stoi(argv[1]), std::stoi(argv[2])}, 1);
    for (bool fused : {false, true}) {
        for (auto fault : {Fault::FailedData, Fault::Existing, Fault::FailedReceipt, Fault::Throw}) {
            Batch(memory, writers, ++generation, fused, Delay::None, fault);
            Batch(memory, writers, ++generation, fused, Delay::None, Fault::None);
        }
    }
    std::cout << "trial,delay,fused,groups,runs,wall_ns,cpu_ns,sum_sleep_ns,p50_ns,p95_ns,max_ns,"
                 "submit_ns,sum_queue_ns,workers_cpu_ns,peak\n";
    for (auto delay : {Delay::None, Delay::Uniform, Delay::LateData}) {
        for (size_t trial = 0; trial < 4; ++trial) {
            for (bool option : {false, true, true, false}) Run(memory, writers, generation, trial, option, delay);
        }
    }
    memory.~Storage();
    Check(munmap(raw, sizeof(Storage)) == 0);
}
