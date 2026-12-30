// Linux user-space counters for the two index operations. Instrumented runs are diagnostic only.
#pragma once
#include <linux/perf_event.h>
#include <sys/ioctl.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <array>
#include <cstdint>
#include <iostream>
#include <cerrno>
#include <stdexcept>
#include <system_error>

class TablePmu {
public:
    TablePmu()
    {
        Add(PERF_TYPE_HARDWARE, PERF_COUNT_HW_CPU_CYCLES);
        Add(PERF_TYPE_HARDWARE, PERF_COUNT_HW_INSTRUCTIONS);
        Add(PERF_TYPE_HARDWARE, PERF_COUNT_HW_CACHE_MISSES);
        const auto miss = PERF_COUNT_HW_CACHE_DTLB | (PERF_COUNT_HW_CACHE_OP_READ << 8)
                          | (PERF_COUNT_HW_CACHE_RESULT_MISS << 16);
        Add(PERF_TYPE_HW_CACHE, miss);
    }
    TablePmu(const TablePmu &) = delete;
    TablePmu &operator=(const TablePmu &) = delete;
    ~TablePmu()
    {
        for (int fd : fds_) {
            if (fd >= 0) {
                close(fd);
            }
        }
    }
    void Count(bool enable)
    {
        if (ioctl(fds_[0], enable ? PERF_EVENT_IOC_ENABLE : PERF_EVENT_IOC_DISABLE, PERF_IOC_FLAG_GROUP) < 0) {
            throw std::system_error(errno, std::generic_category(), "PMU control");
        }
    }
    void Report() const
    {
        struct {
            uint64_t nr, enabled, running, values[4];
        } result{};
        if (read(fds_[0], &result, sizeof(result)) != sizeof(result) || result.nr != 4 || !result.running
            || result.running != result.enabled || !result.values[0] || !result.values[1]) {
            throw std::runtime_error("PMU group unsupported, idle or multiplexed");
        }
        for (const auto value : result.values) {
            std::cout << ',' << value;
        }
    }

private:
    void Add(uint32_t type, uint64_t config)
    {
        perf_event_attr attr{};
        attr.type = type;
        attr.size = sizeof(attr);
        attr.config = config;
        attr.disabled = count_ == 0;
        attr.exclude_kernel = 1;
        attr.exclude_hv = 1;
        attr.read_format = PERF_FORMAT_GROUP | PERF_FORMAT_TOTAL_TIME_ENABLED | PERF_FORMAT_TOTAL_TIME_RUNNING;
        int fd = syscall(SYS_perf_event_open, &attr, 0, -1, fds_[0], PERF_FLAG_FD_CLOEXEC);
        if (fd < 0) {
            const int error = errno;
            while (count_) {
                close(fds_[--count_]);
            }
            throw std::system_error(error, std::generic_category(), "perf_event_open");
        }
        fds_[count_++] = fd;
    }

    size_t count_ = 0;
    std::array<int, 4> fds_{-1, -1, -1, -1};
};
