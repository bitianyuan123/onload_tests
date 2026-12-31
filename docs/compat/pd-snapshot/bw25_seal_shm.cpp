// SPDX-License-Identifier: Apache-2.0
#include <sys/mman.h>
#include <cstring>
#include <unordered_set>
#include <pybind11/pybind11.h>
#include <pybind11/numpy.h>
#include <pybind11/stl.h>
#include "datasystem/common/object_cache/native_seal_batch.h"

namespace py = pybind11;
namespace native_rows = datasystem::native_rows;
constexpr size_t MAX_IMMUTABLE_BATCH_SIZE = 256;
constexpr size_t PAGE = BW25_PAGE_BYTES;

struct HostPort {
    HostPort(const std::string &, int) {}
};

struct ObjectClientImpl {
    ObjectClientImpl()
    {
        if (pool == MAP_FAILED) {
            throw std::runtime_error("Cannot allocate anonymous SHM");
        }
    }
    ~ObjectClientImpl() { munmap(pool, size); }
    ObjectClientImpl(const ObjectClientImpl &) = delete;
    ObjectClientImpl &operator=(const ObjectClientImpl &) = delete;

    static constexpr size_t size = PAGE * MAX_IMMUTABLE_BATCH_SIZE;
    char *pool = static_cast<char *>(mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0));
    unsigned delayUs = 0;
};

using Status = int;
enum WriteMode { NONE_L2_CACHE, DURABLE };
namespace object_cache {
struct CommitGrantTarget {
    std::string group;
    bool installed = false;
};
}  // namespace object_cache

Status SetImmutableEntry(ObjectClientImpl &client, const std::string &key, const py::buffer_info &info, WriteMode,
                         const HostPort &, const std::unordered_set<std::string> &,
                         object_cache::CommitGrantTarget *grant, bool *created)
{
    const size_t index = std::stoul(key);
    if (PyGILState_Check() || index >= MAX_IMMUTABLE_BATCH_SIZE || info.size != PAGE) {
        throw std::runtime_error("Unexpected SHM write shape or GIL ownership");
    }
    if (client.delayUs) {
        std::this_thread::sleep_for(std::chrono::microseconds(client.delayUs));
    }
    std::memcpy(client.pool + index * PAGE, info.ptr, PAGE);
    *created = true;
    if (grant) {
        grant->installed = grant->group == key;
    }
    return static_cast<int>(index);
}

// Generated from the selected checkout. The real pybind buffer and scheduling code runs unchanged.
#include "bw25_seal_functions.inc"

PYBIND11_MODULE(bw25_shm_native, m)
{
    py::enum_<WriteMode>(m, "Mode").value("normal", WriteMode::NONE_L2_CACHE);
    py::class_<native_rows::SealWriters>(m, "Pool")
        .def(py::init<const std::vector<int> &, size_t>())
        .def("stats", &native_rows::SealWriters::Stats);
    py::class_<ObjectClientImpl>(m, "Client")
        .def(py::init<>())
        .def_readwrite("delay_us", &ObjectClientImpl::delayUs)
        .def("page", [](ObjectClientImpl &client, size_t index) {
            if (index >= MAX_IMMUTABLE_BATCH_SIZE) {
                throw py::index_error();
            }
            return py::bytes(client.pool + index * PAGE, PAGE);
        })
        .def("serial", &SetImmutableBatchConfirmedGroups)
        .def("parallel", &SetImmutableBatchConfirmedParallel);
}
