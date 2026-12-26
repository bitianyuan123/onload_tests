// Local context check only. No endpoints, remote imports or memory registrations.
#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <ub/umdk/urma/urma_api.h>
#include "datasystem/common/rdma/packed_rails.h"

using Context = std::unique_ptr<urma_context_t, decltype(&urma_delete_context)>;

static bool Check(const std::vector<datasystem::PackedDevice> &specs)
{
    std::vector<Context> contexts;
    for (auto spec : specs) {
        const auto index = static_cast<uint32_t>(spec.eid);
        std::cerr << "rail=" << contexts.size() << " eid_index=" << index << ' ';
        auto *device = urma_get_device_by_name(spec.name.data());
        if (!device) {
            std::cerr << "stage=device_lookup failed\n";
            return false;
        }
        urma_device_attr_t attr{};
        if (urma_query_device(device, &attr) != URMA_SUCCESS) {
            std::cerr << "stage=query_device failed\n";
            return false;
        }
        const auto &cap = attr.dev_cap;
        std::cerr << "max_jfs_depth=" << cap.max_jfs_depth << " max_jfc_depth=" << cap.max_jfc_depth
                  << " max_jfs_sge=" << cap.max_jfs_sge << " max_jfs_rsge=" << cap.max_jfs_rsge
                  << " max_read_size=" << cap.max_read_size << " max_write_size=" << cap.max_write_size << ' ';
        uint32_t count = 0;
        std::unique_ptr<urma_eid_info_t, decltype(&urma_free_eid_list)> ids(
            urma_get_eid_list(device, &count), urma_free_eid_list);
        if (!ids || !count) {
            std::cerr << "stage=eid_list failed\n";
            return false;
        }
        const auto *end = ids.get() + count;
        const auto *match = std::find_if(ids.get(), ids.get() + count, [index](const auto &v) {
            return v.eid_index == index;
        });
        if (match == end) {
            std::cerr << "stage=eid_index failed available=";
            for (auto *p = ids.get(); p != end; ++p) {
                std::cerr << p->eid_index << ' ';
            }
            std::cerr << '\n';
            return false;
        }
        Context ctx(urma_create_context(device, index), urma_delete_context);
        if (!ctx || std::memcmp(&ctx->eid, &match->eid, sizeof(ctx->eid))) {
            std::cerr << "stage=context failed\n";
            return false;
        }
        for (const auto &other : contexts) {
            if (!std::memcmp(&ctx->eid, &other->eid, sizeof(ctx->eid))) {
                std::cerr << "stage=duplicate_eid failed\n";
                return false;
            }
        }
        contexts.emplace_back(std::move(ctx));
        std::cerr << "local_context=ok\n";
    }
    bool ok = true;
    while (!contexts.empty()) {
        if (urma_delete_context(contexts.back().release()) != URMA_SUCCESS) {
            std::cerr << "stage=context_close failed\n";
            ok = false;
        }
        contexts.pop_back();
    }
    return ok;
}

int main()
{
    const auto *value = std::getenv("DS_HISPARSE_UDMA_RAILS");
    std::vector<datasystem::PackedDevice> specs;
    const auto *mode = std::getenv("DS_URMA_PORT_EIDS");
    const bool portEids = mode && !std::strcmp(mode, "1");
    if ((mode && !portEids && std::strcmp(mode, "0")) || !value
        || !datasystem::ParsePackedDevices(value, specs, portEids) || specs.size() < (portEids ? 2U : 1U)) {
        std::cerr << "stage=parse expected DS_HISPARSE_UDMA_RAILS=device:eid_index[,device:eid_index...]\n";
        return 2;
    }
    urma_init_attr_t attr{};
    if (urma_init(&attr) != URMA_SUCCESS) {
        std::cerr << "stage=urma_init failed\n";
        return 1;
    }
    const auto ok = Check(specs);
    return urma_uninit() == URMA_SUCCESS && ok ? 0 : 1;
}
