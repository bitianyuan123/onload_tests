// Synthetic control tables only. Link with the DataSystem client/worker test dependencies.
#include "datasystem/worker/object_cache/native_read_exports.h"
#include <iostream>
#include <malloc.h>
#include <cstring>

using namespace datasystem;
using namespace datasystem::object_cache;
using namespace datasystem::object_cache::native_read;

constexpr unsigned pages = 286791;
const unsigned group = std::getenv("PAGES_PER_OBJECT") ? std::stoul(std::getenv("PAGES_PER_OBJECT")) : 1;
uint64_t payload(unsigned i)
{
    return uint64_t(std::min(group, pages - group * i)) * 37440ULL;
}

size_t used()
{
    const auto s = mallinfo2();
    return s.uordblks + s.hblkhd;
}

std::string keyAt(unsigned i)
{
    std::string digits = std::to_string(i);
    return "hs1." + std::string(64, 'a') + ".m.data3." + std::string(64 - digits.size(), '0') + digits + "."
           + std::to_string(payload(i)) + "." + std::string(64, 'b');
}

NativeReadGrantPb grantAt(unsigned i)
{
    NativeReadGrantPb g;
    g.set_version(1700000000000000ULL + i);
    g.set_size(payload(i));
    g.set_instance_id(std::string(32, 'x'));
    auto *r = g.mutable_urma_info();
    r->set_seg_va(0x100000000000ULL);
    r->set_seg_data_offset(64 + uint64_t(i) * (uint64_t(group) * 37440 + 64));
    r->mutable_request_address()->set_host("192.0.2.10");
    r->mutable_request_address()->set_port(31501);
    return g;
}

int main(int argc, char **argv)
{
    if (argc < 2 || !group || group > 1024)
        return 2;
    const auto n = unsigned(std::stoul(argv[1]));
    if (!n || n > (pages + group - 1) / group)
        return 2;
    Session s;
    std::string group(32, 'g');
    auto warm = grantAt(0);
    std::cout << "n=" << n << " key=" << keyAt(1).size() << " grant_sizeof=" << sizeof(warm)
              << " grant_space=" << warm.SpaceUsedLong() << std::endl;
    const auto base = used();
    uint64_t wireIn = 0, wireOut = 0;
    if (argc > 2) {
        std::unordered_map<std::string, Pinned> pins;
        for (unsigned b = 0; b < n; b += 10000) {
            std::unordered_map<std::string, Pinned> additions;
            for (unsigned i = b; i < std::min(b + 10000, n); ++i) {
                additions[keyAt(i)].grant = grantAt(i);
            }
            pins.merge(additions);
        }
        const auto bytes = used() - base;
        std::cout << "server_entries=" << pins.size() << " server_table_empty_sources=" << bytes
                  << " sizeof_pinned=" << sizeof(Pinned) << std::endl;
        return 0;
    }
    for (unsigned b = 0; b < n; b += 10000) {
        GetReqPb req;
        GetRspPb rsp;
        auto *control = req.mutable_native_read();
        control->set_operation(NativeReadRequestPb::BIND);
        control->set_session(std::string(16, 's'));
        control->set_sequence(1 + b / 10000);
        auto *reply = rsp.mutable_native_read();
        reply->set_session(control->session());
        reply->set_sequence(control->sequence());
        for (unsigned i = b; i < std::min(b + 10000, n); ++i) {
            auto k = keyAt(i);
            req.add_object_keys(k);
            req.add_read_interval_counts(1);
            req.add_read_offset_list(0);
            req.add_read_size_list(1);
            auto *g = reply->add_grants();
            *g = grantAt(i);
            s.bindings.emplace(k, *g);
        }
        wireIn += req.ByteSizeLong();
        wireOut += rsp.ByteSizeLong();
    }
    const auto bindings = used();
    for (unsigned b = 0; b < n; b += 10000) {
        std::vector<std::string> keys;
        for (unsigned i = b; i < std::min(b + 10000, n); ++i)
            keys.push_back(keyAt(i));
        s.grants.Add(group, keys);
    }
    const auto held = used();
    s.mode = "client";
    s.UpdateGauge();
    if (!s.CanClear(group))
        return 1;
    std::vector<std::string> dropping;
    const auto peak = used();
    std::cout << "n_grants=" << s.grants.Keys() << " keys_to_drop=" << dropping.size() << " wire_in=" << wireIn
              << " wire_out=" << wireOut << " bindings=" << bindings - base << " grant_sets=" << held - bindings
              << " held_total=" << held - base << " last_holders_temp=" << peak - held << std::endl;
    return 0;
}
