#include "spans.h"
#include <array>
#include <limits>

int main()
{
    std::array<unsigned char, 8> src{0, 1, 2, 3, 4, 5, 6, 7};
    std::array<unsigned char, 8> dst{};
    ByteSpan plan[] = {{3, 0, 2}, {5, 5, 2}};
    if (hisparse_copy_host(src.data(), 8, dst.data(), 8, plan, 2)) return 1;
    if (dst != std::array<unsigned char, 8>{3, 4, 0, 0, 0, 5, 6, 0}) return 2;
    dst.fill(0);
    plan[1].size = std::numeric_limits<std::uint64_t>::max();
    if (!hisparse_copy_host(src.data(), 8, dst.data(), 8, plan, 2)) return 3;
    if (dst != std::array<unsigned char, 8>{}) return 4;
    if (!hisparse_copy_host(src.data(), 8, src.data(), 8, plan, 1)) return 5;
    const void *pages[] = {src.data(), src.data()};
    std::uint32_t ranges[] = {0, 6, 0, 2, 1, 0, 2, 3};
    if (hisparse_pack_pages(pages, 2, 8, dst.data(), 8, ranges, 2) != 5) return 6;
    if (dst != std::array<unsigned char, 8>{6, 7, 0, 1, 2, 0, 0, 0}) return 7;
    for (auto index : {4, 5, 6, 7}) {
        auto saved = ranges[index];
        ranges[index] = 0xffffffff;
        dst.fill(0);
        if (hisparse_pack_pages(pages, 2, 8, dst.data(), 8, ranges, 2) != -1 ||
            dst != std::array<unsigned char, 8>{}) return 8;
        ranges[index] = saved;
    }
    return hisparse_copy_host(nullptr, 0, nullptr, 0, nullptr, 0);
}
