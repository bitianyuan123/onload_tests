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
    return hisparse_copy_host(nullptr, 0, nullptr, 0, nullptr, 0);
}
