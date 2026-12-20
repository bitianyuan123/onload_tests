#include "spans.h"
#include <cstring>

extern "C" int hisparse_copy_host(const void *source, std::size_t source_size,
                                  void *destination, std::size_t destination_size,
                                  const ByteSpan *spans, std::size_t count)
{
    if (count == 0) return 0;
    if (!source || !destination || !spans) return 1;
    const auto src = reinterpret_cast<std::uintptr_t>(source);
    const auto dst = reinterpret_cast<std::uintptr_t>(destination);
    if (src <= dst ? dst - src < source_size : src - dst < destination_size) return 1;
    for (std::size_t i = 0; i < count; ++i) {
        const auto &s = spans[i];
        if (s.source > source_size || s.size > source_size - s.source ||
            s.destination > destination_size || s.size > destination_size - s.destination) return 1;
    }
    for (std::size_t i = 0; i < count;) {
        ByteSpan run = spans[i++];
        while (i < count && spans[i].source == run.source + run.size &&
               spans[i].destination == run.destination + run.size) {
            run.size += spans[i++].size;
        }
        std::memcpy(static_cast<char *>(destination) + run.destination,
                    static_cast<const char *>(source) + run.source, run.size);
    }
    return 0;
}

extern "C" int hisparse_pack_pages(const void *const *pages, std::size_t count, std::size_t pitch,
                                    void *out, std::size_t capacity, const std::uint32_t *ranges,
                                    std::size_t n)
{
    if (!pages || !out || !ranges || !n || n > 65536 || capacity > 0x7fffffff) return -1;
    std::size_t size = 0;
    const auto dst = reinterpret_cast<std::uintptr_t>(out);
    for (std::size_t i = 0; i < n; ++i) {
        const auto *r = ranges + i * 4;
        if (r[0] >= count || !pages[r[0]] || r[1] > pitch || r[2] != size || !r[3] ||
            r[3] > pitch - r[1] || r[3] > capacity - size) return -1;
        const auto src = reinterpret_cast<std::uintptr_t>(pages[r[0]]);
        if (src <= dst ? dst - src < pitch : src - dst < capacity) return -1;
        size += r[3];
    }
    for (std::size_t i = 0; i < n; ++i) {
        const auto *r = ranges + i * 4;
        std::memcpy(static_cast<char *>(out) + r[2], static_cast<const char *>(pages[r[0]]) + r[1], r[3]);
    }
    return static_cast<int>(size);
}
