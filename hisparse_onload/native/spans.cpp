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
