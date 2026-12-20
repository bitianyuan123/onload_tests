#pragma once
#include <cstddef>
#include <cstdint>

struct ByteSpan {
    std::uint64_t source;
    std::uint64_t destination;
    std::uint64_t size;
};
static_assert(sizeof(ByteSpan) == 3 * sizeof(std::uint64_t));

extern "C" int hisparse_copy_host(const void *source, std::size_t source_size,
                                  void *destination, std::size_t destination_size,
                                  const ByteSpan *spans, std::size_t count);

extern "C" int hisparse_pack_pages(const void *const *pages, std::size_t count, std::size_t pitch,
                                    void *out, std::size_t capacity, const std::uint32_t *ranges,
                                    std::size_t n);
