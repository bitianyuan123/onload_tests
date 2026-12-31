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

struct RowRoutes {
    ByteSpan *direct;
    ByteSpan *cached;
    void *local;
    void *remote;
    std::size_t counts[4];
};

extern "C" int hisparse_route_rows(const void *pairs, std::size_t count, std::size_t item_bytes,
                                   std::size_t slots, std::size_t pages, std::size_t page_rows,
                                   std::size_t width, const std::int64_t *mapped,
                                   const std::int64_t *cache, const std::uint8_t *local,
                                   std::uint64_t *seen, RowRoutes *out);

extern "C" int hisparse_uniform_window(const ByteSpan *input, std::size_t count, std::size_t payload,
                                    std::size_t bound, std::size_t delta, std::size_t stride, std::size_t width,
                                    std::uint64_t *seen, std::uint8_t *touched, ByteSpan *output);
extern "C" int hisparse_window_alias(ByteSpan *runs, std::size_t count, const std::uint64_t *aliases,
                                     std::size_t blocks, std::size_t stride);

extern "C" int hisparse_disjoint_slots(const void *rows, std::size_t count, std::size_t item_bytes,
                                       std::size_t columns, std::size_t slots, std::uint64_t *seen);

extern "C" int hisparse_pack_misses(const std::int32_t *source, const std::int32_t *destination,
                                    const std::int32_t *counts, std::size_t batch, std::size_t pitch,
                                    std::int32_t *pairs, std::size_t limit);

extern "C" int hisparse_mapped_pairs(const std::int32_t *pairs, std::size_t count, std::size_t slots,
                                    const std::int64_t *addresses, std::size_t pages, std::size_t width,
                                    std::uint64_t *seen, ByteSpan *out);

extern "C" int hisparse_direct_window(const ByteSpan *input, std::size_t count, std::size_t width,
                                      std::size_t payload, std::size_t bound, std::uint64_t alias,
                                      std::uint64_t *seen, ByteSpan *out);
