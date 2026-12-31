#include "spans.h"
#include <cstdlib>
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

namespace {
bool First(std::uint64_t *seen, std::size_t index)
{
    const auto bit = std::uint64_t{1} << (index % 64);
    auto &word = seen[index / 64];
    if (word & bit) return false;
    word |= bit;
    return true;
}

template <std::size_t FixedRows, typename I>
int Route(const I *pairs, std::size_t count, std::size_t slots, std::size_t pages,
          std::size_t pageRows, std::size_t width, const std::int64_t *mapped,
          const std::int64_t *cache, const std::uint8_t *local, std::uint64_t *seen, RowRoutes &out)
{
    if (FixedRows) pageRows = FixedRows;
    for (auto &n : out.counts) n = 0;
    for (std::size_t i = 0; i < count; ++i) {
        const auto row = static_cast<std::uint64_t>(pairs[2 * i]);
        const auto slot = static_cast<std::uint64_t>(pairs[2 * i + 1]);
        const auto page = row / pageRows;
        if (page >= pages || slot >= slots || !First(seen, slot)) return -1;
        if (mapped[page] || cache[page] >= 0) {
            const bool direct = mapped[page] != 0;
            auto base = direct ? mapped[page] : cache[page];
            auto offset = row % pageRows * width;
            if (base < 0 || static_cast<std::uint64_t>(base) > INT64_MAX - offset - width) return -1;
            auto &span = direct ? out.direct[out.counts[0]++] : out.cached[out.counts[1]++];
            span = {base + offset, slot * width, width};
        } else {
            auto *dst = static_cast<I *>(local[page] ? out.local : out.remote);
            const auto index = out.counts[local[page] ? 2 : 3]++;
            dst[2 * index] = pairs[2 * i];
            dst[2 * index + 1] = pairs[2 * i + 1];
        }
    }
    return 0;
}
} // namespace

extern "C" int hisparse_route_rows(const void *pairs, std::size_t count, std::size_t itemBytes,
                                   std::size_t slots, std::size_t pages, std::size_t pageRows,
                                   std::size_t width, const std::int64_t *mapped,
                                   const std::int64_t *cache, const std::uint8_t *local,
                                   std::uint64_t *seen, RowRoutes *out)
{
    if (!pairs || !mapped || !cache || !local || !seen || !out || !out->direct || !out->cached
        || !out->local || !out->remote || !pageRows || !width || count > slots
        || pageRows > INT64_MAX / width || slots > INT64_MAX / width || pages > INT64_MAX / pageRows) return -1;
    static const bool fixed64 = [] {
        const char *flag = std::getenv("HISPARSE_ROUTE64");
        return flag && std::strcmp(flag, "1") == 0;
    }();
    auto route = [&](auto *src) {
        if (pageRows == 64 && fixed64)
            return Route<64>(src, count, slots, pages, pageRows, width, mapped, cache, local, seen, *out);
        return Route<0>(src, count, slots, pages, pageRows, width, mapped, cache, local, seen, *out);
    };
    if (itemBytes == 4) return route(static_cast<const std::int32_t *>(pairs));
    if (itemBytes == 8) return route(static_cast<const std::int64_t *>(pairs));
    return -1;
}

// Uniform aligned rows can overlap only when their destination slots coincide.
// Return zero for an unsupported layout; a negative result means invalid input.
extern "C" int hisparse_uniform_window(const ByteSpan *input, std::size_t count, std::size_t payload,
                                    std::size_t bound, std::size_t delta, std::size_t stride, std::size_t width,
                                    std::uint64_t *seen, std::uint8_t *touched, ByteSpan *output)
{
    if (!count || !input || !stride || delta >= stride || !seen || !touched || !output
        || count > INT32_MAX / 2 || payload > SIZE_MAX - delta) return -1;
    if (!width || width > stride) return 0;
    int n = 0;
    for (std::size_t i = 0; i < count; ++i) {
        const auto &span = input[i];
        if (span.size != width || span.destination % width) return 0;
        if (span.source > payload || width > payload - span.source || span.destination > bound
            || width > bound - span.destination) return -1;
        if (!First(seen, span.destination / width)) return -2;
        const auto start = delta + span.source;
        touched[start / stride] = 1;
        const auto room = stride - start % stride;
        if (width <= room) {
            output[n++] = {start, span.destination, width};
        } else {
            touched[start / stride + 1] = 1;
            output[n++] = {start, span.destination, room};
            output[n++] = {start + room, span.destination + room, width - room};
        }
    }
    return n;
}

extern "C" int hisparse_window_alias(ByteSpan *runs, std::size_t count, const std::uint64_t *aliases,
                                     std::size_t blocks, std::size_t stride)
{
    if (!runs || !aliases || !stride) return -1;
    for (std::size_t i = 0; i < count; ++i) {
        const auto block = runs[i].source / stride;
        const auto off = runs[i].source % stride;
        if (block >= blocks || !aliases[block] || runs[i].size > stride - off
            || aliases[block] > UINT64_MAX - off - runs[i].size) return -1;
        runs[i].source = aliases[block] + off;
    }
    return 0;
}

extern "C" int hisparse_disjoint_slots(const void *rows, std::size_t count, std::size_t itemBytes,
                                       std::size_t columns, std::size_t slots, std::uint64_t *seen)
{
    if (!rows || !seen || (itemBytes != 4 && itemBytes != 8) || (columns != 2 && columns != 3)
        || count > slots || count > SIZE_MAX / columns) return -1;
    for (std::size_t i = 0; i < count; ++i) {
        const auto index = (i + 1) * columns - 1;
        const auto slot = static_cast<std::uint64_t>(itemBytes == 4
            ? static_cast<const std::int32_t *>(rows)[index] : static_cast<const std::int64_t *>(rows)[index]);
        if (slot >= slots || !First(seen, slot)) return -1;
    }
    return 0;
}

extern "C" int hisparse_pack_misses(const std::int32_t *source, const std::int32_t *destination,
                                    const std::int32_t *counts, std::size_t batch, std::size_t pitch,
                                    std::int32_t *pairs, std::size_t limit)
{
    if (!source || !destination || !counts || !pairs || !pitch || batch > INT32_MAX / pitch ||
        limit > INT32_MAX / 2) return -1;
    std::size_t n = 0;
    for (std::size_t i = 0; i < batch; ++i) {
        auto count = static_cast<std::size_t>(counts[i]);
        if (count > pitch || count > limit - n) return -1;
        const auto base = i * pitch;
        for (std::size_t j = base; j < base + count; ++j) {
            if (source[j] < 0 || destination[j] < 0) continue;
            pairs[n * 2] = source[j];
            pairs[n * 2 + 1] = destination[j];
            ++n;
        }
    }
    return static_cast<int>(n);
}

// One 64-row immutable page table. A missing entry must take the mixed/CoW path before CUDA submission.
extern "C" int hisparse_mapped_pairs(const std::int32_t *pairs, std::size_t count, std::size_t slots,
                                    const std::int64_t *addresses, std::size_t pages, std::size_t width,
                                    std::uint64_t *seen, ByteSpan *out)
{
    if (!pairs || !addresses || !seen || !out || !width || count > slots || count > INT32_MAX ||
        width > INT64_MAX / 64 || slots > INT64_MAX / width) return -1;
    std::memset(seen, 0, ((slots + 63) / 64) * sizeof(*seen));
    for (std::size_t i = 0; i < count; ++i) {
        const auto row = static_cast<std::uint32_t>(pairs[2*i]);
        const auto slot = static_cast<std::uint32_t>(pairs[2*i+1]);
        if (pairs[2*i] < 0 || pairs[2*i+1] < 0 || (row >> 6) >= pages ||
            slot >= slots || !First(seen, slot)) return -1;
        const auto base = addresses[row >> 6];
        if (!base) return 0;
        if (base < 0 || static_cast<std::uint64_t>(base) > INT64_MAX - 64 * width) return -1;
        out[i] = {base + (row & 63U) * width, slot * width, width};
    }
    return 1;
}

extern "C" int hisparse_direct_window(const ByteSpan *input, std::size_t count, std::size_t width,
                                      std::size_t payload, std::size_t bound, std::uint64_t alias,
                                      std::uint64_t *seen, ByteSpan *out)
{
    if (!input || !count || !width || !seen || !out || !alias || alias > UINT64_MAX - payload
        || count > SIZE_MAX / width || payload != count * width || width > bound) return -1;
    for (std::size_t i = 0; i < count; ++i) {
        const auto &span = input[i];
        if (span.size != width || span.source > payload - width || span.destination > bound - width
            || span.destination % width || !First(seen, span.destination / width)) return -1;
        out[i] = {alias + span.source, span.destination, width};
    }
    return 0;
}
