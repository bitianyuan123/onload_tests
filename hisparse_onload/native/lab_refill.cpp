#include "spans.h"
#include <cstring>

extern "C" int hisparse_lab_refill(const char *payload, std::size_t bytes, char *cache,
                                    std::size_t capacity, const ByteSpan *scatter, std::size_t spans,
                                    const std::int32_t *tickets, std::size_t count)
{
    constexpr unsigned pitch = 37440, scale = 36864;
    if (!payload || !cache || !scatter || !tickets || !capacity || capacity % 64 || capacity > 4096 ||
        !count || count > 512 || (spans != count * 2 && spans != count * 2 + 2)) return -1;
    const auto src = reinterpret_cast<std::uintptr_t>(payload);
    const auto dst = reinterpret_cast<std::uintptr_t>(cache);
    if (src <= dst ? dst - src < bytes : src - dst < capacity / 64 * pitch) return -1;
    int slots[512];
    unsigned char mask[512]{}, occupied[4096]{};
    for (int &s : slots) s = -2;
    int inserted = 0;
    unsigned newest = 0;
    for (std::size_t i = 0; i < count; ++i) {
        const unsigned target = tickets[2*i] & 0xffff;
        const int slot = tickets[2*i + 1];
        if (target >= 512 || slots[target] != -2 || slot < -1 ||
            (slot >= 0 && (unsigned(slot) >= capacity || occupied[slot]++))) return -1;
        slots[target] = slot;
        inserted += slot >= 0;
    }
    for (std::size_t i = 0; i < spans; ++i) {
        const auto &span = scatter[i];
        const auto offset = span.destination % pitch;
        const bool scales = offset >= scale;
        const unsigned first = scales ? scale : 0, size = scales ? 8 : 576, bit = scales ? 2 : 1;
        const auto row = (offset - first) / size;
        const auto target = (span.destination / pitch) * 64 + row;
        if (span.size != size || span.source > bytes || size > bytes - span.source ||
            (offset - first) % size || row >= 64 || target > 512) return -1;
        if (target == 512) {
            if (newest & bit) return -1;
            newest |= bit;
            continue;
        }
        if (slots[target] == -2 || (mask[target] & bit)) return -1;
        mask[target] |= bit;
        const int slot = slots[target];
        if (slot >= 0)
            std::memcpy(cache + (slot / 64) * pitch + first + (slot % 64) * size, payload + span.source, size);
    }
    return newest == (spans == count * 2 ? 0u : 3u) ? inserted : -1;
}
