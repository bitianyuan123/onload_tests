#include <cuda_runtime.h>
#include <cstdint>

namespace {
constexpr unsigned all = 0xffffffff;
constexpr int history = 4096;
constexpr int width = 512;

// Only the compact miss list crosses PCIe. The resolver and native copy keep their GPU plans.
__global__ void partition(const std::int64_t *src, const int *dst, const int *count,
                          std::int64_t *hot, int *targets, int *hits, int *state,
                          int capacity, unsigned *mail)
{
    __shared__ unsigned seen[history / 32 + width / 32];
    __shared__ unsigned cold[width];
    const unsigned lane = threadIdx.x;
    for (int i = lane; i < history / 32 + width / 32; i += 32) seen[i] = 0;
    __syncwarp();
    const int n = *count;
    int h = 0, m = 0;
    bool bad = n < 0 || n > width;
    const unsigned prefix = (1u << lane) - 1;
    for (int i = 0; i < n && n <= width; i += 32) {
        const int j = i + lane;
        const bool active = j < n;
        const auto s = active ? src[j] : 0;
        const int d = active ? dst[j] : 0;
        const bool valid = s >= 0 && s < history && d >= 0 && d < width;
        int slot = -1;
        if (active && valid) {
            const unsigned a = 1u << (s % 32), b = 1u << (d % 32);
            const unsigned old_a = atomicOr(&seen[s / 32], a);
            const unsigned old_b = atomicOr(&seen[history / 32 + d / 32], b);
            slot = state[s];
            bad |= (old_a & a) || (old_b & b) || slot < -1 || slot >= capacity;
            if (slot >= 0 && slot < capacity) bad |= state[history + slot] != s;
        }
        bad |= active && !valid;
        const auto present = __ballot_sync(all, active && slot >= 0);
        const auto missing = __ballot_sync(all, active && slot < 0);
        if (active) {
            if (slot >= 0) {
                const int k = h + __popc(present & prefix);
                hot[k] = slot;
                targets[k] = d;
            } else {
                cold[m + __popc(missing & prefix)] = (unsigned(s) << 16) | unsigned(d);
            }
        }
        h += __popc(present);
        m += __popc(missing);
    }
    if (__any_sync(all, bad)) {
        if (!lane) { *hits = 0; mail[0] = all; }
        return;
    }
    // The replacement ring is private to this stream. A failed refill poisons the session.
    int *owners = state + history;
    const int cursor = owners[capacity];
    const int start = max(0, m - capacity);
    __syncwarp();
    for (int j = lane; j < m; j += 32) {
        const unsigned pair = cold[j];
        int slot = -1;
        if (j >= start) {
            slot = (cursor + j - start) % capacity;
            const int old = owners[slot];
            if (old >= 0) state[old] = -1;
            owners[slot] = pair >> 16;
            state[pair >> 16] = slot;
        }
        mail[1 + j * 2] = pair;
        mail[2 + j * 2] = unsigned(slot);
    }
    if (!lane) {
        owners[capacity] = (cursor + m - start) % capacity;
        *hits = h;
        mail[0] = (unsigned(h) << 16) | unsigned(m);
    }
}
}

extern "C" int hisparse_lab_partition(const std::int64_t *src, const int *dst, const int *count,
                                      std::int64_t *hot, int *targets, int *hits, int *state,
                                      int capacity, unsigned *mail, cudaStream_t stream)
{
    if (!src || !dst || !count || !hot || !targets || !hits || !state || !mail ||
        capacity <= 0 || capacity > history) return -1;
    partition<<<1, 32, 0, stream>>>(src, dst, count, hot, targets, hits, state, capacity, mail);
    return int(cudaGetLastError());
}

extern "C" int hisparse_lab_mailbox(void *host, void **address)
{
    return host && address ? int(cudaHostGetDevicePointer(address, host, 0)) : -1;
}
