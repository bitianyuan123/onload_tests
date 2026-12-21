#include <cuda_runtime.h>
#include <cstdint>

namespace {
constexpr unsigned all = 0xffffffff;
constexpr int history = 4096;
constexpr int width = 512;

// Only the compact miss list crosses PCIe. The resolver and native copy keep their GPU plans.
__device__ __forceinline__ void split(const std::int64_t *src, const int *dst, const int *count,
                          std::int64_t *hot, int *targets, int *hits, int *state,
                          int capacity, unsigned *mail, const unsigned *audit)
{
    if (audit && audit[2]) {
        if (!threadIdx.x) { *hits = 0; mail[0] = all; }
        return;
    }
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
    // The replacement ring is private to this stream. A failed refill poisons the session.
    int *owners = state + history;
    const int cursor = owners[capacity];
    if (__any_sync(all, bad || unsigned(cursor) >= unsigned(capacity))) {
        if (!lane) { *hits = 0; mail[0] = all; }
        return;
    }
    if (!m) {
        if (!lane) { *hits = h; mail[0] = unsigned(h) << 16; }
        return;
    }
    const int start = max(0, m - capacity);
    __syncwarp();
    for (int j = lane; j < m; j += 32) {
        const unsigned pair = cold[j];
        int slot = -1;
        if (j >= start) {
            slot = (cursor + j - start) % capacity;
            const int old = owners[slot];
            bad |= old < -1 || old >= history;
            if (unsigned(old) < history) state[old] = -1;
            owners[slot] = pair >> 16;
            state[pair >> 16] = slot;
        }
        mail[1 + j * 2] = pair;
        mail[2 + j * 2] = unsigned(slot);
    }
    if (__any_sync(all, bad)) {
        if (!lane) { *hits = 0; mail[0] = all; }
        return;
    }
    if (!lane) {
        owners[capacity] = (cursor + m - start) % capacity;
        *hits = h;
        mail[0] = (unsigned(h) << 16) | unsigned(m);
    }
}

__global__ void partition(const std::int64_t *src, const int *dst, const int *count,
                          std::int64_t *hot, int *targets, int *hits, int *state,
                          int capacity, unsigned *mail, const unsigned *audit)
{
    split(src, dst, count, hot, targets, hits, state, capacity, mail, audit);
}
}

extern "C" int hisparse_lab_partition(const std::int64_t *src, const int *dst, const int *count,
                                      std::int64_t *hot, int *targets, int *hits, int *state,
                                      int capacity, unsigned *mail, cudaStream_t stream)
{
    if (!src || !dst || !count || !hot || !targets || !hits || !state || !mail ||
        capacity <= 0 || capacity > history) return -1;
    partition<<<1, 32, 0, stream>>>(src, dst, count, hot, targets, hits, state, capacity, mail, nullptr);
    return int(cudaGetLastError());
}

extern "C" int hisparse_lab_mailbox(void *host, void **address)
{
    return host && address ? int(cudaHostGetDevicePointer(address, host, 0)) : -1;
}

extern "C" int hisparse_lab_partition_queued(const std::int64_t *src, const int *dst, const int *count,
                                             std::int64_t *hot, int *targets, int *hits, int *state,
                                             int capacity, unsigned *plan, const unsigned *audit,
                                             cudaStream_t stream)
{
    if (!src || !dst || !count || !hot || !targets || !hits || !state || !plan || !audit ||
        capacity <= 0 || capacity > history) return -1;
    partition<<<1, 32, 0, stream>>>(src, dst, count, hot, targets, hits, state, capacity, plan, audit);
    return int(cudaGetLastError());
}

namespace {
constexpr unsigned request = 0, count = 1, credit = 2, ack = 32, failed = 33, tickets = 64, scatter = 1088;
constexpr unsigned pitch = 37440, scales = 36864, posted = 0xffffffff;
enum Error : unsigned { invalid = 1, timeout, readFailure, malformed, exhausted, stale, unsupported };

#if __CUDA_ARCH__ >= 700
__device__ __forceinline__ std::uint64_t now()
{
    std::uint64_t value;
    asm volatile("mov.u64 %0, %%globaltimer;" : "=l"(value) :: "memory");
    return value;
}

__device__ __forceinline__ unsigned acquire(const unsigned *p)
{
    unsigned value;
    asm volatile("ld.acquire.sys.global.u32 %0, [%1];" : "=r"(value) : "l"(p) : "memory");
    return value;
}

__device__ __forceinline__ void release(unsigned *p, unsigned value)
{
    asm volatile("st.release.sys.global.u32 [%0], %1;" :: "l"(p), "r"(value) : "memory");
}

__device__ unsigned awaitAck(unsigned *mail, unsigned *audit, std::uint64_t begin, std::uint64_t limit)
{
    const unsigned seq = audit[1], prev = seq - 1;
    for (;;) {
        const unsigned done = acquire(mail + ack);
        const auto elapsed = now() - begin;
        if (done != prev || elapsed >= limit) {
            audit[5] = unsigned(elapsed);
            audit[6] = unsigned(elapsed >> 32);
            if (elapsed >= limit) return timeout;
            if (done != seq) return stale;
            return mail[failed] ? readFailure : 0u;
        }
        __nanosleep(256);
    }
}

__device__ unsigned submit(unsigned *mail, unsigned n, unsigned *audit, std::uint64_t limit)
{
    const unsigned seq = ++audit[1];
    mail[count] = n;
    const auto begin = now();
    release(mail + request, seq);
    return awaitAck(mail, audit, begin, limit);
}

__device__ unsigned finish(unsigned *mail, unsigned *audit, std::uint64_t limit)
{
    const unsigned seq = audit[1];
    const auto begin = std::uint64_t(audit[5]) | (std::uint64_t(audit[6]) << 32);
    audit[7] = 0;
    if (audit[3]) {
        const unsigned done = acquire(mail + ack);
        if (done != seq - 1) {
            audit[5] = audit[6] = 0;
            return done == seq && mail[failed] ? readFailure : stale;
        }
        // The previous native COPY in this stream no longer depends on old cache slots.
        release(mail + credit, seq);
        const auto elapsed = now() - begin;
        audit[7] = elapsed >= posted ? posted - 1 : unsigned(elapsed);
    }
    return awaitAck(mail, audit, begin, limit);
}
#endif

template<bool validate>
__device__ __forceinline__ void publish(const unsigned *plan, unsigned *mail, std::size_t bytes, unsigned *audit)
{
#if __CUDA_ARCH__ >= 700
    const unsigned lane = threadIdx.x;
    const unsigned packed = plan[0], n = packed & 0xffff, hits = packed >> 16;
    unsigned error = 0;
    if (!lane) {
        error = audit[2];
        if (!error && audit[7] == posted) error = stale;
        if (!error && (hits + n > width || n * 584 > bytes)) error = invalid;
        if (!error && n && audit[1] >= 0x7fffffff) error = exhausted;
        audit[0] = !n && !error;
        audit[2] = error;
        audit[3] = hits;
        audit[4] = n;
        audit[5] = audit[6] = audit[7] = 0;
    }
    if (!n || __shfl_sync(all, error, 0)) return;
    const unsigned prev = audit[1];
    unsigned last = prev;
    if (lane < 3) last = acquire(mail + (lane == 0 ? request : lane == 1 ? credit : ack));
    if (__any_sync(all, last != prev)) {
        if (!lane) audit[2] = stale;
        return;
    }
    if constexpr (validate) {
        __shared__ unsigned targets[width/32];
        if (lane < width/32) targets[lane] = 0;
        __syncwarp();
        bool bad = false;
        for (unsigned i = lane; i < n; i += 32) {
            const unsigned pair = plan[1+2*i], dst = pair & 0xffff;
            const unsigned bit = 1u << (dst % 32);
            if (dst >= width || pair >> 16 >= history || (atomicOr(targets + dst/32, bit) & bit)) bad = true;
        }
        if (__any_sync(all, bad)) {
            if (!lane) audit[2] = invalid;
            return;
        }
    }
    for (unsigned i = lane; i < 2*n; i += 32) mail[tickets+i] = plan[1+i];
    __syncwarp();
    if (!lane) {
        const unsigned seq = prev + 1;
        audit[1] = seq;
        mail[count] = n;
        if (!hits) release(mail + credit, seq);
        const auto begin = now();
        audit[5] = unsigned(begin);
        audit[6] = unsigned(begin >> 32);
        audit[7] = posted;
        release(mail + request, seq);
    }
#else
    if (!threadIdx.x) { audit[0] = 0; audit[2] = unsupported; }
#endif
}

__global__ void post(const unsigned *plan, unsigned *mail, std::size_t bytes, unsigned *audit)
{
    publish<true>(plan, mail, bytes, audit);
}

__global__ void splitPost(const std::int64_t *src, const int *dst, const int *count,
                          std::int64_t *hot, int *targets, int *hits, int *state, int capacity,
                          unsigned *plan, unsigned *audit, unsigned *mail, std::size_t bytes)
{
    split(src, dst, count, hot, targets, hits, state, capacity, plan, audit);
    __syncwarp();
    publish<false>(plan, mail, bytes, audit);
}

// The consuming block validates the entire scatter before writing a single HBM row.
template<bool early>
__global__ void consume(const unsigned *plan, unsigned *mail, const unsigned char *scratch,
                        std::size_t bytes, unsigned char *hot, unsigned *audit, std::uint64_t limit)
{
#if __CUDA_ARCH__ >= 700
    const unsigned lane = threadIdx.x;
    const unsigned packed = plan[0], n = packed & 0xffff, hits = packed >> 16;
    __shared__ unsigned error, spans[width * 6], mask[width];
    if (!lane) {
        error = audit[2];
        if (!error && (hits + n > width || n * 584 > bytes)) error = invalid;
        if constexpr (early) {
            if (!error && (audit[3] != hits || audit[4] != n ||
                    (n ? audit[7] != posted || !audit[1] : !audit[0]))) error = stale;
        } else {
            if (n && !error) {
                const unsigned prev = audit[1];
                if (prev >= 0x7fffffff) error = exhausted;
                else if (acquire(mail + request) != prev || acquire(mail + ack) != prev) error = stale;
            }
            audit[3] = hits;
            audit[4] = n;
            audit[5] = audit[6] = audit[7] = 0;
        }
        audit[0] = !n && !error;
        audit[2] = error;
    }
    if (!n) return;
    for (unsigned i = lane; i < width; i += blockDim.x) mask[i] = 0;
    __syncthreads();
    if (error) return;
    bool bad = false;
    for (unsigned i = lane; i < n; i += blockDim.x) {
        const unsigned pair = plan[1 + 2*i], dst = pair & 0xffff;
        if (dst >= width || (pair >> 16) >= history || atomicOr(mask + dst, 4u)) bad = true;
    }
    if (__syncthreads_or(bad)) {
        if (!lane) audit[2] = invalid;
        return;
    }
    if constexpr (!early) {
        for (unsigned i = lane; i < 2*n; i += blockDim.x) mail[tickets+i] = plan[1+i];
        __syncthreads();
    }
    if (!lane) {
        error = early ? finish(mail, audit, limit) : submit(mail, n, audit, limit);
        audit[2] = error;
    }
    __syncthreads();
    if (error) return;
    for (unsigned i = lane; i < 6*n; i += blockDim.x) spans[i] = mail[scatter+i];
    __syncthreads();
    for (unsigned i = lane; i < 2*n; i += blockDim.x) {
        const unsigned *s = spans + 3*i;
        const unsigned off = s[1] % pitch;
        const bool scale = off >= scales;
        const unsigned plane = scale ? scales : 0, len = scale ? 8 : 576;
        const unsigned bit = scale ? 2 : 1, row = (off-plane) / len;
        const unsigned target = s[1] / pitch * 64 + row;
        const unsigned end = i+1 < 2*n ? s[3] : n*584;
        if (s[2] != len || s[0] > n*584 - len || (!i && s[0]) || s[0]+len != end ||
            (off-plane) % len || row >= 64 || target >= width) {
            bad = true;
        } else {
            const unsigned old = atomicOr(mask + target, bit);
            if (!(old & 4) || (old & bit)) bad = true;
        }
    }
    if (__syncthreads_or(bad)) {
        if (!lane) audit[2] = malformed;
        return;
    }
    for (unsigned i = lane/32; i < 2*n; i += blockDim.x/32) {
        const unsigned *s = spans + 3*i;
        auto *out = reinterpret_cast<unsigned long long *>(hot + s[1]);
        auto *src = reinterpret_cast<const volatile unsigned long long *>(scratch + s[0]);
        for (unsigned j = lane % 32; j < s[2]/8; j += 32) out[j] = src[j];
    }
    __syncthreads();
    if (!lane) audit[0] = 1;
#else
    if (!threadIdx.x) { audit[0] = 0; audit[2] = unsupported; }
#endif
}
}

extern "C" int hisparse_lab_queue_supported(int device)
{
    int current, major, mapped;
    cudaFuncAttributes compiled{};
    if (cudaGetDevice(&current) != cudaSuccess || current != device ||
        cudaDeviceGetAttribute(&major, cudaDevAttrComputeCapabilityMajor, device) != cudaSuccess ||
        cudaDeviceGetAttribute(&mapped, cudaDevAttrCanMapHostMemory, device) != cudaSuccess ||
        cudaFuncGetAttributes(&compiled, consume<false>) != cudaSuccess) return 0;
    return major >= 7 && mapped && compiled.ptxVersion >= 70;
}

extern "C" int hisparse_lab_queue(const unsigned *plan, unsigned *mail, const unsigned char *scratch,
                                   std::size_t bytes, unsigned char *hot, unsigned *audit,
                                   std::uint64_t timeout_ns, cudaStream_t stream)
{
    if (!plan || !mail || !scratch || !hot || !audit || !timeout_ns || !bytes ||
        reinterpret_cast<std::uintptr_t>(mail) % 128 ||
        (reinterpret_cast<std::uintptr_t>(scratch) | reinterpret_cast<std::uintptr_t>(hot)) % 8) return -1;
    consume<false><<<1, 256, 0, stream>>>(plan, mail, scratch, bytes, hot, audit, timeout_ns);
    return int(cudaGetLastError());
}

extern "C" int hisparse_lab_queue_post(const unsigned *plan, unsigned *mail, std::size_t bytes,
                                       unsigned *audit, cudaStream_t stream)
{
    if (!plan || !mail || !bytes || !audit || reinterpret_cast<std::uintptr_t>(mail) % 128) return -1;
    post<<<1, 32, 0, stream>>>(plan, mail, bytes, audit);
    return int(cudaGetLastError());
}

extern "C" int hisparse_lab_partition_post(const std::int64_t *src, const int *dst, const int *count,
                                           std::int64_t *hot, int *targets, int *hits, int *state,
                                           int capacity, unsigned *plan, unsigned *audit, unsigned *mail,
                                           std::size_t bytes, cudaStream_t stream)
{
    if (!src || !dst || !count || !hot || !targets || !hits || !state || !plan || !audit ||
        capacity <= 0 || capacity > history || !mail || !bytes ||
        reinterpret_cast<std::uintptr_t>(mail) % 128) return -1;
    splitPost<<<1, 32, 0, stream>>>(src, dst, count, hot, targets, hits, state, capacity,
                                    plan, audit, mail, bytes);
    return int(cudaGetLastError());
}

extern "C" int hisparse_lab_queue_finish(const unsigned *plan, unsigned *mail, const unsigned char *scratch,
                                         std::size_t bytes, unsigned char *hot, unsigned *audit,
                                         std::uint64_t timeout_ns, cudaStream_t stream)
{
    if (!plan || !mail || !scratch || !hot || !audit || !timeout_ns || !bytes ||
        reinterpret_cast<std::uintptr_t>(mail) % 128 ||
        (reinterpret_cast<std::uintptr_t>(scratch) | reinterpret_cast<std::uintptr_t>(hot)) % 8) return -1;
    consume<true><<<1, 256, 0, stream>>>(plan, mail, scratch, bytes, hot, audit, timeout_ns);
    return int(cudaGetLastError());
}
