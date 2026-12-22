#include "spans.h"
#include <cuda_runtime.h>
#include <algorithm>
#include "miss_queue.cuh"

namespace {
template<class T>
__device__ void copy_span(const char *src, char *dst, std::uint64_t n, unsigned lane)
{
    auto *out = reinterpret_cast<T *>(dst);
    auto *in = reinterpret_cast<const T *>(src);
    for (std::uint64_t i = lane; i < n / sizeof(T); i += warpSize) out[i] = in[i];
}

template<bool absolute>
__global__ void copy_kernel(const char *src, char *dst, const ByteSpan *plan, std::size_t count)
{
    const unsigned lane = threadIdx.x % warpSize;
    const auto warp = (blockIdx.x * blockDim.x + threadIdx.x) / warpSize;
    for (std::size_t i = warp; i < count; i += gridDim.x * blockDim.x / warpSize) {
        const ByteSpan span = plan[i];
        const char *in = src + span.source;
        char *out = absolute ? reinterpret_cast<char *>(span.destination) : dst + span.destination;
        const auto alignment = reinterpret_cast<std::uintptr_t>(in) |
                               reinterpret_cast<std::uintptr_t>(out) | span.size;
        if (!(alignment & 15)) copy_span<uint4>(in, out, span.size, lane);
        else if (!(alignment & 3)) copy_span<unsigned>(in, out, span.size, lane);
        else copy_span<char>(in, out, span.size, lane);
    }
}
}

extern "C" int hisparse_copy_device(const void *source, void *destination,
                                    const ByteSpan *plan, std::size_t count, cudaStream_t stream)
{
    if (!count) return cudaSuccess;
    const int blocks = static_cast<int>(std::min<std::size_t>(1 + (count - 1) / 8, 65535));
    copy_kernel<false><<<blocks, 256, 0, stream>>>(static_cast<const char *>(source),
            static_cast<char *>(destination), plan, count);
    return cudaGetLastError();
}

extern "C" int hisparse_pinned_alias(const void *host, void **alias)
{
    cudaPointerAttributes attrs{};
    const auto status = cudaPointerGetAttributes(&attrs, host);
    if (status != cudaSuccess) return status;
    if (attrs.type != cudaMemoryTypeHost || !attrs.devicePointer) return cudaErrorInvalidValue;
    *alias = attrs.devicePointer;
    return cudaSuccess;
}

extern "C" int hisparse_scatter_pinned(const void *alias, const ByteSpan *plan,
                                       std::size_t count, cudaStream_t stream)
{
    if (!count) return cudaSuccess;
    const int blocks = static_cast<int>(std::min<std::size_t>(1 + (count - 1) / 8, 65535));
    copy_kernel<true><<<blocks, 256, 0, stream>>>(static_cast<const char *>(alias),
            nullptr, plan, count);
    return cudaGetLastError();
}

extern "C" int hisparse_map_host(void *host, std::size_t bytes, int readonly, void **device)
{
    int ord = 0, supported = 0;
    auto status = cudaGetDevice(&ord);
    if (status != cudaSuccess) return status;
    status = cudaDeviceGetAttribute(&supported, cudaDevAttrCanMapHostMemory, ord);
    if (status != cudaSuccess) return status;
    if (!supported) return -1;
    status = cudaHostRegister(host, bytes, cudaHostRegisterMapped |
                              (readonly ? cudaHostRegisterReadOnly : 0));
    if (status == cudaErrorNotSupported || status == cudaErrorInvalidValue ||
        status == cudaErrorMemoryAllocation || status == cudaErrorNotPermitted ||
        status == cudaErrorHostMemoryAlreadyRegistered) {
        (void)cudaGetLastError();
        return -1;
    }
    if (status != cudaSuccess) return status;
    status = cudaHostGetDevicePointer(device, host, 0);
    if (status != cudaSuccess) {
        auto cleanup = cudaHostUnregister(host);
        if (cleanup != cudaSuccess) return -2;
        if (status == cudaErrorNotSupported || status == cudaErrorInvalidValue) {
            (void)cudaGetLastError();
            return -1;
        }
    }
    return status;
}

extern "C" int hisparse_unmap_host(void *host) { return cudaHostUnregister(host); }

#if __CUDACC_VER_MAJOR__ >= 12
namespace {
struct MappedSource {
    std::uint64_t host;
    std::uint64_t offset;
    std::uint64_t destination;
    std::uint64_t size;
};

template <int N>
struct InlinePlan {
    ByteSpan spans[N];
};

template <int N>
__global__ void gather_inline(const __grid_constant__ InlinePlan<N> plan, unsigned count)
{
    const unsigned lane = threadIdx.x % warpSize;
    const unsigned warp = (blockIdx.x * blockDim.x + threadIdx.x) / warpSize;
    if (warp >= count) return;
    const auto s = plan.spans[warp];
    auto *in = reinterpret_cast<const char *>(s.source);
    auto *out = reinterpret_cast<char *>(s.destination);
    const auto alignment = s.source | s.destination | s.size;
    if (!(alignment & 15)) copy_span<uint4>(in, out, s.size, lane);
    else if (!(alignment & 3)) copy_span<unsigned>(in, out, s.size, lane);
    else copy_span<char>(in, out, s.size, lane);
}

template <int N>
int launch_mapped(const MappedSource *input, unsigned count, cudaStream_t stream)
{
    InlinePlan<N> plan{};
    std::uint64_t previous = 0, alias = 0;
    for (unsigned i = 0; i < count; ++i) {
        const auto s = input[i];
        if (i == 0 || previous != s.host) {
            cudaPointerAttributes attrs{};
            const auto status = cudaPointerGetAttributes(&attrs, reinterpret_cast<const void *>(s.host));
            if (status != cudaSuccess) return status;
            if (attrs.type != cudaMemoryTypeHost || attrs.devicePointer == nullptr) return -1;
            previous = s.host;
            alias = reinterpret_cast<std::uint64_t>(attrs.devicePointer);
        }
        plan.spans[i] = {alias + s.offset, s.destination, s.size};
    }
    gather_inline<<<(count + 3) / 4, 128, 0, stream>>>(plan, count);
    return cudaGetLastError();
}
}

// A negative result is a pre-launch decline. Any positive error requires a drain.
extern "C" int hisparse_gather_uva(const void *input, unsigned count, cudaStream_t stream)
{
    const auto *plan = static_cast<const MappedSource *>(input);
    if (!count || count > 128 || !plan) return -1;
    if (count <= 8) return launch_mapped<8>(plan, count, stream);
    if (count <= 32) return launch_mapped<32>(plan, count, stream);
    return launch_mapped<128>(plan, count, stream);
}
#endif
