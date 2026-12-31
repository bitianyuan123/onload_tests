#include "spans.h"
#include "indexer_queue.cuh"
#include <cuda_runtime.h>
#include <algorithm>

namespace {
template<class T>
__device__ void copy_span(const char *src, char *dst, std::uint64_t n, unsigned lane)
{
    auto *out = reinterpret_cast<T *>(dst);
    auto *in = reinterpret_cast<const T *>(src);
    for (std::uint64_t i = lane; i < n / sizeof(T); i += warpSize) out[i] = in[i];
}

template<bool Hybrid, bool Absolute = false>
__global__ void copy_kernel(const char *src, char *dst, const ByteSpan *plan, std::size_t count,
                            const char *cold, std::size_t offset, std::size_t bytes)
{
    const unsigned lane = threadIdx.x % warpSize;
    const auto warp = (blockIdx.x * blockDim.x + threadIdx.x) / warpSize;
    for (std::size_t i = warp; i < count; i += gridDim.x * blockDim.x / warpSize) {
        const ByteSpan span = plan[i];
        const char *in = Absolute ? reinterpret_cast<const char *>(span.source) : src + span.source;
        if constexpr (Hybrid) {
            const auto relative = span.source - offset;
            if (relative < bytes && span.size <= bytes - relative) in = cold + relative;
        }
        char *out = dst + span.destination;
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
            static_cast<char *>(destination), plan, count, nullptr, 0, 0);
    return cudaGetLastError();
}

namespace {
int pinned_alias(const void *host, void **alias)
{
    cudaPointerAttributes attributes{};
    auto status = cudaPointerGetAttributes(&attributes, host);
    if (status == cudaErrorInvalidValue || status == cudaErrorNotSupported) {
        (void)cudaGetLastError();
        return -1;
    }
    if (status != cudaSuccess) return status;
    if (attributes.type != cudaMemoryTypeHost || attributes.devicePointer == nullptr) return -1;
    *alias = attributes.devicePointer;
    return 0;
}
}

// -1 is only returned before dispatch. The caller owns both pinned allocations through completion.
extern "C" int hisparse_copy_pinned(const void *source, void *destination,
                                    const ByteSpan *plan, std::size_t count, cudaStream_t stream)
{
    if (!count) return cudaSuccess;
    void *src_device = nullptr, *plan_device = nullptr;
    int status = pinned_alias(source, &src_device);
    if (status) return status;
    status = pinned_alias(plan, &plan_device);
    if (status) return status;
    return hisparse_copy_device(src_device, destination, static_cast<const ByteSpan *>(plan_device), count, stream);
}

extern "C" int hisparse_write_pinned(void *destination, const void *source,
                                     const ByteSpan *plan, std::size_t count, cudaStream_t stream)
{
    if (!count) return cudaSuccess;
    void *target = nullptr, *spans = nullptr;
    int status = pinned_alias(destination, &target);
    if (status) return status;
    status = pinned_alias(plan, &spans);
    if (status) return status;
    return hisparse_copy_device(source, target, static_cast<const ByteSpan *>(spans), count, stream);
}

// The caller owns a private alias cell per pinned allocation and CUDA device.
extern "C" int hisparse_copy_registered_reuse(void *destination, const ByteSpan *plan,
                                              std::size_t count, cudaStream_t stream, void **alias)
{
    if (!count) return cudaSuccess;
    if (!alias) return cudaErrorInvalidValue;
    if (!*alias) {
        int status = pinned_alias(plan, alias);
        if (status) return status;
    }
    const int blocks = static_cast<int>(std::min<std::size_t>(1 + (count - 1) / 8, 65535));
    copy_kernel<false, true><<<blocks, 256, 0, stream>>>(nullptr, static_cast<char *>(destination),
            static_cast<const ByteSpan *>(*alias), count, nullptr, 0, 0);
    return cudaGetLastError();
}

extern "C" int hisparse_copy_registered(void *destination, const ByteSpan *plan,
                                        std::size_t count, cudaStream_t stream)
{
    void *alias = nullptr;
    return hisparse_copy_registered_reuse(destination, plan, count, stream, &alias);
}

extern "C" int hisparse_copy_hybrid(const void *source, void *destination, const ByteSpan *plan,
                                    std::size_t count, cudaStream_t stream, void *cold,
                                    std::size_t offset, std::size_t bytes)
{
    if (!count) return cudaSuccess;
    if (!cold || !bytes || offset > SIZE_MAX - bytes) return cudaErrorInvalidValue;
    void *src_device = nullptr, *plan_device = nullptr;
    int status = pinned_alias(source, &src_device);
    if (status) return status;
    status = pinned_alias(plan, &plan_device);
    if (status) return status;
    status = cudaMemcpyAsync(cold, static_cast<const char *>(source) + offset, bytes, cudaMemcpyHostToDevice, stream);
    if (status) return status;
    const int blocks = static_cast<int>(std::min<std::size_t>(1 + (count - 1) / 8, 65535));
    copy_kernel<true><<<blocks, 256, 0, stream>>>(static_cast<const char *>(src_device),
            static_cast<char *>(destination), static_cast<const ByteSpan *>(plan_device), count,
            static_cast<const char *>(cold), offset, bytes);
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
