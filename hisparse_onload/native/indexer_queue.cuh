#pragma once
#include <cuda_runtime.h>

extern "C" int hisparse_queue_alias(void *host, void **device)
{
    return cudaHostGetDevicePointer(device, host, 0);
}

namespace {
__device__ long long index_value(const void *base, size_t i, bool wide)
{
    return wide ? static_cast<const long long *>(base)[i] : static_cast<const int *>(base)[i];
}

__global__ void export_index(const void *src, const int *dst, const int *counts, const void *slots,
                             const void *states, longlong2 *mail, int flags, int state_count,
                             int width, int pitch, long long src_stride, long long dst_stride)
{
    const int b = blockIdx.x;
    longlong2 *out = mail + size_t(b) * pitch;
    int n = counts[b];
    if (n < 0 || n > width) {
        if (!threadIdx.x) out[0] = make_longlong2(-1, 0);
        return;
    }
    if (!threadIdx.x) {
        long long key = slots && n ? index_value(slots, b, flags & 2) : b;
        if (states && n) {
            if (key < 0 || key >= state_count) {
                out[0] = make_longlong2(-2, 0);
                return;
            }
            key = index_value(states, key, flags & 4);
        }
        out[0] = make_longlong2(n, key);
    }
    for (int i = threadIdx.x; i < n; i += blockDim.x)
        out[1 + i] = make_longlong2(index_value(src, b * src_stride + i, flags & 1), dst[b * dst_stride + i]);
}
}

extern "C" int hisparse_export_index(const void *src, const int *dst, const int *counts, const void *slots,
                                      const void *states, longlong2 *out, int flags, int state_count,
                                      int batch, int width, int pitch, long long src_stride,
                                      long long dst_stride, cudaStream_t stream)
{
    if (!src || !dst || !counts || !out || batch < 1 || width < 1 || pitch <= width ||
        src_stride < width || dst_stride < width || (states && !slots)) return cudaErrorInvalidValue;
    export_index<<<batch, 128, 0, stream>>>(src, dst, counts, slots, states, out, flags, state_count,
                                            width, pitch, src_stride, dst_stride);
    return cudaGetLastError();
}
