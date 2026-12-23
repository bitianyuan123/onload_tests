#pragma once
#include <cuda_runtime.h>
#include <climits>

namespace {
__global__ void compact_misses(const int2 *plan, const int2 *limits, int *tags, int *claims, int2 *out,
                               int layers, int layer, int hot, int k, int pitch)
{
    const int b = blockIdx.x;
    const int t = threadIdx.x;
    const int2 binding = limits[b];
    auto *resident = tags + (static_cast<size_t>(binding.x) * layers + layer) * hot;
    int *owner = claims + static_cast<size_t>(b) * hot;
    const auto *in = plan + static_cast<size_t>(b) * k;
    auto *queue = out + static_cast<size_t>(b) * pitch;
    __shared__ int error, total, offsets[8];
    if (!t) error = total = 0;
    __syncthreads();
    for (int i = t; i < k; i += 256) {
        const int2 v = in[i];
        if (static_cast<unsigned>(v.y) >= hot || static_cast<unsigned>(v.x) >= binding.y)
            atomicOr(&error, 1);
        else atomicMin(owner + v.y, i);
    }
    __syncthreads();
    if (error) {
        if (!t) queue[0] = make_int2(0, error);
        return;
    }
    for (int i = t; i < k; i += 256) {
        const int2 v = in[i];
        if (in[owner[v.y]].x != v.x) atomicOr(&error, 2);
    }
    __syncthreads();
    if (error) {
        if (!t) queue[0] = make_int2(0, error);
        return;
    }
    for (int base = 0; base < k; base += 256) {
        const int i = base + t;
        const int2 v = i < k ? in[i] : make_int2(0, 0);
        bool winner = i < k && owner[v.y] == i;
        bool miss = winner && resident[v.y] != v.x;
        const unsigned mask = __ballot_sync(0xffffffff, miss);
        const int warp = t / 32;
        if (!(t % 32)) offsets[warp] = __popc(mask);
        __syncthreads();
        if (!t) {
            for (int w = 0; w < 8; ++w) {
                int n = offsets[w];
                offsets[w] = total;
                total += n;
            }
        }
        __syncthreads();
        if (miss) {
            queue[1 + offsets[warp] + __popc(mask & ((1u << (t % 32)) - 1))] = v;
            resident[v.y] = v.x;
        }
        __syncthreads();
    }
    for (int i = t; i < k; i += 256) atomicExch(owner + in[i].y, INT_MAX);
    if (!t) queue[0] = make_int2(total, 0);
}
}

extern "C" int hisparse_queue_alias(void *host, void **device)
{
    return cudaHostGetDevicePointer(device, host, 0);
}

extern "C" int hisparse_queue_misses(const int2 *plan, const int2 *limits, int *tags, int *claims,
                                    int2 *out, int layers, int layer, int hot, int batch, int k,
                                    int pitch, cudaStream_t stream)
{
    if (!plan || !limits || !tags || !claims || !out || layer < 0 || layer >= layers ||
        hot < 1 || batch < 1 || k < 1 || k > 65536 || pitch <= k) return cudaErrorInvalidValue;
    compact_misses<<<batch, 256, 0, stream>>>(plan, limits, tags, claims, out, layers, layer, hot, k, pitch);
    return cudaGetLastError();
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
