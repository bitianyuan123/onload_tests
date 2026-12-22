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
