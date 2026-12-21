#include <cuda_runtime.h>
#include <cstdint>

namespace {
__global__ void translate(const int *slots, int *physical, int base, uint32_t *audit,
                          uint32_t *log, unsigned capacity) {
    const int i = threadIdx.x;
    const int slot = slots[i];
    const int failures = __syncthreads_count(static_cast<unsigned>(slot) > 512u);
    if (!failures) physical[i] = slot + base;
    if (i != 0) return;
    if (failures && audit[0]) {
        audit[0] = 0;
        audit[2] = 8;
    }
    if (log) {
        const unsigned n = log[0];
        if (n >= capacity) {
            audit[0] = 0;
            audit[2] = 9;
            return;
        }
        for (int j = 0; j < 8; ++j) log[8*(n+1)+j] = audit[j];
        log[0] = n + 1;
    }
}
}

extern "C" int hisparse_lab_indices(const int *slots, int *physical, int base, uint32_t *audit,
                                     uint32_t *log, unsigned capacity, cudaStream_t stream) {
    if (!slots || !physical || !audit || (base != 0 && base != 64) || !log || !capacity)
        return cudaErrorInvalidValue;
    translate<<<1, 512, 0, stream>>>(slots, physical, base, audit, log, capacity);
    return int(cudaGetLastError());
}
