#pragma once
#include "urma_binding.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    uint8_t eid[URMA_EID_SIZE];
    uint32_t uasid, token_id;
    uint64_t va, length;
    uint32_t attr, token;
} hso_urma_host_segment;

int hso_urma_register_host_cache(urma_context_t *ctx, uint64_t va, uint64_t size, uint32_t token,
                                 hso_urma_host_segment *wire, urma_target_seg_t **result);
int hso_urma_register_read_local(const hso_urma_lane *lane, uint64_t va, uint64_t size,
                                 urma_target_seg_t **result);
/* Pass the entire authorized user mapping. Unregister any returned handle before unmapping. */
int hso_urma_register_read_bar1(const hso_urma_lane *lane, uint64_t va, uint64_t size,
                                urma_target_seg_t **result);
int hso_urma_unregister_host_cache(urma_target_seg_t *seg);
/* All bind functions transfer any non-null result to the caller, including on error.
 * Release it with hso_urma_release_host_slot after the queue is drained. */
int hso_urma_bind_host_slot(const hso_urma_lane *lane, uint64_t source_va, uint64_t size,
                            const hso_urma_slice *borrowed_source, const hso_urma_host_segment *wire,
                            uint64_t offset, hso_urma_binding **result);
int hso_urma_bind_append_window(const hso_urma_lane *lane, uint64_t source_va, uint64_t source_size,
                                const hso_urma_slice *borrowed_source, const hso_urma_host_segment *wire,
                                uint64_t logical_bytes, hso_urma_binding **result);
/* Use only after claiming a kernel-exported BAR1 destination on this rail. */
int hso_urma_bind_gpu_slot(const hso_urma_lane *lane, uint64_t source_va, uint64_t source_size,
                           const hso_urma_slice *borrowed_source, const hso_urma_host_segment *wire,
                           uint64_t offset, uint64_t dest_size, hso_urma_binding **result);
int hso_urma_release_host_slot(hso_urma_binding *binding);
void hso_urma_coherent_cpu_acquire(void);

int hso_urma_register_read_pool(urma_context_t *ctx, uint64_t va, uint64_t size, uint32_t token,
                                hso_urma_host_segment *wire, urma_target_seg_t **result);
int hso_urma_import_read_pool(const hso_urma_lane *lane, const hso_urma_host_segment *wire,
                              urma_target_seg_t **result);
int hso_urma_unimport_read_pool(urma_target_seg_t *seg);
int hso_urma_bind_read_pool(const hso_urma_lane *lane, const hso_urma_slice *source,
                            const hso_urma_slice *destination, hso_urma_binding *binding);

#ifdef __cplusplus
}
#endif
