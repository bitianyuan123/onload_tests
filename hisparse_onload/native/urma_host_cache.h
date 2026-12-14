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
int hso_urma_unregister_host_cache(urma_target_seg_t *seg);
int hso_urma_bind_host_slot(const hso_urma_lane *lane, uint64_t source_va, uint64_t size,
                            const hso_urma_slice *borrowed_source, const hso_urma_host_segment *wire,
                            uint64_t offset, hso_urma_binding **result);
int hso_urma_release_host_slot(hso_urma_binding *binding);
void hso_urma_coherent_cpu_acquire(void);

#ifdef __cplusplus
}
#endif
