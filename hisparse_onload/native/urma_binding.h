#pragma once

#include "urma_writes.h"

#define HSO_URMA_BINDING_CAPSULE "hisparse_onload.urma_binding.v1"

/* The capsule issuer holds these scoped resources for the lifetime of the group. */
typedef struct {
    const hso_urma_lane *lane;
    const hso_urma_slice *source;
    const hso_urma_slice *destination;
    uint32_t local_jetty_id;
} hso_urma_binding;

#ifdef __cplusplus
extern "C" {
#endif

int hso_urma_validate_bindings(const hso_urma_binding *const *bindings, uint32_t count,
                               uint64_t source_size, uint64_t destination_size);

/* Flattened by rail. Each view contains the exact local VA and length of its leased source. */
int hso_urma_validate_routed_bindings(const hso_urma_binding *const *bindings, const hso_urma_range *views,
                                      const uint32_t *counts, uint32_t rails, uint32_t total,
                                      uint64_t destination_size);

#ifdef __cplusplus
}
#endif
