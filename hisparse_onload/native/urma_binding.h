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
