#pragma once

#include <stdint.h>

typedef struct hso_urma_lane hso_urma_lane;
typedef struct hso_urma_slice hso_urma_slice;

typedef struct {
    uint64_t offset;
    uint64_t length;
} hso_urma_range;

typedef struct {
    uint64_t wr_id;
    uint32_t local_id;
    uint32_t status;
    uint32_t nbytes;
    uint32_t is_send_wr;
} hso_urma_cqe;

typedef struct {
    uint64_t wr_id;
    uint64_t dst_offset;
    uint32_t count;
} hso_urma_write;

typedef struct {
    uint64_t src_offset;
    uint64_t wr_id;
    uint32_t count;
} hso_urma_read;

typedef struct {
    const hso_urma_lane *lane;
    hso_urma_cqe *events;
    uint32_t count;
} hso_urma_poll_queue;

enum {
    HSO_URMA_POST_UNKNOWN = 1, HSO_URMA_POST_PARTIAL = 2, HSO_URMA_POLL_BATCH = 16,
    HSO_URMA_MAX_SRC_SGE = UINT8_MAX, HSO_URMA_CHAIN_MAX = 32, HSO_URMA_CHAIN_SGES = 256,
    HSO_URMA_CQ_MAX = 64, HSO_URMA_SPIN_MAX = 64, HSO_URMA_MAX_READ_DST_SGE = 6
};

#define HSO_URMA_BINDING_CAPSULE "hisparse_onload.urma_binding.v1"

/* The capsule issuer holds these scoped resources for the lifetime of the group. */
typedef struct {
    const hso_urma_lane *lane;
    const hso_urma_slice *source;
    const hso_urma_slice *destination;
    uint32_t local_jetty_id;
} hso_urma_binding;
