#pragma once

#include <urma_api.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    urma_jetty_t *send;
    urma_target_jetty_t *peer;
    urma_jfc_t *cq;
    uint32_t max_write_bytes;
    uint32_t max_src_sge;
} hso_urma_lane;

/* Constructed by the authenticated endpoint, relative to its own registered/imported segment. */
typedef struct {
    urma_target_seg_t *segment;
    uint64_t offset;
    uint64_t size;
} hso_urma_slice;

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

enum { HSO_URMA_POST_UNKNOWN = 1, HSO_URMA_POLL_BATCH = 16, HSO_URMA_MAX_SRC_SGE = UINT8_MAX };

/* 0: posted. Negative errno: rejected before post. Positive: acceptance unknown.
 * All handles and allocations must stay live until the endpoint confirms drain.
 * provider_status, if supplied, receives the unmodified URMA post status. */
int hso_urma_post_write(const hso_urma_lane *lane, const hso_urma_slice *source,
                        const hso_urma_slice *destination, uint64_t dst_offset,
                        const hso_urma_range *src_sges, uint32_t count, uint64_t wr_id,
                        int *provider_status);

/* Nonblocking. Returns up to min(capacity, HSO_URMA_POLL_BATCH) CQEs or a negative error.
 * A single dispatcher must own the JFC. Route send WRs by local_id and wr_id.
 * Transport completions alone do not establish CUDA consumer visibility. */
int hso_urma_poll(const hso_urma_lane *lane, hso_urma_cqe *events, uint32_t capacity);

#ifdef __cplusplus
}
#endif
