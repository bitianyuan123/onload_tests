#pragma once

#include <urma_api.h>
#include "urma_io.h"

#ifdef __cplusplus
extern "C" {
#endif

struct hso_urma_lane {
    urma_jetty_t *send;
    urma_target_jetty_t *peer;
    urma_jfc_t *cq;
    uint32_t max_write_bytes;
    uint32_t max_src_sge;
};

/* Constructed by the authenticated endpoint, relative to its own registered/imported segment. */
struct hso_urma_slice {
    urma_target_seg_t *segment;
    uint64_t offset;
    uint64_t size;
};

/* 0: posted. Negative errno: rejected before post. Positive: acceptance unknown.
 * All handles and allocations must stay live until the endpoint confirms drain.
 * provider_status, if supplied, receives the unmodified URMA post status. */
int hso_urma_post_write(const hso_urma_lane *lane, const hso_urma_slice *source,
                        const hso_urma_slice *destination, uint64_t dst_offset,
                        const hso_urma_range *src_sges, uint32_t count, uint64_t wr_id,
                        int *provider_status);

/* Validate the full list before posting. Only an unambiguous bad_wr identifies a rejected suffix. */
int hso_urma_post_chain(const hso_urma_lane *lane, const hso_urma_slice *source,
                        const hso_urma_slice *destination, const hso_urma_write *writes, uint32_t count,
                        const hso_urma_range *src_sges, uint32_t range_count, uint32_t *accepted,
                        int *provider_status);

typedef struct {
    uint64_t post_ns, poll_ns;
    uint32_t accepted, polls, completed;
    int32_t provider_status;
    hso_urma_cqe completion;
} hso_urma_append_result;

/* Exclusive CQ. A successful post with completed=0 must be polled, never reposted. */
int hso_urma_append_one(const hso_urma_binding *binding, uint64_t src_offset, uint64_t dst_offset,
                        uint64_t length, uint64_t wr_id, uint32_t spins, hso_urma_append_result *result);

/* One authorized local slice per source SGE, all on one connection and one target grant. */
int hso_urma_post_vector_chain(const hso_urma_lane *lane, const hso_urma_slice *const *sources,
                        const hso_urma_slice *destination, const hso_urma_write *writes, uint32_t count,
                        const hso_urma_range *src_sges, uint32_t range_count, uint32_t *accepted,
                        int *provider_status);

/* One contiguous imported source per READ. Split source gaps into separate WRs.
 * The lane's two limits describe bytes per WR and local SGE count for this direction. */
int hso_urma_post_read_chain(const hso_urma_lane *lane, const hso_urma_slice *source,
                             const hso_urma_slice *destination, const hso_urma_read *reads, uint32_t count,
                             const hso_urma_range *dst_sges, uint32_t range_count, uint32_t *accepted,
                             int *provider_status);

/* One imported read-only slice per WR. A list can span multiple authorized objects. */
int hso_urma_post_read_vector_chain(const hso_urma_lane *lane, const hso_urma_slice *const *sources,
                             const hso_urma_slice *destination, const hso_urma_read *reads, uint32_t count,
                             const hso_urma_range *dst_sges, uint32_t range_count, uint32_t *accepted,
                             int *provider_status);

/* Each queue owns space for capacity events. Stop spinning after any non-empty sweep. */
int hso_urma_poll_many(hso_urma_poll_queue *queues, uint32_t count, uint32_t capacity,
                       uint32_t spin_polls, uint32_t *sweeps);

/* Nonblocking. Returns up to min(capacity, HSO_URMA_POLL_BATCH) CQEs or a negative error.
 * A single dispatcher must own the JFC. Route send WRs by local_id and wr_id.
 * Transport completions alone do not establish CUDA consumer visibility. */
int hso_urma_poll(const hso_urma_lane *lane, hso_urma_cqe *events, uint32_t capacity);

#ifdef __cplusplus
}
#endif
