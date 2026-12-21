#pragma once

#include "urma_writes.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    uint64_t src_offset, dst_offset, length;
    uint32_t source_index, reserved;
} hso_lab_range;

enum hso_lab_counter {
    HSO_LAB_WRS, HSO_LAB_SGES, HSO_LAB_POSTS, HSO_LAB_POLLS, HSO_LAB_EMPTY_POLLS,
    HSO_LAB_CQES, HSO_LAB_BATCHES, HSO_LAB_BYTES, HSO_LAB_PEAK, HSO_LAB_ZERO_LEN,
    HSO_LAB_POST_NS, HSO_LAB_POLL_NS, HSO_LAB_COUNTERS
};

/* Exclusive jetty and JFC. A positive errno requires quarantine of the endpoint,
 * source leases and destination until a separate drain is proven. A negative
 * errno indicates no accepted WR remains outstanding. No GPU visibility implied. */
int hso_lab_transfer(const hso_urma_lane *lane, uint32_t read_op, const hso_urma_slice *sources,
                     uint32_t source_count, const hso_urma_slice *destination,
                     const hso_lab_range *ranges, uint32_t count, uint32_t depth,
                     uint32_t chain, uint32_t cq_batch, uint32_t max_sge, uint32_t timeout_ms,
                     uint64_t *stats);

/* Native-endian uint32 rows [source_index, src_offset, dst_offset, length].
 * The destination must be compact from byte 0. Input must remain immutable until return. */
int hso_lab_transfer_compact(const hso_urma_lane *lane, uint32_t read_op, const hso_urma_slice *sources,
                             uint32_t source_count, const hso_urma_slice *destination,
                             const uint32_t *rows, uint32_t count, uint32_t depth,
                             uint32_t chain, uint32_t cq_batch, uint32_t max_sge, uint32_t timeout_ms,
                             uint64_t *stats);

/* Optional validation time within the native call, before the first post. */
int hso_lab_transfer_compact_timed(const hso_urma_lane *lane, uint32_t read_op, const hso_urma_slice *sources,
                                   uint32_t source_count, const hso_urma_slice *destination,
                                   const uint32_t *rows, uint32_t count, uint32_t depth,
                                   uint32_t chain, uint32_t cq_batch, uint32_t max_sge, uint32_t timeout_ms,
                                   uint64_t *stats, uint64_t *validate_ns);

/* The first logical_count slices are heads. A nonzero tails[i] indexes the
 * remaining slices. Workspace belongs to the caller and must not alias input. */
typedef struct {
    const uint32_t *tails;
    uint32_t *workspace;
    uint32_t logical_count, capacity, extra_rows;
    uint64_t plan_ns;
} hso_lab_split;

int hso_lab_transfer_compact_split_timed(const hso_urma_lane *lane, uint32_t read_op,
                                         const hso_urma_slice *sources, uint32_t source_count,
                                         const hso_urma_slice *destination, const uint32_t *rows, uint32_t count,
                                         uint32_t depth, uint32_t chain, uint32_t cq_batch,
                                         uint32_t max_sge, uint32_t timeout_ms, uint64_t *stats,
                                         uint64_t *validate_ns, hso_lab_split *split);

/* Frozen 64-page history, backing objects retained by the Python session. */
typedef struct {
    const hso_urma_lane *lane;
    const hso_urma_slice *sources, *destination;
    hso_lab_split *split;
    uint64_t split_pages;
    uint32_t source_count, depth, chain, cq_batch, max_sge, timeout_ms;
    void (*acquire)(void);
} hso_lab_read_table;

int hso_lab_issuer_read(const void *table, const uint32_t *ranges, uint32_t count,
                        uint64_t selected, uint64_t *stats);

#ifdef __cplusplus
}
#endif
