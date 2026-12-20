#pragma once

#include "urma_binding.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    uint32_t read, segments, segment_bytes, gap_bytes;
    uint32_t depth, sge, chain, cq_batch, timeout_ms, verified_zero_write;
} hso_urma_probe_config;

typedef struct {
    uint64_t submit_ns, total_ns, polls, empty_polls;
    uint32_t posts, accepted, completions, windows, uncertain, zero_length;
    int32_t provider_status;
} hso_urma_probe_sample;

/* One isolated batch on a dedicated, empty CQ. Never release mappings on an uncertain result. */
int hso_urma_post_probe(const hso_urma_binding *binding, const hso_urma_probe_config *cfg,
                        uint64_t first_id, hso_urma_probe_sample *sample);

#ifdef __cplusplus
}
#endif
