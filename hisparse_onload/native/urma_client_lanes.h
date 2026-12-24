#pragma once

#include "urma_writes.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    char device[64];
    uint8_t local_eid[16], peer_eid[16];
    uint32_t check_local, eid_index, peer_uasid, jetty_id, jetty_token, local_token;
    uint32_t max_wr_bytes, depth, max_sge, priority, fill, init_urma;
} hso_client_config;

typedef struct {
    void *handle;
    urma_context_t *context;
    hso_urma_lane *lane, *fill;
} hso_client_rail;

/* One local context per rail. Close only after all registrations and CQs have drained. */
int hso_urma_client_open(const hso_client_config *config, hso_client_rail *rail);
int hso_urma_client_close(hso_client_rail *rail);

#ifdef __cplusplus
}
#endif
