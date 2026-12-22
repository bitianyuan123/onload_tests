#pragma once

#include "urma_host_cache.h"

#ifdef __cplusplus
extern "C" {
#endif

enum { HSO_LAB_HELLO_BYTES = 128, HSO_LAB_LOCAL = 0, HSO_LAB_READ = 1, HSO_LAB_WRITE = 2 };

/* Serialize control calls on each endpoint. Exchange hello and segment credentials only
 * over an authenticated private channel. A connected lane has one submitting/polling owner. */
int hso_lab_open(const char *device, uint32_t eid_index, uint32_t depth, uint32_t max_sge,
                 void **handle, uint8_t *local_info);
int hso_lab_connect(void *handle, const uint8_t *peer_info);
int hso_lab_connect_tp(void *handle, const uint8_t *peer_info, uint32_t use_ctp);
const hso_urma_lane *hso_lab_lane(void *handle);

/* Every non-null output handle needs release, including on provider validation failure.
 * Revoke only after both peers have quiesced. WRITE grants also permit READ on UDMA. */
int hso_lab_register(void *handle, uint64_t address, uint64_t size, uint32_t token, uint32_t kind,
                     hso_urma_host_segment *wire, urma_target_seg_t **seg);
int hso_lab_import(void *handle, const hso_urma_host_segment *wire, uint32_t kind, urma_target_seg_t **seg);
int hso_lab_release_segment(urma_target_seg_t *seg, int imported);
int hso_lab_close(void *handle);

#ifdef HISPARSE_WITH_LAB_BONDING
uint32_t hso_lab_bonding_abi(void);
int hso_lab_open_bonding(const char *device, uint32_t eid_index, uint32_t depth, uint32_t max_sge,
                         uint32_t priority, void **handle, uint8_t *local_info);
int hso_lab_export_jetty(void *handle, void *out, uint32_t capacity, uint32_t *size);
int hso_lab_import_jetty(void *handle, const uint8_t *hello, urma_rjetty_t *peer, uint32_t size);
int hso_lab_export_read(urma_target_seg_t *local, const hso_urma_host_segment *grant,
                        void *out, uint32_t capacity, uint32_t *size);
int hso_lab_import_read(void *handle, const hso_urma_host_segment *grant, urma_seg_t *desc,
                        uint32_t size, urma_target_seg_t **result);
#endif

#ifdef __cplusplus
}
#endif
