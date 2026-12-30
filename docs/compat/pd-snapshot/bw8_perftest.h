// SPDX-License-Identifier: Apache-2.0
#pragma once
#ifdef HS_PERFTEST_B131
#include "urma_ubagg.h"
#include "perftest_mgmt_tcp.h"
#define HS_TARGET(c) ((c).server_ip)
#define HS_CONTROL(c) 0
#define HS_TCP(c) ((c).mgmt_type == PERFTEST_MGMT_TCP && !(c).enable_va && !(c).enable_notify)
#define HS_BOND_MODE(c) ((c).bond_mode)
#define HS_MODE_SET(c) ((c).enable_bond_mode)
#define HS_RAW(c) (!strncmp((c).dev_name, "udma", 4) && (c).bond_level == BONDP_BONDING_LEVEL_PORT)
#define HS_PT_VERSION 131
#define HS_SYNC tcp_sync_time
#else
#include "perftest_communication.h"
#define HS_TARGET(c) ((c).comm.server_ip)
#define HS_CONTROL(c) ((c).comm.sock_fd[0])
#define HS_TCP(c) 1
#define HS_BOND_MODE(c) ((c).aggr_mode)
#define HS_MODE_SET(c) ((c).enable_aggr_mode)
#define HS_RAW(c) ((c).single_path)
#define HS_PT_VERSION 89
#define HS_SYNC sync_time
#endif
#ifdef SPARSE_PEER
int mock_sync(int fd, char *tag);
#undef HS_SYNC
#define HS_SYNC mock_sync
#endif

static inline void hs_set_ds_send_cfg(perftest_config_t *cfg)
{
    cfg->sge_num = 13;
    cfg->err_timeout = 0;
    cfg->order_type = 0;
    cfg->inline_size = 0;
}
