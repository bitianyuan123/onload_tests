#include "urma_client_lanes.h"

#include <errno.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    hso_urma_lane lane;
    urma_jfr_t *receive;
    urma_jfce_t *event;
} client_queue;

typedef struct {
    client_queue foreground, fill;
    urma_target_jetty_t *peer;
    bool managed;
} client_rail;

static pthread_mutex_t runtime_lock = PTHREAD_MUTEX_INITIALIZER;
static unsigned runtime_users;
static bool runtime_owned, runtime_failed;

static int enter_runtime(void)
{
    int rc = 0;
    pthread_mutex_lock(&runtime_lock);
    if (runtime_failed) {
        rc = -EIO;
    } else if (!runtime_users) {
        urma_init_attr_t attributes = {0};
        urma_status_t status = urma_init(&attributes);
        /* B089 returns EEXIST for a runtime already owned by the embedding process. */
        if (status != URMA_SUCCESS && status != URMA_EEXIST)
            rc = -ENODEV;
        runtime_owned = status == URMA_SUCCESS;
    }
    if (!rc)
        ++runtime_users;
    pthread_mutex_unlock(&runtime_lock);
    return rc;
}

static int leave_runtime(void)
{
    int rc = 0;
    pthread_mutex_lock(&runtime_lock);
    if (runtime_users == 1 && runtime_owned && urma_uninit() != URMA_SUCCESS) {
        runtime_failed = true;
        rc = -EIO;
    } else {
        --runtime_users;
    }
    pthread_mutex_unlock(&runtime_lock);
    return rc;
}

static int create_queue(const hso_client_config *cfg, client_queue *queue, urma_context_t *ctx,
                        urma_target_jetty_t *peer)
{
    queue->event = urma_create_jfce(ctx);
    if (!queue->event)
        return -ENOSPC;
    urma_jfc_cfg_t completion = {.depth = cfg->depth, .jfce = queue->event};
    hso_urma_lane *lane = &queue->lane;
    lane->cq = urma_create_jfc(ctx, &completion);
    if (!lane->cq)
        return -ENOSPC;
    urma_jfr_cfg_t receive = {.depth = 64, .max_sge = 1, .trans_mode = URMA_TM_RM,
                              .min_rnr_timer = URMA_TYPICAL_MIN_RNR_TIMER, .jfc = lane->cq,
                              .token_value = {.token = cfg->local_token}};
    receive.flag.bs.token_policy = URMA_TOKEN_PLAIN_TEXT;
    queue->receive = urma_create_jfr(ctx, &receive);
    if (!queue->receive)
        return -ENOSPC;
    urma_jetty_cfg_t send = {0};
    send.flag.bs.share_jfr = URMA_SHARE_JFR;
    send.shared.jfr = queue->receive;
    send.shared.jfc = lane->cq;
    send.jfs_cfg = (urma_jfs_cfg_t){.depth = cfg->depth, .trans_mode = URMA_TM_RM,
                                    .priority = cfg->priority, .max_sge = cfg->max_sge, .max_rsge = 1,
                                    .jfc = lane->cq, .rnr_retry = URMA_TYPICAL_RNR_RETRY};
    lane->send = urma_create_jetty(ctx, &send);
    if (!lane->send)
        return -ENOSPC;
    const urma_jfs_cfg_t *actual = &lane->send->jetty_cfg.jfs_cfg;
    if (actual->jfc != lane->cq || actual->trans_mode != URMA_TM_RM || lane->send->urma_ctx != ctx ||
        lane->cq->urma_ctx != ctx || !lane->send->jetty_id.id || actual->depth < cfg->depth ||
        actual->max_sge < cfg->max_sge)
        return -EPROTO;
    lane->peer = peer;
    lane->max_write_bytes = cfg->max_wr_bytes;
    lane->max_src_sge = cfg->max_sge;
    return 0;
}

static int delete_queue(client_queue *queue)
{
    if (queue->lane.send && urma_delete_jetty(queue->lane.send) != URMA_SUCCESS)
        return -EIO;
    queue->lane.send = NULL;
    if (queue->receive && urma_delete_jfr(queue->receive) != URMA_SUCCESS)
        return -EIO;
    queue->receive = NULL;
    if (queue->lane.cq && urma_delete_jfc(queue->lane.cq) != URMA_SUCCESS)
        return -EIO;
    queue->lane.cq = NULL;
    if (queue->event && urma_delete_jfce(queue->event) != URMA_SUCCESS)
        return -EIO;
    queue->event = NULL;
    return 0;
}

int hso_urma_client_close(hso_client_rail *rail)
{
    if (!rail)
        return -EINVAL;
    client_rail *owner = rail->handle;
    if (!owner)
        return 0;
    if (delete_queue(&owner->fill) || delete_queue(&owner->foreground))
        return -EIO;
    rail->lane = rail->fill = NULL;
    if (owner->peer && urma_unimport_jetty(owner->peer) != URMA_SUCCESS)
        return -EIO;
    owner->peer = NULL;
    if (rail->context && urma_delete_context(rail->context) != URMA_SUCCESS)
        return -EIO;
    rail->context = NULL;
    if (owner->managed && leave_runtime())
        return -EIO;
    free(owner);
    rail->handle = NULL;
    return 0;
}

static int connect_rail(const hso_client_config *cfg, hso_client_rail *rail)
{
    client_rail *owner = rail->handle;
    if (cfg->init_urma) {
        int rc = enter_runtime();
        if (rc)
            return rc;
        owner->managed = true;
    }
    char device_name[sizeof(cfg->device)];
    memcpy(device_name, cfg->device, sizeof(device_name));
    urma_device_t *dev = urma_get_device_by_name(device_name);
    urma_device_attr_t attrs = {0};
    if (!dev || urma_query_device(dev, &attrs) != URMA_SUCCESS)
        return -ENODEV;
    const urma_device_cap_t *cap = &attrs.dev_cap;
    if (cap->max_jfs_depth < cfg->depth || cap->max_jfc_depth < cfg->depth || cap->max_jfr_depth < 64 ||
        cap->max_jfs_sge < cfg->max_sge || (cap->max_read_size && cfg->max_wr_bytes > cap->max_read_size) ||
        (cap->max_msg_size && cfg->max_wr_bytes > cap->max_msg_size))
        return -E2BIG;
    rail->context = urma_create_context(dev, cfg->eid_index);
    if (!rail->context)
        return -EADDRNOTAVAIL;
    if (rail->context->eid_index != cfg->eid_index ||
        (cfg->check_local && memcmp(rail->context->eid.raw, cfg->local_eid, URMA_EID_SIZE)))
        return -EXDEV;

    urma_rjetty_t remote = {.trans_mode = URMA_TM_RM, .type = URMA_JETTY, .tp_type = URMA_CTP};
    remote.flag.bs.token_policy = URMA_TOKEN_PLAIN_TEXT;
    remote.jetty_id.uasid = cfg->peer_uasid;
    remote.jetty_id.id = cfg->jetty_id;
    memcpy(remote.jetty_id.eid.raw, cfg->peer_eid, URMA_EID_SIZE);
    urma_token_t token = {.token = cfg->jetty_token};
    owner->peer = urma_import_jetty(rail->context, &remote, &token);
    if (!owner->peer)
        return -ECONNREFUSED;
    const urma_target_jetty_t *peer = owner->peer;
    if (peer->urma_ctx != rail->context || peer->trans_mode != URMA_TM_RM ||
        peer->id.id != cfg->jetty_id || peer->id.uasid != cfg->peer_uasid ||
        memcmp(peer->id.eid.raw, cfg->peer_eid, URMA_EID_SIZE))
        return -EPROTO;
    int rc = create_queue(cfg, &owner->foreground, rail->context, owner->peer);
    if (rc)
        return rc;
    rail->lane = &owner->foreground.lane;
    if (cfg->fill) {
        rc = create_queue(cfg, &owner->fill, rail->context, owner->peer);
        if (rc)
            return rc;
        rail->fill = &owner->fill.lane;
    }
    return 0;
}

int hso_urma_client_open(const hso_client_config *cfg, hso_client_rail *rail)
{
    if (!cfg || !rail || rail->handle || !cfg->device[0] || !memchr(cfg->device, 0, sizeof(cfg->device)) ||
        !cfg->jetty_id || !cfg->jetty_token || !cfg->local_token || !cfg->depth || !cfg->max_wr_bytes ||
        !cfg->max_sge || cfg->max_sge > HSO_URMA_MAX_READ_DST_SGE || cfg->priority > 15 ||
        cfg->check_local > 1 || cfg->init_urma > 1 || cfg->fill > 1)
        return -EINVAL;
    *rail = (hso_client_rail){.handle = calloc(1, sizeof(client_rail))};
    if (!rail->handle)
        return -ENOMEM;
    int rc = connect_rail(cfg, rail);
    if (rc && hso_urma_client_close(rail))
        return -EIO;
    return rc;
}
