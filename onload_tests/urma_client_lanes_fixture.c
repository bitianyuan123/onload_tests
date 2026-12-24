#include "urma_client_lanes.h"
#include <stdlib.h>
#include <string.h>

static unsigned active, init_calls, uninit_calls;
static unsigned step, reject_at, bad_peer, borrowed, fail_delete;

void mock_configure(unsigned reject, unsigned mismatch, unsigned borrow, unsigned hold)
{
    step = init_calls = uninit_calls = 0;
    reject_at = reject;
    bad_peer = mismatch;
    borrowed = borrow;
    fail_delete = hold;
}

unsigned mock_live(void) { return active; }
unsigned mock_init(void) { return init_calls; }
unsigned mock_uninit(void) { return uninit_calls; }
#ifdef HISPARSE_URMA_OWNER_FIXTURE
void *mock_owner_context(unsigned index)
{
    static urma_context_t source[2];
    if (index > 1)
        return NULL;
    source[index].uasid = 7;
    memset(source[index].eid.raw, 21 + index, URMA_EID_SIZE);
    return &source[index];
}
#else
void hso_urma_coherent_cpu_acquire(void) {}
#endif

static void *allocate(size_t bytes)
{
    if (++step == reject_at)
        return NULL;
    ++active;
    return calloc(1, bytes);
}

static urma_status_t drop(void *object)
{
    --active;
    free(object);
    return URMA_SUCCESS;
}

urma_status_t urma_init(urma_init_attr_t *attr)
{
    (void)attr;
    ++init_calls;
    return borrowed ? URMA_EEXIST : URMA_SUCCESS;
}

urma_status_t urma_uninit(void)
{
    ++uninit_calls;
    return URMA_SUCCESS;
}

urma_device_t *urma_get_device_by_name(char *name)
{
    static urma_device_t dev;
    return !strncmp(name, "udma", 4) ? &dev : NULL;
}

urma_status_t urma_query_device(urma_device_t *dev, urma_device_attr_t *attr)
{
    (void)dev;
    attr->dev_cap = (urma_device_cap_t){.max_jfs_depth = 256, .max_jfc_depth = 256, .max_jfr_depth = 64,
                                         .max_jfs_sge = 6, .max_read_size = 4096, .max_msg_size = 8192};
    return URMA_SUCCESS;
}

urma_context_t *urma_create_context(urma_device_t *dev, uint32_t index)
{
    urma_context_t *ctx = allocate(sizeof(*ctx));
    if (ctx) {
        ctx->dev = dev;
        ctx->eid_index = index;
        memset(ctx->eid.raw, index, 16);
    }
    return ctx;
}

urma_status_t urma_delete_context(urma_context_t *context) { return drop(context); }

urma_target_jetty_t *urma_import_jetty(urma_context_t *ctx, urma_rjetty_t *remote, urma_token_t *token)
{
    if (remote->trans_mode != URMA_TM_RM || remote->type != URMA_JETTY || remote->tp_type != URMA_CTP ||
        remote->flag.bs.token_policy != URMA_TOKEN_PLAIN_TEXT || token->token != 41)
        return NULL;
    urma_target_jetty_t *peer = allocate(sizeof(*peer));
    if (peer) {
        peer->urma_ctx = ctx;
        peer->trans_mode = remote->trans_mode;
        peer->id = remote->jetty_id;
        peer->id.id += bad_peer;
    }
    return peer;
}

urma_status_t urma_unimport_jetty(urma_target_jetty_t *peer) { return drop(peer); }

urma_jfce_t *urma_create_jfce(urma_context_t *ctx)
{
    (void)ctx;
    return allocate(sizeof(urma_jfce_t));
}

urma_status_t urma_delete_jfce(urma_jfce_t *event) { return drop(event); }

urma_jfc_t *urma_create_jfc(urma_context_t *ctx, urma_jfc_cfg_t *cfg)
{
    if (!cfg->jfce || !cfg->depth)
        return NULL;
    urma_jfc_t *cq = allocate(sizeof(*cq));
    if (cq)
        cq->urma_ctx = ctx;
    return cq;
}

urma_status_t urma_delete_jfc(urma_jfc_t *cq) { return drop(cq); }

urma_jfr_t *urma_create_jfr(urma_context_t *ctx, urma_jfr_cfg_t *cfg)
{
    (void)ctx;
    if (cfg->flag.bs.token_policy != URMA_TOKEN_PLAIN_TEXT || !cfg->token_value.token)
        return NULL;
    return allocate(sizeof(urma_jfr_t));
}

urma_status_t urma_delete_jfr(urma_jfr_t *recv) { return drop(recv); }

urma_jetty_t *urma_create_jetty(urma_context_t *ctx, urma_jetty_cfg_t *cfg)
{
    if (!cfg->shared.jfr || !cfg->flag.bs.share_jfr || cfg->shared.jfc != cfg->jfs_cfg.jfc)
        return NULL;
    urma_jetty_t *send = allocate(sizeof(*send));
    if (send) {
        send->urma_ctx = ctx;
        send->jetty_cfg = *cfg;
        send->jetty_id.id = step;
    }
    return send;
}

urma_status_t urma_delete_jetty(urma_jetty_t *send)
{
    if (fail_delete) {
        fail_delete = 0;
        return URMA_FAIL;
    }
    return drop(send);
}
