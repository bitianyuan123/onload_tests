// SPDX-License-Identifier: Apache-2.0
// Diagnostic only. Both variants use the same provider queue, WR list and CQ logic.
#ifdef HS_ENABLE_PROVIDER
#include "urma_provider.h"
static urma_status_t (*post_list)(urma_jetty_t *, urma_jfs_wr_t *, urma_jfs_wr_t **) = urma_post_jetty_send_wr;
static int (*poll_cq)(urma_jfc_t *, int, urma_cr_t *) = urma_poll_jfc;

static void use_provider(perftest_context_t *ctx, unsigned n)
{
    urma_context_t *c = ctx->urma_ctx;
    if (!c || !c->dev || strncmp(c->dev->name, "udma", 4) || !c->ops ||
        !c->ops->post_jetty_send_wr || !c->ops->poll_jfc) fail("provider_ops", 0, 0);
    for (unsigned i = 0; i < n; ++i) {
        if (ctx->jetty[i]->urma_ctx != c || ctx->jfc_s[i]->urma_ctx != c)
            fail("provider_context", 0, i);
    }
    post_list = c->ops->post_jetty_send_wr;
    poll_cq = c->ops->poll_jfc;
}
#else
#define post_list urma_post_jetty_send_wr
#define poll_cq urma_poll_jfc
#endif
