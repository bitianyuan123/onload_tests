/* In-process CPU test only. Both endpoints are owned by the same test process. */
#include "lab_endpoint.h"
#include <assert.h>
#include <string.h>

int hso_lab_mock_only(void) { return 1; }

static urma_cr_t events[128];
static unsigned count;

urma_status_t urma_post_jetty_send_wr(urma_jetty_t *jetty, urma_jfs_wr_t *wr, urma_jfs_wr_t **bad)
{
    *bad = NULL;
    for (; wr; wr = wr->next) {
        bool read = wr->opcode == URMA_OPC_READ;
        const urma_sg_t *remote = read ? &wr->rw.src : &wr->rw.dst;
        const urma_sg_t *local = read ? &wr->rw.dst : &wr->rw.src;
        assert(remote->num_sge == 1 && local->num_sge > 0 && count < 128);
        uint32_t length = 0;
        for (uint32_t i = 0; i < local->num_sge; ++i) {
            urma_sge_t *s = local->sge + i;
            assert(s->len && s->len <= remote->sge->len - length);
            void *r = (void *)(uintptr_t)(remote->sge->addr + length);
            void *l = (void *)(uintptr_t)s->addr;
            memcpy(read ? l : r, read ? r : l, s->len);
            length += s->len;
        }
        assert(remote->sge->len == length);
        events[count++] = (urma_cr_t){.flag.bs.jetty = 1, .local_id = jetty->jetty_id.id,
            .user_ctx = wr->user_ctx, .completion_len = length, .status = URMA_CR_SUCCESS};
    }
    return URMA_SUCCESS;
}

int urma_poll_jfc(urma_jfc_t *jfc, int limit, urma_cr_t *out)
{
    assert(jfc && limit > 0);
    int n = 0;
    while (n < limit && count)
        out[n++] = events[--count];
    return n;
}
