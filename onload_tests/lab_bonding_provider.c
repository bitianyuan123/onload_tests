/* CPU fixture. Exercise descriptors with nonzero, provider-specific suffixes. */
#include "lab_endpoint.h"
#include <assert.h>
#include <stdlib.h>
#include <string.h>

static void *context(size_t header, uint32_t size, const char *marker)
{
    assert(size > header + sizeof(uint32_t) + 5);
    char *data = calloc(1, size);
    assert(data);
    uint32_t len = size - header - sizeof(uint32_t);
    memcpy(data + header, &len, sizeof(len));
    memcpy(data + header + sizeof(len), marker, 5);
    return data;
}

urma_status_t urma_get_rjetty(urma_jetty_t *j, urma_rjetty_t **out, uint32_t *size)
{
    *size = 183;
    *out = context(sizeof(**out), *size, "jetty");
    (*out)->jetty_id = j->jetty_id;
    (*out)->trans_mode = URMA_TM_RM;
    (*out)->type = URMA_JETTY;
    (*out)->flag.bs.has_user_info = 1;
    return URMA_SUCCESS;
}

void urma_put_rjetty(urma_rjetty_t *j) { free(j); }

urma_status_t urma_get_seg_ctx(urma_target_seg_t *s, urma_seg_t **out, uint32_t *size)
{
    *size = 107;
    *out = context(sizeof(**out), *size, "segmt");
    **out = s->seg;
    (*out)->attr.bs.has_user_info = 1;
    return URMA_SUCCESS;
}

void urma_put_seg_ctx(urma_seg_t *s) { free(s); }
