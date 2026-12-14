#include "urma_host_cache.h"

#include <errno.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    hso_urma_binding binding;
    hso_urma_slice source, destination;
    bool borrowed;
} host_slot;

int hso_urma_register_host_cache(urma_context_t *ctx, uint64_t va, uint64_t size, uint32_t token,
                                 hso_urma_host_segment *wire, urma_target_seg_t **result)
{
    if (!ctx || !va || !size || size > UINT64_MAX - va || !result || !wire || !token)
        return -EINVAL;
    urma_seg_cfg_t cfg = {.va = va, .len = size, .token_value.token = token};
    cfg.flag.bs.token_policy = URMA_TOKEN_PLAIN_TEXT;
    cfg.flag.bs.access = URMA_ACCESS_READ | URMA_ACCESS_WRITE;
    *result = urma_register_seg(ctx, &cfg);
    if (!*result)
        return -ENODEV;
    const urma_seg_t *seg = &(*result)->seg;
    if ((*result)->urma_ctx != ctx || seg->ubva.va != va || seg->len != size ||
        seg->attr.bs.token_policy != URMA_TOKEN_PLAIN_TEXT ||
        seg->attr.bs.access != (URMA_ACCESS_READ | URMA_ACCESS_WRITE))
        return -ERANGE;
    *wire = (hso_urma_host_segment){.uasid = seg->ubva.uasid, .token_id = seg->token_id, .va = va,
                                    .length = size, .attr = seg->attr.value, .token = token};
    memcpy(wire->eid, seg->ubva.eid.raw, sizeof(wire->eid));
    return 0;
}

int hso_urma_unregister_host_cache(urma_target_seg_t *seg)
{
    return seg && urma_unregister_seg(seg) == URMA_SUCCESS ? 0 : -EIO;
}

int hso_urma_bind_host_slot(const hso_urma_lane *lane, uint64_t source_va, uint64_t size,
                            const hso_urma_slice *borrowed_source, const hso_urma_host_segment *wire,
                            uint64_t offset, hso_urma_binding **result)
{
    if (!lane || !lane->send || !lane->peer || !lane->send->urma_ctx || !source_va || !size ||
        size > UINT64_MAX - source_va || !wire || !result)
        return -EINVAL;
    *result = NULL;
    if (offset > wire->length || size > wire->length - offset || wire->length > UINT64_MAX - wire->va)
        return -ERANGE;
    if (wire->uasid != lane->peer->id.uasid || memcmp(wire->eid, lane->peer->id.eid.raw, sizeof(wire->eid)))
        return -EXDEV;
    urma_seg_t remote = {.ubva.va = wire->va, .ubva.uasid = wire->uasid, .len = wire->length,
                         .attr.value = wire->attr, .token_id = wire->token_id};
    memcpy(remote.ubva.eid.raw, wire->eid, sizeof(wire->eid));
    if (remote.attr.bs.token_policy != URMA_TOKEN_PLAIN_TEXT ||
        remote.attr.bs.access != (URMA_ACCESS_READ | URMA_ACCESS_WRITE))
        return -EACCES;
    host_slot *s = calloc(1, sizeof(*s));
    if (!s)
        return -ENOMEM;
    s->binding = (hso_urma_binding){lane, &s->source, &s->destination, lane->send->jetty_id.id};
    *result = &s->binding;
    urma_context_t *ctx = lane->send->urma_ctx;
    if (borrowed_source) {
        if (!borrowed_source->segment || borrowed_source->segment->urma_ctx != ctx || borrowed_source->size != size)
            return -EXDEV;
        s->source = *borrowed_source;
        s->borrowed = true;
    } else {
        urma_seg_cfg_t src = {.va = source_va, .len = size};
        src.flag.bs.access = URMA_ACCESS_LOCAL_ONLY;
        s->source.segment = urma_register_seg(ctx, &src);
        if (!s->source.segment)
            return -ENODEV;
    }
    const urma_seg_t *seg = &s->source.segment->seg;
    if (seg->ubva.va > source_va || source_va - seg->ubva.va > seg->len ||
        size > seg->len - (source_va - seg->ubva.va) ||
        (s->borrowed && s->source.offset != source_va - seg->ubva.va))
        return -ERANGE;
    s->source.offset = source_va - seg->ubva.va;
    s->source.size = size;
    urma_import_seg_flag_t flags = {.bs = {.access = URMA_ACCESS_WRITE, .mapping = URMA_SEG_NOMAP}};
    urma_token_t token = {.token = wire->token};
    s->destination.segment = urma_import_seg(ctx, &remote, &token, 0, flags);
    if (!s->destination.segment)
        return -ENODEV;
    if (s->destination.segment->seg.ubva.va != remote.ubva.va ||
        s->destination.segment->seg.len != remote.len)
        return -ERANGE;
    s->destination.offset = offset;
    s->destination.size = size;
    return 0;
}

int hso_urma_release_host_slot(hso_urma_binding *binding)
{
    if (!binding)
        return -EINVAL;
    host_slot *s = (host_slot *)binding;
    if (s->destination.segment) {
        if (urma_unimport_seg(s->destination.segment) != URMA_SUCCESS)
            return -EIO;
        s->destination.segment = NULL;
    }
    if (s->source.segment && !s->borrowed && urma_unregister_seg(s->source.segment) != URMA_SUCCESS)
        return -EIO;
    free(s);
    return 0;
}

void hso_urma_coherent_cpu_acquire(void)
{
#ifdef __aarch64__
    __asm__ __volatile__("dmb oshld" ::: "memory");
#else
    atomic_thread_fence(memory_order_seq_cst);
#endif
}
