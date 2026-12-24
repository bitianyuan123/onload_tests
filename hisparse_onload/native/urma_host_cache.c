#include "urma_host_cache.h"

#include <errno.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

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

static int bind_write_slot(const hso_urma_lane *lane, uint64_t source_va, uint64_t size,
                           const hso_urma_slice *borrowed_source, const hso_urma_host_segment *wire,
                           uint64_t offset, uint64_t dest_size, bool gpu, hso_urma_binding **result)
{
    if (!result)
        return -EINVAL;
    *result = NULL;
    if (!lane || !lane->send || !lane->peer || !lane->send->urma_ctx || !source_va || !size ||
        size > UINT64_MAX - source_va || !wire || !wire->va || !dest_size)
        return -EINVAL;
    if (offset > wire->length || dest_size > wire->length - offset || wire->length > UINT64_MAX - wire->va)
        return -ERANGE;
    if (lane->peer->urma_ctx != lane->send->urma_ctx || wire->uasid != lane->peer->id.uasid ||
        memcmp(wire->eid, lane->peer->id.eid.raw, sizeof(wire->eid)))
        return -EXDEV;
    urma_seg_t remote = {.ubva.va = wire->va, .ubva.uasid = wire->uasid, .len = wire->length,
                         .attr.value = wire->attr, .token_id = wire->token_id};
    memcpy(remote.ubva.eid.raw, wire->eid, sizeof(wire->eid));
    const uint32_t rw = URMA_ACCESS_READ | URMA_ACCESS_WRITE;
    if (gpu) {
        /* The authenticated BAR1 grant is a kernel export, not a host-cache registration. */
        urma_seg_attr_t expected = {.bs = {.token_policy = URMA_TOKEN_NONE, .non_pin = 1,
                                          .access = rw | URMA_ACCESS_ATOMIC}};
        if (wire->token || remote.attr.value != expected.value)
            return -EACCES;
    } else if (!wire->token || remote.attr.bs.token_policy != URMA_TOKEN_PLAIN_TEXT || remote.attr.bs.access != rw) {
        return -EACCES;
    }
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
    urma_import_seg_flag_t flags = {.bs = {.access = gpu ? rw : URMA_ACCESS_WRITE, .mapping = URMA_SEG_NOMAP}};
    urma_token_t token = {.token = wire->token};
    s->destination.segment = urma_import_seg(ctx, &remote, &token, 0, flags);
    if (!s->destination.segment)
        return -ENODEV;
    const urma_seg_t *imported = &s->destination.segment->seg;
    if (s->destination.segment->urma_ctx != ctx || imported->ubva.va != wire->va || imported->len != wire->length ||
        imported->ubva.uasid != wire->uasid || memcmp(imported->ubva.eid.raw, wire->eid, sizeof(wire->eid)) ||
        imported->token_id != wire->token_id || imported->attr.value != wire->attr)
        return -EPROTO;
    s->destination.offset = offset;
    s->destination.size = dest_size;
    return 0;
}

int hso_urma_bind_host_slot(const hso_urma_lane *lane, uint64_t source_va, uint64_t size,
                            const hso_urma_slice *borrowed_source, const hso_urma_host_segment *wire,
                            uint64_t offset, hso_urma_binding **result)
{
    return bind_write_slot(lane, source_va, size, borrowed_source, wire, offset, size, false, result);
}

int hso_urma_bind_append_window(const hso_urma_lane *lane, uint64_t source_va, uint64_t source_size,
                                const hso_urma_slice *borrowed_source, const hso_urma_host_segment *wire,
                                uint64_t logical_bytes, hso_urma_binding **result)
{
    return bind_write_slot(lane, source_va, source_size, borrowed_source, wire, 0, logical_bytes, false, result);
}

int hso_urma_bind_gpu_slot(const hso_urma_lane *lane, uint64_t source_va, uint64_t source_size,
                           const hso_urma_slice *borrowed_source, const hso_urma_host_segment *wire,
                           uint64_t offset, uint64_t dest_size, hso_urma_binding **result)
{
    return bind_write_slot(lane, source_va, source_size, borrowed_source, wire, offset, dest_size, true, result);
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

static urma_seg_attr_t read_pool_attr(void)
{
    urma_seg_attr_t attr = {0};
    attr.bs.token_policy = URMA_TOKEN_PLAIN_TEXT;
    attr.bs.access = URMA_ACCESS_READ;
    return attr;
}

int hso_urma_register_read_pool(urma_context_t *ctx, uint64_t va, uint64_t size, uint32_t token,
                                hso_urma_host_segment *wire, urma_target_seg_t **result)
{
    if (!ctx || !va || !size || size > UINT64_MAX - va || !token || !wire || !result)
        return -EINVAL;
    urma_seg_cfg_t cfg = {.va = va, .len = size, .token_value.token = token};
    cfg.flag.bs.token_policy = URMA_TOKEN_PLAIN_TEXT;
    cfg.flag.bs.access = URMA_ACCESS_READ;
    *result = urma_register_seg(ctx, &cfg);
    if (!*result)
        return -ENODEV;
    const urma_seg_t *s = &(*result)->seg;
    if ((*result)->urma_ctx != ctx || s->ubva.va != va || s->len != size ||
        s->attr.value != read_pool_attr().value || s->ubva.uasid != ctx->uasid ||
        memcmp(s->ubva.eid.raw, ctx->eid.raw, URMA_EID_SIZE))
        return -EPROTO;
    *wire = (hso_urma_host_segment){.uasid = s->ubva.uasid, .token_id = s->token_id, .va = va,
                                    .length = size, .attr = s->attr.value, .token = token};
    memcpy(wire->eid, s->ubva.eid.raw, URMA_EID_SIZE);
    return 0;
}

int hso_urma_import_read_pool(const hso_urma_lane *lane, const hso_urma_host_segment *wire,
                              urma_target_seg_t **result)
{
    if (!lane || !lane->send || !lane->peer || !lane->send->urma_ctx ||
        lane->peer->urma_ctx != lane->send->urma_ctx || !wire || !result || !wire->token ||
        !wire->va || !wire->length || wire->length > UINT64_MAX - wire->va)
        return -EINVAL;
    const urma_jetty_id_t *id = &lane->peer->id;
    if (wire->uasid != id->uasid || memcmp(wire->eid, id->eid.raw, URMA_EID_SIZE))
        return -EXDEV;
    if (wire->attr != read_pool_attr().value)
        return -EACCES;
    urma_seg_t remote = {.ubva = {.eid = id->eid, .uasid = id->uasid, .va = wire->va},
                         .len = wire->length, .token_id = wire->token_id, .attr.value = wire->attr};
    urma_token_t token = {.token = wire->token};
    urma_import_seg_flag_t flags = {.bs = {.access = URMA_ACCESS_READ, .mapping = URMA_SEG_NOMAP}};
    *result = urma_import_seg(lane->send->urma_ctx, &remote, &token, 0, flags);
    if (!*result)
        return -ENODEV;
    const urma_seg_t *s = &(*result)->seg;
    if ((*result)->urma_ctx != lane->send->urma_ctx || s->ubva.va != wire->va || s->len != wire->length ||
        s->token_id != wire->token_id || s->attr.value != wire->attr || s->ubva.uasid != wire->uasid ||
        memcmp(s->ubva.eid.raw, wire->eid, URMA_EID_SIZE))
        return -EPROTO;
    return 0;
}

int hso_urma_unimport_read_pool(urma_target_seg_t *seg)
{
    return seg && urma_unimport_seg(seg) == URMA_SUCCESS ? 0 : -EIO;
}

int hso_urma_bind_read_pool(const hso_urma_lane *lane, const hso_urma_slice *source,
                            const hso_urma_slice *destination, hso_urma_binding *binding)
{
    if (!lane || !lane->send || !lane->peer || !source || !source->segment || !destination || !binding ||
        source->segment->seg.attr.value != read_pool_attr().value)
        return -EINVAL;
    const urma_ubva_t *peer = &source->segment->seg.ubva;
    if (!destination->segment || lane->send->urma_ctx != destination->segment->urma_ctx ||
        lane->send->urma_ctx != source->segment->urma_ctx || peer->uasid != lane->peer->id.uasid ||
        memcmp(peer->eid.raw, lane->peer->id.eid.raw, URMA_EID_SIZE))
        return -EXDEV;
    *binding = (hso_urma_binding){lane, source, destination, lane->send->jetty_id.id};
    return 0;
}

int hso_urma_register_read_local(const hso_urma_lane *lane, uint64_t va, uint64_t size,
                                 urma_target_seg_t **result)
{
    if (!lane || !lane->send || !lane->send->urma_ctx || !va || !size || size > UINT64_MAX - va || !result)
        return -EINVAL;
    urma_context_t *ctx = lane->send->urma_ctx;
    urma_seg_cfg_t cfg = {.va = va, .len = size};
    cfg.flag.bs.access = URMA_ACCESS_LOCAL_ONLY;
    *result = urma_register_seg(ctx, &cfg);
    if (!*result)
        return -ENODEV;
    const urma_seg_t *s = &(*result)->seg;
    if ((*result)->urma_ctx != ctx || s->ubva.va != va || s->len != size ||
        s->attr.bs.access != URMA_ACCESS_LOCAL_ONLY || s->ubva.uasid != ctx->uasid ||
        memcmp(s->ubva.eid.raw, ctx->eid.raw, URMA_EID_SIZE))
        return -EPROTO;
    return 0;
}

int hso_urma_register_read_bar1(const hso_urma_lane *lane, uint64_t va, uint64_t size,
                                urma_target_seg_t **result)
{
    if (!result)
        return -EINVAL;
    *result = NULL;
    if (!lane || !lane->send || !lane->send->urma_ctx || !lane->peer || !lane->cq ||
        !va || !size || size > UINT64_MAX - va)
        return -EINVAL;
    urma_context_t *ctx = lane->send->urma_ctx;
    if (lane->peer->urma_ctx != ctx || lane->cq->urma_ctx != ctx || lane->send->jetty_cfg.jfs_cfg.jfc != lane->cq)
        return -EXDEV;
    long page = sysconf(_SC_PAGESIZE);
    if (page <= 0 || va % page || size % page)
        return -EINVAL;

    const uint32_t access = URMA_ACCESS_READ | URMA_ACCESS_WRITE | URMA_ACCESS_ATOMIC;
    urma_seg_cfg_t cfg = {.va = va, .len = size, .flag.bs = {
        .token_policy = URMA_TOKEN_NONE, .cacheable = URMA_NON_CACHEABLE,
        .access = access, .non_pin = 1, .token_id_valid = 0}};
    *result = urma_register_seg(ctx, &cfg);
    if (!*result)
        return -ENODEV;
    const urma_seg_t *s = &(*result)->seg;
    if ((*result)->urma_ctx != ctx || !(*result)->token_id || s->ubva.va != va || s->len != size ||
        s->ubva.uasid != ctx->uasid || memcmp(s->ubva.eid.raw, ctx->eid.raw, URMA_EID_SIZE) ||
        s->attr.bs.access != access || s->attr.bs.token_policy != URMA_TOKEN_NONE ||
        s->attr.bs.cacheable != URMA_NON_CACHEABLE || s->attr.bs.dsva ||
        !s->attr.bs.non_pin || s->attr.bs.user_iova || s->attr.bs.user_token_id)
        return -EPROTO;
    return 0;
}
