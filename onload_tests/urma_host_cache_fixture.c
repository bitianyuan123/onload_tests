#include "urma_host_cache.h"
#include <stdlib.h>
#include <string.h>

/* Uses the same address space for A and B; the existing WRITE/CQE fixture copies the actual SGEs. */
static urma_context_t consumer[2] = {{.uasid = 7}, {.uasid = 7}};
static int active_local;
static int register_attempts;
static int reject_attempt;
static int corrupt_import;

void *fixture_host_context(int index) { return &consumer[index]; }
void fixture_corrupt_import(int flag) { corrupt_import = flag; }
int fixture_active_segments(void) { return active_local; }
void fixture_fail_register(int n) { register_attempts = 0; reject_attempt = n; }

urma_target_seg_t *urma_register_seg(urma_context_t *ctx, urma_seg_cfg_t *cfg)
{
    uint32_t access = cfg->flag.bs.access;
    if (((access & URMA_ACCESS_WRITE) && !(access & URMA_ACCESS_READ)) ||
        ((access & URMA_ACCESS_LOCAL_ONLY) && access != URMA_ACCESS_LOCAL_ONLY) ||
        (cfg->flag.bs.token_id_valid != (cfg->token_id != NULL)))
        return NULL;
    if (++register_attempts == reject_attempt)
        return NULL;
    urma_target_seg_t *segment = calloc(1, sizeof(*segment));
    if (!segment)
        return NULL;
    segment->urma_ctx = ctx;
    segment->seg.ubva.va = cfg->va;
    segment->seg.ubva.eid = ctx->eid;
    segment->seg.ubva.uasid = ctx->uasid;
    segment->seg.len = cfg->len;
    segment->seg.attr.bs.access = cfg->flag.bs.access;
    segment->seg.attr.bs.token_policy = cfg->flag.bs.token_policy;
    segment->seg.token_id = register_attempts;
    ++active_local;
    return segment;
}

urma_status_t urma_unregister_seg(urma_target_seg_t *segment)
{
    --active_local;
    free(segment);
    return URMA_SUCCESS;
}

urma_target_seg_t *urma_import_seg(urma_context_t *ctx, urma_seg_t *seg, urma_token_t *token,
                                   uint64_t addr, urma_import_seg_flag_t flags)
{
    if (flags.bs.mapping != URMA_SEG_NOMAP || addr)
        return NULL;
    if (seg->attr.value == 0x9c0) {
        if (token->token || flags.bs.cacheable || flags.bs.access != (URMA_ACCESS_READ | URMA_ACCESS_WRITE))
            return NULL;
    } else if (!token->token || (flags.bs.access != URMA_ACCESS_WRITE && flags.bs.access != URMA_ACCESS_READ) ||
               (flags.bs.access == URMA_ACCESS_READ && seg->attr.bs.access != URMA_ACCESS_READ)) {
        return NULL;
    }
    urma_target_seg_t *segment = calloc(1, sizeof(*segment));
    if (!segment)
        return NULL;
    segment->urma_ctx = ctx;
    segment->seg = *seg;
    if (corrupt_import)
        segment->seg.token_id ^= 1;
    ++active_local;
    return segment;
}

urma_status_t urma_unimport_seg(urma_target_seg_t *segment)
{
    return urma_unregister_seg(segment);
}

#ifdef HISPARSE_URMA_HOST_CACHE_SELFTEST
#include <assert.h>
#include <stdio.h>

extern hso_urma_binding *test_queue_new(uint32_t id, uint8_t *src, uint8_t *dst, uint32_t size);
extern void test_queue_free(hso_urma_binding *binding);

int main(void)
{
    _Alignas(4096) uint8_t slab[4096];
    uint8_t data[] = {1, 2, 3, 4, 5, 6};
    memset(slab, 0xee, sizeof(slab));
    hso_urma_host_segment wire;
    urma_target_seg_t *registration = NULL;
    assert(!hso_urma_register_host_cache(fixture_host_context(0), (uintptr_t)slab, sizeof(slab), 77,
                                         &wire, &registration));
    hso_urma_binding *queue = test_queue_new(1, data, slab, sizeof(data));
    hso_urma_binding *binding = NULL;
    assert(!hso_urma_bind_host_slot(queue->lane, (uintptr_t)data + 1, 4, queue->source, &wire, 13, &binding));
    const hso_urma_binding *bindings[] = {binding};
    assert(!hso_urma_validate_bindings(bindings, 1, 4, 4));
    hso_urma_range src = {0, 4};
    hso_urma_cqe cqe;
    int provider_status = 0;
    assert(!hso_urma_post_write(binding->lane, binding->source, binding->destination, 0, &src, 1, 41,
                                &provider_status));
    assert(hso_urma_poll(binding->lane, &cqe, 1) == 1 && cqe.wr_id == 41 && cqe.nbytes == 4);
    hso_urma_coherent_cpu_acquire();
    assert(slab[12] == 0xee && !memcmp(slab + 13, data + 1, 4) && slab[17] == 0xee);
    assert(!hso_urma_release_host_slot(binding));
    test_queue_free(queue);
    assert(!hso_urma_unregister_host_cache(registration));
    assert(!fixture_active_segments());
    puts("Verified 4-byte registered fill, guards, completion and release");
    return 0;
}
#endif
