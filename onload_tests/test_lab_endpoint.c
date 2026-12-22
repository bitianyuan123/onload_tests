/* Link against lab_endpoint.c with actual UMDK headers and no provider. */
#include "lab_endpoint.h"
#include <assert.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef NDEBUG
#error Assertions required
#endif

static int inits, stops, live, imports;
static bool external, fail_create, fail_revoke, fail_destroy, fail_attr, bad_size;
static int fail_register, fail_import;
static urma_device_t dev = {.name = "mock", .type = URMA_TRANSPORT_UB};
static urma_context_t ctx[2];
static urma_jfce_t event[2];
static urma_jfc_t cq[2];
static urma_jfr_t rq[2];
static urma_jetty_t jetty[2];
static urma_target_jetty_t peer[2];
static uint32_t next_token, ctp_imports;

urma_status_t urma_init(urma_init_attr_t *cfg)
{
    assert(cfg && !cfg->uasid);
    ++inits;
    return external ? URMA_EEXIST : URMA_SUCCESS;
}
urma_status_t urma_uninit(void)
{
    assert(!external && !live);
    ++stops;
    return URMA_SUCCESS;
}
urma_device_t *urma_get_device_by_name(char *name) { return strcmp(name, "mock") ? NULL : &dev; }
urma_status_t urma_query_device(urma_device_t *d, urma_device_attr_t *attr)
{
    assert(d == &dev);
    attr->dev_cap = (urma_device_cap_t){.max_jfs_depth = 128, .max_jfr_depth = 64, .max_jfc_depth = 128,
        .max_jfs_sge = 13, .max_jfr_sge = 4, .max_read_size = 1 << 28, .max_write_size = 1 << 27,
        .max_msg_size = 65536};
    return URMA_SUCCESS;
}

urma_context_t *urma_create_context(urma_device_t *d, uint32_t i)
{
    if (i > 1)
        return NULL;
    ++live;
    ctx[i].dev = d;
    ctx[i].eid_index = i;
    ctx[i].eid.raw[15] = 1 + i;
    ctx[i].uasid = 665 + i;
    return &ctx[i];
}

urma_jfce_t *urma_create_jfce(urma_context_t *c)
{
    ++live;
    event[c->eid_index].urma_ctx = c;
    return &event[c->eid_index];
}
urma_jfc_t *urma_create_jfc(urma_context_t *c, urma_jfc_cfg_t *cfg)
{
    assert(cfg->jfce->urma_ctx == c && cfg->depth && cfg->flag.bs.lock_free);
    ++live;
    cq[c->eid_index].urma_ctx = c;
    return &cq[c->eid_index];
}
urma_jfr_t *urma_create_jfr(urma_context_t *c, urma_jfr_cfg_t *cfg)
{
    assert(cfg->jfc->urma_ctx == c && cfg->max_sge <= 4 && cfg->trans_mode == URMA_TM_RM);
    ++live;
    rq[c->eid_index].urma_ctx = c;
    return &rq[c->eid_index];
}
urma_jetty_t *urma_create_jetty(urma_context_t *c, urma_jetty_cfg_t *cfg)
{
    assert(cfg->flag.bs.share_jfr && cfg->shared.jfr->urma_ctx == c && cfg->jfs_cfg.trans_mode == URMA_TM_RM);
    if (fail_create)
        return NULL;
    ++live;
    urma_jetty_t *o = &jetty[c->eid_index];
    o->urma_ctx = c;
    o->jetty_id = (urma_jetty_id_t){.eid = c->eid, .uasid = c->uasid, .id = c->uasid + 190};
    o->jetty_cfg = *cfg;
    return o;
}
urma_target_jetty_t *urma_import_jetty(urma_context_t *c, urma_rjetty_t *cfg, urma_token_t *token)
{
    assert((cfg->tp_type == URMA_RTP || cfg->tp_type == URMA_CTP) && cfg->type == URMA_JETTY && token && !token->token);
#ifdef HISPARSE_WITH_LAB_BONDING
    if (cfg->flag.bs.has_user_info) {
        assert(cfg->tp_type == URMA_CTP);
        assert(!memcmp((const char *)(cfg + 1) + 4, "jetty", 5));
    }
#endif
    ctp_imports += cfg->tp_type == URMA_CTP;
    ++live;
    urma_target_jetty_t *o = &peer[c->eid_index];
    o->urma_ctx = c;
    o->trans_mode = cfg->trans_mode;
    o->id = cfg->jetty_id;
    return o;
}

static urma_status_t drop(void *p)
{
    assert(p && live > 0);
    --live;
    return URMA_SUCCESS;
}
urma_status_t urma_delete_context(urma_context_t *p) { return drop(p); }
urma_status_t urma_delete_jfce(urma_jfce_t *p) { return drop(p); }
urma_status_t urma_delete_jfc(urma_jfc_t *p) { return drop(p); }
urma_status_t urma_delete_jfr(urma_jfr_t *p) { return drop(p); }
urma_status_t urma_delete_jetty(urma_jetty_t *p) { return fail_destroy ? URMA_FAIL : drop(p); }
urma_status_t urma_unimport_jetty(urma_target_jetty_t *p) { return drop(p); }

urma_target_seg_t *urma_register_seg(urma_context_t *c, urma_seg_cfg_t *cfg)
{
    if (fail_register) {
        if (fail_register > 0)
            errno = fail_register;
        return NULL;
    }
    ++live;
    urma_target_seg_t *seg = calloc(1, sizeof(*seg));
    assert(seg);
    seg->urma_ctx = c;
    seg->seg.ubva = (urma_ubva_t){.eid = c->eid, .uasid = c->uasid, .va = cfg->va};
    seg->seg.len = cfg->len + bad_size;
    seg->seg.attr.value = cfg->flag.value;
    if (fail_attr)
        seg->seg.attr.bs.access |= URMA_ACCESS_ATOMIC;
    seg->seg.token_id = ++next_token;
    return seg;
}
urma_target_seg_t *urma_import_seg(urma_context_t *c, urma_seg_t *seg, urma_token_t *token, uint64_t address,
                                   urma_import_seg_flag_t flags)
{
    assert(token->token && !address && flags.bs.mapping == URMA_SEG_NOMAP);
    assert(flags.bs.access == (seg->attr.bs.access == URMA_ACCESS_READ ? URMA_ACCESS_READ : URMA_ACCESS_WRITE));
    if (fail_import) {
        errno = fail_import;
        return NULL;
    }
    ++imports;
    ++live;
    urma_target_seg_t *remote = calloc(1, sizeof(*remote));
    assert(remote);
    remote->urma_ctx = c;
    remote->seg = *seg;
#ifdef HISPARSE_WITH_LAB_BONDING
    if (seg->attr.bs.has_user_info) {
        assert(flags.bs.access == URMA_ACCESS_READ);
        assert(!memcmp((const char *)(seg + 1) + 4, "segmt", 5));
        remote->seg.attr.bs.has_user_info = 0;
    }
#endif
    return remote;
}
urma_status_t urma_unimport_seg(urma_target_seg_t *p)
{
    urma_status_t status = drop(p);
    free(p);
    return status;
}
urma_status_t urma_unregister_seg(urma_target_seg_t *p)
{
    return fail_revoke ? URMA_FAIL : urma_unimport_seg(p);
}

#ifndef LAB_MOCK_PROVIDER
int main(void)
{
    uint8_t a[HSO_LAB_HELLO_BYTES], b[HSO_LAB_HELLO_BYTES];
    void *A, *B;
    assert(hso_lab_open("mock", 0, 64, 14, &A, a) == -EINVAL && !A);
    assert(hso_lab_open("unknown", 0, 64, 13, &A, a) == -ENODEV && !A);
    assert(hso_lab_open("mock", 2, 64, 13, &A, a) == -EADDRNOTAVAIL && !A);
    assert(hso_lab_open("mock", 0, 65, 13, &A, a) == -E2BIG && !A);
    fail_create = true;
    assert(hso_lab_open("mock", 0, 64, 13, &A, a) && !A && !live);
    fail_create = false;
    assert(!hso_lab_open("mock", 0, 64, 13, &A, a) && A && !hso_lab_lane(A));
    assert(!hso_lab_open("mock", 1, 64, 13, &B, b) && B);
    assert(hso_lab_connect(A, a) == -ELOOP);
    a[0] ^= 1;
    assert(hso_lab_connect(B, a) == -EPROTO);
    a[0] ^= 1;
    uint32_t peer_limit = htonl(65536);
    memcpy(b + 32, &peer_limit, sizeof(peer_limit));
    assert(!hso_lab_connect(A, b) && !hso_lab_connect(B, a));
    assert(hso_lab_lane(A)->max_write_bytes == 65536);
    assert(hso_lab_lane(A)->peer->id.id == hso_lab_lane(B)->send->jetty_id.id);
    assert(hso_lab_lane(B)->max_write_bytes == (1U << 27) && hso_lab_lane(A)->max_src_sge == 13);
    hso_urma_host_segment wire;
    urma_target_seg_t *s, *r;
    assert(hso_lab_register(A, UINT64_MAX - 20, 64, 1, 1, &wire, &s) == -EINVAL);
    assert(hso_lab_register(A, 4096, 64, 0, 1, &wire, &s) == -EINVAL && !s && !next_token);
    fail_register = EACCES;
    assert(hso_lab_register(B, 8192, 4096, 123, HSO_LAB_READ, &wire, &s) == -EACCES && !s && !wire.va);
    fail_register = -1;
    errno = EPERM;
    assert(hso_lab_register(B, 8192, 4096, 123, HSO_LAB_READ, &wire, &s) == -EIO && !s && !wire.va);
    fail_register = 0;
    bad_size = true;
    assert(hso_lab_register(B, 8192, 4096, 123, HSO_LAB_READ, &wire, &s) == -EPROTO && s && !wire.va);
    assert(!hso_lab_release_segment(s, 0));
    bad_size = false;
    assert(!hso_lab_register(A, 4096, 64, 0, 0, &wire, &s));
    assert(!wire.va && !wire.token && s->seg.attr.bs.access == URMA_ACCESS_LOCAL_ONLY);
    assert(!hso_lab_release_segment(s, 0));
    for (uint32_t kind = 1; kind <= 2; ++kind) {
        assert(!hso_lab_register(B, 8192, 4096, 0x76543210, kind, &wire, &s));
        assert(s->seg.attr.bs.access == (kind == 1 ? URMA_ACCESS_READ : (URMA_ACCESS_READ | URMA_ACCESS_WRITE)));
        assert(hso_lab_import(A, &wire, 3 - kind, &r) == -EACCES && !r);
        wire.uasid++;
        assert(hso_lab_import(A, &wire, kind, &r) == -EXDEV && !r);
        wire.uasid--;
        fail_import = ENOMEM;
        assert(hso_lab_import(A, &wire, kind, &r) == -ENOMEM && !r);
        fail_import = 0;
        assert(!hso_lab_import(A, &wire, kind, &r) && r && r->seg.len == 4096);
        assert(hso_lab_close(A) == -EBUSY && hso_lab_close(B) == -EBUSY);
        assert(hso_lab_release_segment(r, 0) == -EINVAL && !hso_lab_release_segment(r, 1));
        fail_revoke = true;
        assert(hso_lab_release_segment(s, 0) == -EIO && hso_lab_close(B) == -EBUSY);
        fail_revoke = false;
        assert(!hso_lab_release_segment(s, 0));
    }
    fail_attr = true;
    assert(hso_lab_register(B, 8192, 4096, 123, 1, &wire, &s) == -EPROTO && s && !wire.va);
    assert(!hso_lab_release_segment(s, 0));
    fail_destroy = true;
    assert(hso_lab_close(A) == -EIO && !hso_lab_lane(A));
    fail_destroy = false;
    assert(!hso_lab_close(A) && !hso_lab_close(B) && !live && inits == stops && imports == 2);
    assert(!ctp_imports);
    assert(!hso_lab_open("mock", 0, 64, 6, &A, a));
    assert(!hso_lab_open("mock", 1, 64, 6, &B, b));
    assert(hso_lab_connect_tp(A, b, 2) == -EINVAL);
    assert(!hso_lab_connect_tp(A, b, 1) && !hso_lab_connect_tp(B, a, 1));
    assert(ctp_imports == 2 && !hso_lab_close(A) && !hso_lab_close(B));
    external = true;
    assert(!hso_lab_open("mock", 0, 64, 1, &A, a) && !hso_lab_close(A));
    assert(!live && inits == stops + 1);
    puts("lab_endpoint: RM exchange, permissions, release ordering, failure recovery, shared init OK");
    return 0;
}
#endif
