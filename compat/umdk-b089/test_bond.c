/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>

#include "bondp_datapath.c"
#include "bondp_api.h"
#include "bondp_segment.h"

static unsigned allocations, fail_at;
static void *fixture_malloc(size_t n)
{
    return ++allocations == fail_at ? NULL : malloc(n);
}
#define malloc fixture_malloc
#include "bondp_datapath_convert.c"
#undef malloc

enum { MAX_WR = 64 };
static bondp_context_t ctx;
static bondp_comp_t comp;
static bondp_target_jetty_t target;
static bondp_tseg_t local;
static bondp_import_tseg_t remote;
static urma_context_t pctx[2];
static urma_jetty_t jetty[2];
static urma_target_jetty_t pjetty[2];
static urma_target_seg_t pl[2], pr[2];
static urma_device_t dev;
static urma_token_id_t token;
static urma_jfs_wr_t wr[MAX_WR], foreign;
static urma_sge_t src[MAX_WR][2], dst[MAX_WR][2];
static uint64_t ids[MAX_WR];
static unsigned char input[MAX_WR][12], output[MAX_WR][12];
static unsigned ports[MAX_WR], refs, segments, posts, accepted, per_port[2], switches;
static int reject, uncertain;
static bool early;

bool urma_perf_is_enabled(void) { return false; }
uint64_t urma_get_perf_timestamp(void) { return 0; }
urma_status_t urma_step_perf(urma_perf_record_type_t type, uint64_t ns) { return URMA_SUCCESS; }
bool urma_log_drop(urma_vlog_level_t level) { return true; }
void urma_log(const char *f, int l, urma_vlog_level_t t, const char *fmt, ...) {}
void urma_log_loc(const char *s, const char *f, int l, urma_vlog_level_t t, const char *fmt, ...) {}
void bondp_tjetty_get(urma_target_jetty_t *v) { assert(v == &target.v_tjetty); refs++; }
void bondp_tjetty_put(urma_target_jetty_t *v) { assert(v == &target.v_tjetty && refs); refs--; }
void bondp_tseg_get(urma_target_seg_t *v) { assert(v == &local.v_tseg || v == &remote.v_tseg); segments++; }
void bondp_tseg_put(urma_target_seg_t *v) { assert((v == &local.v_tseg || v == &remote.v_tseg) && segments); segments--; }
void urma_ubagg_switch_inc(void) { switches++; }
void bondp_health_update_active_idx(bondp_context_t *c, bondp_target_jetty_t *t, int i) {}
void bondp_health_notify_datapath_link_fail(bondp_context_t *c, bondp_target_jetty_t *t, int i, int j) {}
void bondp_notify_health_event(bondp_context_t *c, bondp_health_event_t e, const bondp_health_event_info_t *i) {}
int get_bonding_eid_by_target_eid(topo_map_t *m, urma_eid_t *e, urma_eid_t *o) { return -1; }
struct bondp_comp *bdp_p_vjetty_id_table_lookup_comp_without_lock(bondp_hash_table_t *t, urma_jetty_id_t id,
                                                                  bdp_p_vjetty_type_t type)
{
    assert(type == JETTY);
    return &comp;
}

static int complete(unsigned i, urma_cr_status_t status, int expected)
{
    urma_cr_t cr = {.user_ctx = ids[i], .status = status};
    cr.flag.bs.jetty = 1;
    int ret = handle_send_cr_with_store(&ctx, ports[i], &cr);
    if (ret == CONVERT_SUCCESS) {
        assert(cr.user_ctx == (uint64_t)(100 + expected));
    }
    return ret;
}

urma_status_t urma_post_jfs_wr(urma_jfs_t *q, urma_jfs_wr_t *w, urma_jfs_wr_t **bad)
{
    abort();
}

urma_status_t urma_post_jetty_send_wr(urma_jetty_t *q, urma_jfs_wr_t *w, urma_jfs_wr_t **bad)
{
    unsigned port = q == &jetty[1];
    assert(q == &jetty[port]);
    posts++;
    if (uncertain) {
        *bad = uncertain == 1 ? NULL : &foreign;
        return uncertain == 3 ? URMA_SUCCESS : URMA_FAIL;
    }
    while (w) {
        if ((int)accepted == reject) {
            *bad = w;
            return URMA_EAGAIN;
        }
        bool read = w->opcode == URMA_OPC_READ;
        assert(w->tjetty == &pjetty[port]);
        const urma_sg_t *l = read ? &w->rw.dst : &w->rw.src;
        const urma_sg_t *r = read ? &w->rw.src : &w->rw.dst;
        assert(l->num_sge == 2 && r->num_sge == 1 && r->sge->tseg == &pr[port]);
        assert(l->sge[0].tseg == &pl[port] && l->sge[1].tseg == &pl[port]);
        jfs_wr_entry_t *e = jfs_wr_buf_get(&comp.send_wr_buf, w->user_ctx);
        assert(e && !e->wr.next && e->send_idx == port && !(e->wr_id & BONDP_CTRL_USER_CTX_MASK));
        unsigned char *remote_bytes = (void *)(uintptr_t)r->sge->addr;
        for (int j = 0; j < 2; j++) {
            unsigned char *local_bytes = (void *)(uintptr_t)l->sge[j].addr;
            assert(l->sge[j].len == 4 && r->sge->len == 8);
            if (read) {
                memcpy(local_bytes, remote_bytes + j * 4, 4);
            } else {
                memcpy(remote_bytes + j * 4, local_bytes, 4);
            }
        }
        unsigned i = accepted++;
        assert(i < MAX_WR);
        ids[i] = w->user_ctx;
        ports[i] = port;
        per_port[port]++;
        w = w->next;
        if (early) {
            assert(atomic_load(&comp.sqe_cnt[port]) != 0);
            assert(complete(i, URMA_CR_SUCCESS, i) == CONVERT_SUCCESS);
        }
    }
    return URMA_SUCCESS;
}

static void setup(unsigned n, unsigned depth, bool read)
{
    assert(!refs && !segments);
    memset(&comp, 0, sizeof(comp));
    memset(wr, 0, sizeof(wr));
    comp.comp_type = BONDP_COMP_JETTY;
    comp.bondp_ctx = &ctx;
    comp.active_count = target.active_count = 2;
    ctx.bonding_mode = BONDP_BONDING_MODE_BALANCE;
    ctx.bonding_level = BONDP_BONDING_LEVEL_IODIE;
    ctx.v_ctx.dev = &dev;
    static struct urma_sysfs_dev sys;
    dev.sysfs_dev = &sys;
    sys.dev_attr.dev_cap.max_jfs_sge = 13;
    sys.dev_attr.dev_cap.max_jfs_rsge = 1;
    local.v_tseg.token_id = &token;
    assert(!pthread_spin_init(&comp.send_lock, 0) && !pthread_spin_init(&comp.send_wr_lock, 0));
    assert(!pthread_rwlock_init(&ctx.p_vjetty_id_table.lock, NULL));
    assert(!wr_buf_init(&comp.send_wr_buf, depth));
    bondp_rw_cache_init(&comp.send_wr_buf);
    for (unsigned i = 0; i < 2; i++) {
        ctx.p_ctxs[i] = &pctx[i];
        comp.active_indices[i] = target.active_indices[i] = i;
        comp.valid[i] = true;
        comp.p_jetty[i] = &jetty[i];
        target.p_tjetty[i][i] = &pjetty[i];
        local.p_tseg[i] = &pl[i];
        remote.p_tseg[i][i] = &pr[i];
        pl[i].handle = (uintptr_t)&local.v_tseg;
        pr[i].handle = (uintptr_t)&remote.v_tseg;
    }
    for (unsigned i = 0; i < n; i++) {
        wr[i].tjetty = &target.v_tjetty;
        wr[i].opcode = read ? URMA_OPC_READ : URMA_OPC_WRITE;
        wr[i].flag.bs.complete_enable = 1;
        wr[i].user_ctx = 100 + i;
        wr[i].next = i + 1 == n ? NULL : &wr[i+1];
        wr[i].rw.src = (urma_sg_t){src[i], read ? 1 : 2};
        wr[i].rw.dst = (urma_sg_t){dst[i], read ? 2 : 1};
        memset(output[i], 0xa5, 12);
        for (unsigned j = 0; j < 12; j++) {
            input[i][j] = i * 13 + j;
        }
        for (unsigned j = 0; j < 2; j++) {
            src[i][j] = (urma_sge_t){.addr = (uintptr_t)&input[i][1 + j*6], .len = read ? 8 : 4, .tseg = read ? &remote.v_tseg : &local.v_tseg};
            dst[i][j] = (urma_sge_t){.addr = (uintptr_t)&output[i][1 + j*6], .len = read ? 4 : 8, .tseg = read ? &local.v_tseg : &remote.v_tseg};
        }
    }
    early = false;
    reject = -1;
    uncertain = 0;
    posts = accepted = allocations = fail_at = per_port[0] = per_port[1] = switches = 0;
}

static void verify_bytes(unsigned n, unsigned delivered, bool read)
{
    for (unsigned i = 0; i < n; i++) {
        unsigned char expected[12];
        memset(expected, 0xa5, sizeof(expected));
        if (i < delivered) {
            memcpy(&expected[1], &input[i][1], 4);
            memcpy(&expected[read ? 7 : 5], &input[i][read ? 5 : 7], 4);
        }
        assert(!memcmp(expected, output[i], sizeof(expected)));
    }
}

static void finish(void)
{
    if (!comp.send_wr_buf.rw_uncertain) {
        assert(!refs && !segments && !atomic_load(&comp.sqe_cnt[0]) && !atomic_load(&comp.sqe_cnt[1]));
        for (uint32_t i = 0; i < comp.send_wr_buf.max_wr_num; i++) {
            assert(((jfs_wr_entry_t *)__wr_buf_idx(&comp.send_wr_buf, i))->wr_id == 0);
        }
    }
    wr_buf_uninit(&comp.send_wr_buf);
    assert(!refs && !segments && !atomic_load(&comp.use_cnt.atomic_cnt));
    pthread_spin_destroy(&comp.send_lock);
    pthread_spin_destroy(&comp.send_wr_lock);
    pthread_rwlock_destroy(&ctx.p_vjetty_id_table.lock);
}

static urma_status_t submit(urma_jfs_wr_t **bad)
{
    *bad = NULL;
    return bondp_post_jetty_send_wr(&comp.v_jetty, wr, bad);
}

int main(void)
{
    urma_jfs_wr_t *bad;
    assert(g_rw_batch == 0);
    for (unsigned read = 0; read <= 1; read++) {
        for (unsigned batch = 0; batch <= 32; batch = batch ? batch * 2 : 1) {
            g_rw_batch = batch;
            setup(32, 32, read);
            assert(submit(&bad) == URMA_SUCCESS && !bad);
            assert(accepted == 32 && posts == 32 / (batch ? batch : 1) && refs == 32 && segments == 96);
            verify_bytes(32, 32, read);
            if (batch < 32) {
                assert(per_port[0] == 16 && per_port[1] == 16);
            }
            printf("%s batch=%u lower_posts=%u ports=%u,%u\n", read ? "read" : "write", batch,
                   posts, per_port[0], per_port[1]);
            for (int i = 31; i >= 0; i--) {
                assert(complete(i, URMA_CR_SUCCESS, i) == CONVERT_SUCCESS);
            }
            finish();
        }
    }

    g_rw_batch = 4;
    for (int i = 0; i < 10; i++) {
        setup(10, 10, false);
        reject = i;
        early = i % 2;
        assert(submit(&bad) == URMA_EAGAIN && bad == &wr[i] && accepted == (unsigned)i);
        verify_bytes(10, i, false);
        if (!early) {
            for (int j = i-1; j >= 0; j--) {
                assert(complete(j, URMA_CR_SUCCESS, j) == CONVERT_SUCCESS);
            }
        }
        finish();
    }
    for (unsigned i = 1; i <= 8; i++) {
        setup(4, 4, true);
        fail_at = i;
        assert(submit(&bad) == URMA_ENOMEM && bad == wr && !posts);
        finish();
    }
    setenv("URMA_BOND_RW_SGE", "1", 1);
    setup(4, 4, false);
    assert(comp.send_wr_buf.rw_stride == 2 && submit(&bad) == URMA_SUCCESS && allocations == 8);
    for (int i = 0; i < 4; i++) {
        assert(complete(i, URMA_CR_SUCCESS, i) == CONVERT_SUCCESS);
    }
    finish();
    setenv("URMA_BOND_RW_SGE", "2", 1);
    setup(4, 4, true);
    assert(comp.send_wr_buf.rw_stride == 3);
    for (int repeat = 0; repeat < 1000; repeat++) {
        accepted = 0;
        assert(submit(&bad) == URMA_SUCCESS && allocations == 0 && refs == 4);
        for (int i = 3; i >= 0; i--) {
            assert(complete(i, URMA_CR_SUCCESS, i) == CONVERT_SUCCESS);
        }
    }
    finish();
    setup(4, 4, false);
    reject = 2;
    assert(submit(&bad) == URMA_EAGAIN && bad == wr + 2 && refs == 2 && !allocations);
    for (int i = 0; i < 2; i++) {
        assert(complete(i, URMA_CR_SUCCESS, i) == CONVERT_SUCCESS);
    }
    finish();
    for (int i = 1; i <= 3; i++) {
        setup(4, 4, false);
        uncertain = i;
        assert(submit(&bad) == URMA_FAIL && !bad && refs == 4);
        assert(submit(&bad) == URMA_FAIL && bad == wr && posts == 1);
        wr[0].next = NULL;
        assert(submit(&bad) == URMA_FAIL && bad == wr && posts == 1);
        finish();
    }
    setup(8, 6, true);
    assert(submit(&bad) == URMA_EAGAIN && bad == &wr[4] && posts == 1 && refs == 4);
    for (int i = 3; i >= 0; i--) {
        assert(complete(i, URMA_CR_SUCCESS, i) == CONVERT_SUCCESS);
    }
    finish();

    setup(4, 4, false);
    wr[2].flag.bs.fence = 1;
    assert(!bondp_rw_eligible(wr));
    wr[2].flag.bs.fence = 0;
    wr[2].opcode = URMA_OPC_WRITE_NOTIFY;
    assert(!bondp_rw_eligible(wr));
    wr[2].opcode = URMA_OPC_WRITE;
    wr[2].tjetty = &pjetty[0];
    assert(!bondp_rw_eligible(wr));
    wr[2].tjetty = &target.v_tjetty;
    wr[2].rw.src.num_sge = 0;
    assert(submit(&bad) == URMA_EINVAL && bad == wr && !posts);
    wr[2].rw.src.num_sge = 2;
    comp.valid[1] = false;
    remote.p_tseg[0][0] = NULL;
    assert(submit(&bad) == URMA_EINVAL && bad == wr && !posts);
    finish();

    setup(4, 4, true);
    assert(submit(&bad) == URMA_SUCCESS);
    for (int i = 0; i < 4; i++) {
        assert(complete(i, URMA_CR_SUCCESS, i) == CONVERT_SUCCESS);
    }
    assert(submit(&bad) == URMA_SUCCESS && ids[0] != ids[4]);
    assert(complete(0, URMA_CR_SUCCESS, 0) == CONVERT_SKIP && refs == 4);
    for (int i = 4; i < 8; i++) {
        assert(complete(i, URMA_CR_SUCCESS, i-4) == CONVERT_SUCCESS);
    }
    finish();

    setup(4, 4, false);
    assert(submit(&bad) == URMA_SUCCESS && posts == 1);
    assert(complete(0, URMA_CR_ACK_TIMEOUT_ERR, 0) == CONVERT_SKIP);
    verify_bytes(4, 4, false);
    assert(switches == 1 && accepted == 8 && posts == 5 && refs == 4);
    for (int i = 7; i >= 4; i--) {
        assert(ports[i] != ports[i-4] && complete(i, URMA_CR_SUCCESS, i-4) == CONVERT_SUCCESS);
    }
    finish();
    for (int i = 0; i < 3; i++) {
        setup(4, 4, false);
        assert(submit(&bad) == URMA_SUCCESS);
        if (i == 0) {
            unsigned other = 1 - ports[0];
            remote.p_tseg[other][other] = NULL;
        } else if (i == 1) {
            reject = 4;
        } else {
            uncertain = 1;
        }
        assert(complete(0, URMA_CR_ACK_TIMEOUT_ERR, 0) == CONVERT_SKIP);
        assert(comp.send_wr_buf.rw_uncertain && refs == 4);
        assert(submit(&bad) == URMA_FAIL && bad == wr);
        finish();
    }
    puts("PASS: real B089 list, scheduler, CQ conversion, rollback and replay with simulated lower provider");
    return 0;
}
