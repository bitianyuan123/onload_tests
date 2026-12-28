// SPDX-License-Identifier: MIT
// Stock encoder, queue and doorbell helper. Only ordinary RAM is addressed.
#include <assert.h>
#include "udma_u_jfs.c"

enum { DEPTH = 1024, N = 768, STEP = 584 };
static unsigned char src[N * STEP], dst[N * STEP];
static struct udma_u_context ctx;
static urma_device_t dev;
static struct udma_u_segment remote, local;
static struct udma_u_target_jetty target;
static urma_token_id_t local_id;
static urma_jfs_wr_t wr[N];
static urma_sge_t r[N], l[N];

bool udma_log_drop(enum udma_vlog_level level) { (void)level; return true; }
void udma_log(const char *fn, int line, enum udma_vlog_level level, const char *fmt, ...)
{
    (void)fn; (void)line; (void)level; (void)fmt;
}

urma_status_t urma_query_device(urma_device_t *d, urma_device_attr_t *attrs)
{
    assert(d == &dev);
    attrs->dev_cap.max_msg_size = 4096;
    return URMA_SUCCESS;
}

urma_status_t udma_u_post_jetty_send_wr(urma_jetty_t *j, urma_jfs_wr_t *first, urma_jfs_wr_t **bad)
{
    return udma_u_post_sq_wr(to_udma_u_ctx(j->urma_ctx), &to_udma_u_jetty(j)->sq, first, bad);
}

struct ring {
    struct udma_u_jetty j;
    struct bw8_block blocks[DEPTH];
    uintptr_t ids[DEPTH];
    uint32_t db[UDMA_DOORBELL_OFFSET / 4 + 1];
};

static void init(struct ring *ring, unsigned pi, bool lock_free)
{
    memset(ring, 0, sizeof(*ring));
    ring->j.base.urma_ctx = &ctx.urma_ctx;
    ring->j.base.jetty_cfg.jfs_cfg.trans_mode = URMA_TM_RM;
    ring->j.base.jetty_cfg.jfs_cfg.depth = DEPTH;
    ring->j.base.jetty_cfg.jfs_cfg.max_sge = ring->j.base.jetty_cfg.jfs_cfg.max_rsge = 1;
    struct udma_u_jetty_queue *q = &ring->j.sq;
    q->pi = q->ci = pi;
    q->qbuf = ring->blocks;
    q->qbuf_curr = &ring->blocks[pi % DEPTH];
    q->qbuf_end = ring->blocks + DEPTH;
    q->qbuf_size = sizeof(ring->blocks);
    q->baseblk_cnt = DEPTH;
    q->baseblk_shift = UDMA_JFS_WQEBB_SHIFT;
    q->wrid = ring->ids;
    q->db.addr = ring->db;
    q->max_sge_num = 1;
    q->trans_mode = URMA_TM_RM;
    q->lock_free = lock_free;
    assert(!pthread_spin_init(&q->lock, PTHREAD_PROCESS_PRIVATE));
}

static void inputs(unsigned mode)
{
    remote.urma_tseg.urma_ctx = local.urma_tseg.urma_ctx = &ctx.urma_ctx;
    remote.urma_tseg.seg.ubva.va = (uintptr_t)src;
    local.urma_tseg.seg.ubva.va = (uintptr_t)dst;
    remote.urma_tseg.seg.len = local.urma_tseg.seg.len = sizeof(dst);
    remote.urma_tseg.seg.attr.bs.access = URMA_ACCESS_READ;
    local.urma_tseg.token_id = &local_id;
    target.urma_tjetty.urma_ctx = &ctx.urma_ctx;
    target.urma_tjetty.type = URMA_JETTY;
    target.urma_tjetty.trans_mode = URMA_TM_RM;
    memset(wr, 0, sizeof(wr));
    for (unsigned i = 0; i < N; ++i) {
        wr[i].opcode = URMA_OPC_READ;
        wr[i].tjetty = &target.urma_tjetty;
        bool tail = i % 32 == 31;
        wr[i].flag.bs.complete_enable = mode != 2 || tail;
        if (mode) {
            wr[i].flag.bs.comp_order = 1;
            wr[i].flag.bs.place_order = tail ? URMA_STRONG_ORDER : URMA_RELAX_ORDER;
            wr[i].flag.bs.fence = tail;
        }
        r[i] = (urma_sge_t){.len = STEP, .addr = (uintptr_t)src + (i * 37 % N) * STEP, .tseg = &remote.urma_tseg};
        l[i] = (urma_sge_t){.len = STEP, .addr = (uintptr_t)dst + i * STEP, .tseg = &local.urma_tseg};
        wr[i].rw.src.num_sge = wr[i].rw.dst.num_sge = 1;
        wr[i].rw.src.sge = &r[i];
        wr[i].rw.dst.sge = &l[i];
    }
}

static void check(bw8_api *api, unsigned mode)
{
    static struct ring actual, golden;
    unsigned start = mode ? UINT32_MAX - 31 : 0;
    inputs(mode);
    init(&actual, start, mode == 1);
    init(&golden, start, mode == 1);
    urma_jetty_t *j = &actual.j.base;
    void *plan = NULL, *second = NULL;
    assert(api->prepare(j, wr, 0, &plan) == EINVAL);
    if (mode) assert(api->prepare(j, wr, N - 1, &plan) == EINVAL);
    wr[7].opcode = URMA_OPC_WRITE;
    assert(api->prepare(j, wr, N, &plan) == EINVAL);
    wr[7].opcode = URMA_OPC_READ;
    ++l[N - 1].addr;
    assert(api->prepare(j, wr, N, &plan) == EINVAL);
    --l[N - 1].addr;
    remote.urma_tseg.seg.attr.bs.access = 0;
    assert(api->prepare(j, wr, N, &plan) == EACCES);
    remote.urma_tseg.seg.attr.bs.access = URMA_ACCESS_READ;
    ctx.urma_ctx.ops->post_jetty_send_wr = NULL;
    assert(api->prepare(j, wr, N, &plan) == EINVAL);
    ctx.urma_ctx.ops->post_jetty_send_wr = udma_u_post_jetty_send_wr;
    j->jetty_cfg.jfs_cfg.flag.bs.multi_path = 1;
    assert(api->prepare(j, wr, N, &plan) == EINVAL);
    j->jetty_cfg.jfs_cfg.flag.bs.multi_path = 0;
    assert(!api->prepare(j, wr, N, &plan));
    assert(api->prepare(j, wr, N, &second) == EBUSY);
    assert(bw8_borrowed(&local.urma_tseg) && bw8_borrowed(&remote.urma_tseg));
    assert(bw8_borrowed(j) && bw8_borrowed(&target.urma_tjetty));
    urma_jfs_wr_t *bad = NULL;
    assert(udma_u_post_jetty_send_wr(j, wr, &bad) != URMA_SUCCESS && bad == wr);
    assert(api->post(plan, 1, 32, 1) == EINVAL);
    assert(api->post(plan, 0, 2, UINT64_MAX) == EINVAL);
    actual.j.sq.db_status = 1;
    assert(api->post(plan, 0, 1, 1) == EBUSY);
    actual.j.sq.db_status = 0;
    actual.j.sq.flush_flag = true;
    assert(api->post(plan, 0, 1, 1) == EIO);
    actual.j.sq.flush_flag = false;
    for (unsigned turn = 0; turn < 13; ++turn) {
        const unsigned sizes[] = {512, 19, 237};
        unsigned offset = 0;
        for (unsigned k = 0; k < 3; ++k) {
            unsigned n = sizes[k];
            uint64_t tag = UINT64_C(0x100000000) + turn * N + offset;
            for (unsigned i = 0; i < n; ++i) {
                wr[offset+i].user_ctx = tag+i;
                wr[offset+i].next = i + 1 == n ? NULL : wr + offset+i+1;
            }
            assert(!api->post(plan, offset, n, tag));
            assert(!udma_u_post_jetty_send_wr(&golden.j.base, wr+offset, &bad));
            assert(!memcmp(actual.blocks, golden.blocks, sizeof(actual.blocks)));
            assert(!memcmp(actual.ids, golden.ids, sizeof(actual.ids)));
            assert(!memcmp(actual.db, golden.db, sizeof(actual.db)));
            assert(actual.j.sq.pi == golden.j.sq.pi);
            offset += n;
        }
        assert(api->release(plan) == EBUSY);
        assert(api->post(plan, 0, 512, 1) == EAGAIN);
        assert(actual.j.sq.pi == golden.j.sq.pi);
        actual.j.sq.ci = golden.j.sq.ci = golden.j.sq.pi;
    }
    bw8_stats s;
    assert(!api->stats(plan, &s));
    assert(s.prepared == N && s.posts == 39 && s.wrs == 13 * N && s.doorbells == s.posts);
    assert(s.deferred == 1 && s.rejected == 17 && s.wraps >= 9);
    assert(!api->release(plan) && !bw8_borrowed(j) && !bw8_borrowed(&remote.urma_tseg));
    pthread_spin_destroy(&actual.j.sq.lock);
    pthread_spin_destroy(&golden.j.sq.lock);
}

int main(void)
{
    static struct urma_ops ops = {.post_jetty_send_wr = udma_u_post_jetty_send_wr};
    ctx.urma_ctx.dev = &dev;
    ctx.urma_ctx.ops = &ops;
    bw8_api api;
    unsetenv("HS_BW8_EXCLUSIVE");
    assert(bw8_provider_v1(0, 0, 0, 0, &api) == ENOTSUP);
    setenv("HS_BW8_EXCLUSIVE", "1", 1);
    assert(bw8_provider_v1(0, 0, 0, 0, &api) == EPROTO);
    assert(!bw8_provider_v1(sizeof(api), sizeof(bw8_stats), sizeof(wr[0]), sizeof(urma_jetty_t), &api));
    for (unsigned mode = 0; mode < 3; ++mode) check(&api, mode);
    puts("BW8 SQ RAM parity OK: 3 modes, 29952 READs, 117 doorbells, wraps and rejection paths");
    return 0;
}
