#include "lab_batch.h"

#ifdef NDEBUG
#undef NDEBUG
#endif
#include <assert.h>
#include <errno.h>
#include <stdio.h>
#include <string.h>

enum fault {
    NONE, REJECT_SECOND, REJECT_ALL, LOST_REPLY, FAILED_WR, SHORT_WR, ZERO_LEN,
    FOREIGN_ID, WRONG_QUEUE, DUPLICATE, STALE_ID, RECV_WR, FLUSH_DONE, NO_EVENT, POLL_ERROR
};

static urma_context_t ctx = {.uasid = 5};
static urma_jfc_t cq = {.urma_ctx = &ctx, .jfc_cfg.depth = 64};
static urma_jetty_t sender = {.urma_ctx = &ctx, .jetty_id.id = 7,
    .jetty_cfg.jfs_cfg = {.depth = 64, .jfc = &cq, .trans_mode = URMA_TM_RM, .max_sge = 13}};
static urma_target_jetty_t peer = {.urma_ctx = &ctx, .id.uasid = 42, .trans_mode = URMA_TM_RM};
static hso_urma_lane lane = {&sender, &peer, &cq, 4096, 13};
static uint8_t src[2048], dst[4096];
static urma_target_seg_t s, d;
static hso_urma_slice sources[] = {{&s, 11, 512}, {&s, 600, 512}}, dest = {&d, 13, 4000};
static uint64_t stats[HSO_LAB_COUNTERS], last_id;
static urma_cr_t events[64];
static enum fault inject;
static uint32_t pending, posts, step, skip;
static bool read_op;

static void execute(const urma_jfs_wr_t *wr)
{
    assert(wr->opcode == (read_op ? URMA_OPC_READ : URMA_OPC_WRITE));
    assert(wr->tjetty == &peer && wr->flag.bs.complete_enable && !wr->flag.bs.inline_flag);
    const urma_sg_t *remote = read_op ? &wr->rw.src : &wr->rw.dst;
    const urma_sg_t *local = read_op ? &wr->rw.dst : &wr->rw.src;
    assert(remote->num_sge == 1 && local->num_sge && local->num_sge <= (read_op ? 6u : 13u));
    assert(local->num_sge <= sender.jetty_cfg.jfs_cfg.max_sge);
    assert(remote->sge->tseg == (read_op ? &s : &d));
    uint32_t total = 0;
    for (uint32_t i = 0; i < local->num_sge; ++i) {
        const urma_sge_t *part = &local->sge[i];
        assert(part->tseg == (read_op ? &d : &s));
        assert(part->len > 0 && part->len <= remote->sge->len - total);
        void *r = (void *)(uintptr_t)(remote->sge->addr + total);
        void *l = (void *)(uintptr_t)part->addr;
        memcpy(read_op ? l : r, read_op ? r : l, part->len);
        total += part->len;
    }
    assert(total == remote->sge->len && total <= lane.max_write_bytes);
    assert(pending < cq.jfc_cfg.depth && pending < sender.jetty_cfg.jfs_cfg.depth);
    events[pending++] = (urma_cr_t){.flag.bs.jetty = 1, .local_id = sender.jetty_id.id,
        .user_ctx = wr->user_ctx, .completion_len = total, .status = URMA_CR_SUCCESS};
    ++step;
}

urma_status_t urma_post_jetty_send_wr(urma_jetty_t *jetty, urma_jfs_wr_t *wr, urma_jfs_wr_t **bad)
{
    assert(jetty == &sender && wr);
    ++posts;
    for (uint32_t i = 0; wr; wr = wr->next, ++i) {
        assert(i < 32);
        if (inject == REJECT_ALL || (inject == REJECT_SECOND && i == 1)) {
            *bad = wr;
            return URMA_FAIL;
        }
        execute(wr);
    }
    *bad = NULL;
    return inject == LOST_REPLY ? URMA_FAIL : URMA_SUCCESS;
}

int urma_poll_jfc(urma_jfc_t *queue, int limit, urma_cr_t *out)
{
    assert(queue == &cq && pending && limit > 0 && limit <= HSO_URMA_CQ_MAX);
    if (inject == NO_EVENT)
        return 0;
    if (inject == POLL_ERROR)
        return -1;
    if (skip) {
        --skip;
        return 0;
    }
    int n = 0;
    while (pending && n < limit)
        out[n++] = events[--pending];
    switch (inject) {
    case FAILED_WR:  out->status = URMA_CR_REM_ACCESS_ABORT_ERR; break;
    case SHORT_WR:   ++out->completion_len; break;
    case ZERO_LEN:   for (int i = 0; i < n; ++i) out[i].completion_len = 0; break;
    case FOREIGN_ID: out->user_ctx ^= 4096u; break;
    case WRONG_QUEUE: ++out->local_id; break;
    case DUPLICATE:  assert(n > 1); out[1] = out[0]; break;
    case STALE_ID:   out->user_ctx = last_id; break;
    case RECV_WR:    out->flag.bs.s_r = 1; break;
    case FLUSH_DONE: out->status = URMA_CR_WR_FLUSH_ERR_DONE; break;
    default: break;
    }
    last_id = out->user_ctx;
    return n;
}

static void setup(bool read, enum fault fault)
{
    pending = posts = step = skip = 0;
    read_op = read;
    inject = fault;
    s = (urma_target_seg_t){.urma_ctx = &ctx, .seg.len = sizeof(src),
        .seg.ubva.va = (uintptr_t)src, .seg.ubva.uasid = read ? peer.id.uasid : ctx.uasid,
        .seg.attr.bs.access = read ? URMA_ACCESS_READ : URMA_ACCESS_LOCAL_ONLY};
    d = (urma_target_seg_t){.urma_ctx = &ctx, .seg.len = sizeof(dst),
        .seg.ubva.va = (uintptr_t)dst, .seg.ubva.uasid = read ? ctx.uasid : peer.id.uasid,
        .seg.attr.bs.access = read ? URMA_ACCESS_LOCAL_ONLY : URMA_ACCESS_READ | URMA_ACCESS_WRITE};
    memset(dst, 0xfe, sizeof(dst));
}

static int run(hso_lab_range *ranges, uint32_t count, uint32_t depth, uint32_t chain,
               uint32_t batch, uint32_t sges)
{
    return hso_lab_transfer(&lane, read_op, sources, 2, &dest, ranges, count, depth, chain,
                            batch, sges, inject == NO_EVENT ? 2 : 500, stats);
}

static void verify(const hso_lab_range *ranges, uint32_t count)
{
    uint8_t expected[sizeof(dst)];
    uint64_t bytes = 0;
    memset(expected, 0xfe, sizeof(expected));
    for (uint32_t i = 0; i < count; ++i) {
        const hso_lab_range *r = &ranges[i];
        memcpy(expected + dest.offset + r->dst_offset,
               src + sources[r->source_index].offset + r->src_offset, r->length);
        bytes += r->length;
    }
    assert(memcmp(dst, expected, sizeof(dst)) == 0 && !pending);
    assert(stats[HSO_LAB_WRS] == step && stats[HSO_LAB_CQES] == step);
    assert(stats[HSO_LAB_BYTES] == bytes && stats[HSO_LAB_POSTS] == posts);
}

static uint32_t rnd(uint32_t n)
{
    static uint32_t state = 7654321;
    state = state * 1664525 + 1013904223;
    return (state >> 8) % n;
}

static void random_batches(void)
{
    hso_lab_range ranges[96];
    for (uint32_t t = 0; t < 300; ++t) {
        uint32_t n = 1 + rnd(96), pos = 0;
        setup(t & 1, t % 3 ? NONE : ZERO_LEN);
        for (uint32_t i = 0; i < n; ++i) {
            uint32_t off = rnd(480), size = rnd(32) + 1;
            ranges[i] = (hso_lab_range){off, pos, size, rnd(2), 0};
            pos += size + rnd(3);
        }
        lane.max_write_bytes = 1 + rnd(128);
        uint32_t depth = 1 + rnd(80);
        assert(run(ranges, n, depth, 1 + rnd(32), 1 + rnd(64), 1 + rnd(13)) == 0);
        assert(stats[HSO_LAB_PEAK] <= depth);
        verify(ranges, n);

        uint32_t rows[96 * 4];
        pos = 0;
        for (uint32_t i = 0; i < n; ++i) {
            hso_lab_range *r = &ranges[i];
            rows[4*i] = r->source_index;
            rows[4*i + 1] = (uint32_t)r->src_offset;
            rows[4*i + 2] = pos;
            rows[4*i + 3] = (uint32_t)r->length;
            r->dst_offset = pos;
            pos += (uint32_t)r->length;
        }
        setup(t & 1, t % 3 ? NONE : ZERO_LEN);
        assert(hso_lab_transfer_compact(&lane, read_op, sources, 2, &dest, rows, n,
                                        depth, 16, 8, 6, 500, stats) == 0);
        verify(ranges, n);
        setup(t & 1, NONE);
        ++rows[(n-1)*4+2];
        uint64_t validation = UINT64_MAX;
        assert(hso_lab_transfer_compact_timed(&lane, read_op, sources, 2, &dest, rows, n, depth, 16,
                                              8, 6, 500, stats, &validation) == -EINVAL && !posts);
        assert(validation != UINT64_MAX);
    }
}

int main(void)
{
    for (uint32_t i = 0; i < sizeof(src); ++i)
        src[i] = (uint8_t)(i * 29 + 1);
    hso_lab_range ranges[] = {{0, 7, 64, 0, 0}, {380, 71, 32, 1, 0}, {10, 103, 3, 0, 0}};
    setup(true, NONE);
    skip = 2;
    assert(run(ranges, 3, 64, 8, 16, 13) == 0);
    assert(posts == 1 && step == 3 && stats[HSO_LAB_BATCHES] == 1 && stats[HSO_LAB_EMPTY_POLLS] == 2);
    verify(ranges, 3);
    setup(false, ZERO_LEN);
    assert(run(ranges, 3, 64, 8, 16, 13) == 0);
    assert(posts == 1 && step == 1 && stats[HSO_LAB_SGES] == 3 && stats[HSO_LAB_ZERO_LEN] == 1);
    verify(ranges, 3);
    setup(false, NONE);
    assert(run(ranges, 3, 1, 8, 2, 2) == 0);
    assert(posts == 2 && step == 2);
    verify(ranges, 3);
    hso_lab_range scatter[14];
    for (uint32_t i = 0; i < 14; ++i)
        scatter[i] = (hso_lab_range){i * 3, i * 6, 3, 0, 0};
    setup(true, NONE);
    assert(run(scatter, 14, 8, 8, 8, 13) == 0);
    assert(step == 3 && posts == 1 && stats[HSO_LAB_SGES] == 14);
    verify(scatter, 14);
    for (uint32_t i = 0; i < 14; ++i)
        scatter[i] = (hso_lab_range){i * 6, i * 3, 3, 0, 0};
    setup(false, NONE);
    assert(run(scatter, 14, 8, 8, 8, 13) == 0);
    assert(step == 2 && posts == 1 && stats[HSO_LAB_SGES] == 14);
    verify(scatter, 14);

    for (enum fault f = REJECT_SECOND; f <= SHORT_WR; ++f) {
        setup(true, f);
        int rc = run(ranges, 3, 8, 8, 1, 13);
        if (f == LOST_REPLY) {
            assert(rc > 0 && pending == 3);
            continue;
        }
        assert(rc == -EIO && !pending && step == stats[HSO_LAB_CQES]);
        if (f == REJECT_SECOND)
            assert(step == 1);
        if (f == REJECT_ALL)
            assert(!step);
    }
    for (enum fault f = FOREIGN_ID; f <= POLL_ERROR; ++f) {
        setup(true, f);
        int rc = run(ranges, 3, 8, 8, 8, 13);
        assert(rc == (f == NO_EVENT ? ETIMEDOUT : EPROTO));
    }
    setup(true, NONE);
    ranges[2].dst_offset = 102;
    assert(run(ranges, 3, 8, 1, 8, 1) == -EINVAL && !posts);
    ranges[2].dst_offset = 103;
    ranges[2].src_offset = UINT64_MAX;
    assert(run(ranges, 3, 8, 1, 8, 1) == -ERANGE && !posts);
    ranges[2].src_offset = 0;
    ranges[2].source_index = 2;
    assert(run(ranges, 3, 8, 1, 8, 1) == -EINVAL && !posts);
    ranges[2].source_index = 0;
    s.seg.attr.bs.access |= URMA_ACCESS_WRITE;
    assert(run(ranges, 3, 8, 1, 8, 1) == -EACCES && !posts);
    s.seg.attr.bs.access = URMA_ACCESS_READ;
    ++s.seg.ubva.uasid;
    assert(run(ranges, 3, 8, 1, 8, 1) == -EXDEV && !posts);
    random_batches();
    puts("lab_batch: READ scatter, WRITE gather, OOO, prefix drain, CQE faults, 300 paired generic/compact plans passed");
    return 0;
}
