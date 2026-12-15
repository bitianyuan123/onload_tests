#include "urma_binding.h"

#ifdef NDEBUG
#undef NDEBUG
#endif
#include <assert.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static urma_cr_t pending[128];
static urma_jfc_t *pending_cqs[128];
static int n_pending, n_posts, n_polls, poll_error;
static int reject_at = -1, post_calls, skip_polls;
static bool lose_post_reply;
static int zero_completion;

static void execute_one(urma_jetty_t *send, urma_jfs_wr_t *wr)
{
    assert(wr->opcode == URMA_OPC_WRITE && wr->flag.bs.complete_enable);
    assert(wr->rw.src.num_sge > 0 && wr->rw.dst.num_sge == 1);
    assert(wr->tjetty->urma_ctx == send->urma_ctx);
    urma_sge_t dst = wr->rw.dst.sge[0];
    assert(dst.tseg->urma_ctx == send->urma_ctx && !dst.user_tseg);
    uint32_t size = 0;
    for (uint32_t i = 0; i < wr->rw.src.num_sge; ++i) {
        urma_sge_t src = wr->rw.src.sge[i];
        assert(src.tseg->urma_ctx == send->urma_ctx && !src.user_tseg && src.len <= dst.len - size);
        memcpy((void *)(uintptr_t)(dst.addr + size), (void *)(uintptr_t)src.addr, src.len);
        size += src.len;
    }
    assert(size == dst.len && n_pending < 128);
    pending_cqs[n_pending] = send->jetty_cfg.jfs_cfg.jfc;
    pending[n_pending++] = (urma_cr_t){
        .user_ctx = wr->user_ctx, .local_id = send->jetty_id.id,
        .status = zero_completion < 0 ? URMA_CR_REM_ACCESS_ABORT_ERR : URMA_CR_SUCCESS,
        .completion_len = zero_completion ? 0 : size, .flag.bs.jetty = 1,
    };
    ++n_posts;
}

urma_status_t urma_post_jetty_send_wr(urma_jetty_t *send, urma_jfs_wr_t *wr, urma_jfs_wr_t **bad)
{
    ++post_calls;
    for (int i = 0; wr; wr = wr->next, ++i) {
        if (i == reject_at) {
            *bad = wr;
            return URMA_FAIL;
        }
        execute_one(send, wr);
    }
    *bad = NULL;
    return lose_post_reply ? URMA_FAIL : URMA_SUCCESS;
}

int urma_poll_jfc(urma_jfc_t *cq, int capacity, urma_cr_t *records)
{
    assert(cq && capacity > 0 && capacity <= HSO_URMA_CQ_MAX);
    ++n_polls;
    if (skip_polls > 0) {
        --skip_polls;
        return 0;
    }
    if (poll_error)
        return poll_error;
    int count = 0;
    for (int i = n_pending - 1; i >= 0 && count < capacity; --i) {
        if (pending_cqs[i] != cq)
            continue;
        records[count++] = pending[i];
        --n_pending;
        memmove(pending + i, pending + i + 1, (n_pending - i) * sizeof(*pending));
        memmove(pending_cqs + i, pending_cqs + i + 1, (n_pending - i) * sizeof(*pending_cqs));
    }
    return count;
}

#ifdef HISPARSE_URMA_OWNER_FIXTURE
typedef struct {
    hso_urma_binding binding;
    hso_urma_lane lane;
    hso_urma_slice source, destination;
    urma_context_t ctx;
    urma_jetty_t send;
    urma_jfc_t cq;
    urma_target_jetty_t peer;
    urma_target_seg_t src_seg, dst_seg;
} test_queue;

hso_urma_binding *test_queue_new(uint32_t id, uint8_t *src, uint8_t *dst, uint32_t size)
{
    assert(size > 2);
    test_queue *q = calloc(1, sizeof(*q));
    assert(q);
    q->ctx.uasid = 9;
    q->cq.urma_ctx = &q->ctx;
    q->send = (urma_jetty_t){.urma_ctx = &q->ctx, .jetty_id.id = id};
    q->send.jetty_cfg.jfs_cfg = (urma_jfs_cfg_t){.max_sge = 4, .jfc = &q->cq, .trans_mode = URMA_TM_RM};
    q->peer = (urma_target_jetty_t){.urma_ctx = &q->ctx, .id.uasid = 7, .type = URMA_JETTY, .trans_mode = URMA_TM_RM};
    q->src_seg.urma_ctx = q->dst_seg.urma_ctx = &q->ctx;
    q->src_seg.seg.len = q->dst_seg.seg.len = size;
    q->src_seg.seg.ubva.va = (uintptr_t)src;
    q->src_seg.seg.ubva.uasid = q->ctx.uasid;
    q->dst_seg.seg.ubva.va = (uintptr_t)dst;
    q->dst_seg.seg.ubva.uasid = q->peer.id.uasid;
    q->dst_seg.seg.attr.bs.access = URMA_ACCESS_WRITE;
    q->source = (hso_urma_slice){&q->src_seg, 1, size - 2};
    q->destination = (hso_urma_slice){&q->dst_seg, 1, size - 2};
    q->lane = (hso_urma_lane){&q->send, &q->peer, &q->cq, size, 4};
    q->binding = (hso_urma_binding){&q->lane, &q->source, &q->destination, id};
    return &q->binding;
}

void test_queue_free(hso_urma_binding *binding)
{
    free(binding);
}

void test_lost_reply(int value)
{
    lose_post_reply = value != 0;
}

void test_zero_completion(int value)
{
    zero_completion = value;
}

void test_reject_at(int index)
{
    reject_at = index;
}

void test_skip_polls(int count)
{
    skip_polls = count;
}

int test_post_calls(void)
{
    return post_calls;
}

void test_reset(void)
{
    n_pending = n_posts = n_polls = poll_error = 0;
    post_calls = skip_polls = 0;
    reject_at = -1;
    lose_post_reply = false;
    zero_completion = 0;
}

#else
int main(void)
{
    uint8_t src[32], dst[32];
    for (unsigned i = 0; i < sizeof(src); ++i)
        src[i] = (uint8_t)i;
    memset(dst, 0xfa, sizeof(dst));
    urma_context_t ctx = {.uasid = 9}, other = {.uasid = 11};
    urma_jfc_t cq = {.urma_ctx = &ctx};
    urma_jetty_t send = {.urma_ctx = &ctx, .jetty_id.id = 42};
    send.jetty_cfg.jfs_cfg = (urma_jfs_cfg_t){.max_sge = 4, .jfc = &cq, .trans_mode = URMA_TM_RM};
    urma_target_jetty_t peer = {.urma_ctx = &ctx, .id.uasid = 7, .type = URMA_JETTY, .trans_mode = URMA_TM_RM};
    hso_urma_lane lane = {&send, &peer, &cq, 16, 3};
    urma_target_seg_t source = {.urma_ctx = &ctx}, dest = {.urma_ctx = &ctx};
    source.seg.ubva.va = (uintptr_t)src;
    source.seg.len = sizeof(src);
    source.seg.ubva.uasid = ctx.uasid;
    dest.seg.ubva.va = (uintptr_t)dst;
    dest.seg.len = sizeof(dst);
    dest.seg.attr.bs.access = URMA_ACCESS_WRITE;
    dest.seg.ubva.uasid = peer.id.uasid;
    hso_urma_slice a = {&source, 3, 16}, b = {&dest, 5, 17};
    hso_urma_binding binding = {&lane, &a, &b, 42};
    const hso_urma_binding *connections[] = {&binding, &binding};
    assert(hso_urma_validate_bindings(connections, 1, a.size, b.size) == 0);
    assert(hso_urma_validate_bindings(connections, 2, a.size, b.size) == -EINVAL);
    assert(hso_urma_validate_bindings(connections, 1, a.size + 1, b.size) == -ERANGE);
    binding.local_jetty_id++;
    assert(hso_urma_validate_bindings(connections, 1, a.size, b.size) == -EXDEV);
    const hso_urma_range gather[] = {{2, 2}, {0, 3}, {2, 2}};
    int raw_status;
    assert(hso_urma_post_write(&lane, &a, &b, 1, gather, 3, 81, &raw_status) == 0 && !raw_status);
    assert(hso_urma_post_write(&lane, &a, &b, 10, gather, 1, 82, NULL) == 0);
    uint8_t expected[32];
    memset(expected, 0xfa, sizeof(expected));
    memcpy(expected + 6, (uint8_t[]){5, 6, 3, 4, 5, 5, 6}, 7);
    memcpy(expected + 15, (uint8_t[]){5, 6}, 2);
    assert(memcmp(dst, expected, sizeof(dst)) == 0);

    hso_urma_cqe records[32] = {0};
    assert(hso_urma_poll(&lane, records, 32) == 2 && n_polls == 1);
    assert(records[0].wr_id == 82 && records[0].nbytes == 2 && records[0].is_send_wr);
    assert(records[1].wr_id == 81 && records[1].nbytes == 7 && records[1].local_id == 42);
    assert(hso_urma_poll(&lane, records, 1) == 0);

    assert(hso_urma_post_write(&lane, &a, &b, UINT64_MAX, gather, 1, 1, NULL) == -ERANGE);
    const hso_urma_range overflow = {UINT64_MAX, 2};
    assert(hso_urma_post_write(&lane, &a, &b, 0, &overflow, 1, 1, NULL) == -ERANGE);
    hso_urma_slice huge = {&dest, 2, UINT64_MAX};
    assert(hso_urma_post_write(&lane, &a, &huge, 0, gather, 1, 1, NULL) == -ERANGE);
    assert(hso_urma_post_write(&lane, &a, &b, 16, gather, 2, 1, NULL) == -ERANGE);
    assert(hso_urma_post_write(&lane, &a, &b, 0, gather, 4, 1, NULL) == -E2BIG);
    lane.max_write_bytes = 6;
    assert(hso_urma_post_write(&lane, &a, &b, 0, gather, 3, 1, NULL) == -E2BIG);
    lane.max_write_bytes = 16;
    dest.urma_ctx = &other;
    assert(hso_urma_post_write(&lane, &a, &b, 0, gather, 1, 1, NULL) == -EXDEV);
    dest.urma_ctx = &ctx;
    dest.seg.ubva.uasid++;
    assert(hso_urma_post_write(&lane, &a, &b, 0, gather, 1, 1, NULL) == -EXDEV);
    dest.seg.ubva.uasid--;
    dest.seg.attr.bs.access = URMA_ACCESS_READ;
    assert(hso_urma_post_write(&lane, &a, &b, 0, gather, 1, 1, NULL) == -EACCES);
    dest.seg.attr.bs.access = URMA_ACCESS_WRITE;
    assert(n_posts == 2);

    lose_post_reply = true;
    assert(hso_urma_post_write(&lane, &a, &b, 10, gather, 1, 83, &raw_status) == HSO_URMA_POST_UNKNOWN);
    assert(raw_status == URMA_FAIL && n_posts == 3);
    pending[n_pending - 1].status = URMA_CR_REM_ACCESS_ABORT_ERR;
    pending_cqs[n_pending] = &cq;
    pending[n_pending++] = (urma_cr_t){
        .status = URMA_CR_WR_FLUSH_ERR_DONE, .flag.bs.jetty = 1, .user_ctx = 83, .local_id = 42,
    };
    assert(hso_urma_poll(&lane, records, 2) == 2);
    assert(!records[0].is_send_wr && !records[0].wr_id && records[0].status == URMA_CR_WR_FLUSH_ERR_DONE);
    assert(records[1].is_send_wr && records[1].wr_id == 83 && records[1].status == URMA_CR_REM_ACCESS_ABORT_ERR);
    poll_error = -EIO;
    assert(hso_urma_poll(&lane, records, 2) == -EIO);
    const hso_urma_write chain[] = {{1, 0, 1}, {2, 16, 2}};
    uint32_t accepted, sweeps;
    assert(hso_urma_post_chain(&lane, &a, &b, chain, 2, gather, 3, &accepted, &raw_status) == -ERANGE);
    assert(hso_urma_post_chain(&lane, &a, &b, chain, 2, gather, 2, &accepted, &raw_status) == -EINVAL);
    assert(hso_urma_post_chain(&lane, &a, &b, chain, 33, gather, 3, &accepted, &raw_status) == -E2BIG);
    assert(hso_urma_post_chain(&lane, &a, &b, chain, 2, gather, 257, &accepted, &raw_status) == -E2BIG);
    assert(accepted == 0 && n_posts == 3 && post_calls == 3);
    hso_urma_poll_queue q = {.lane = &lane, .events = records};
    assert(hso_urma_poll_many(&q, 1, 65, 1, &sweeps) == -EINVAL);
    assert(hso_urma_poll_many(&q, 1, 1, 65, &sweeps) == -EINVAL);
    assert(hso_urma_poll_many(&q, 1, 1, 2, &sweeps) == -EIO && sweeps == 1);
    poll_error = 0;
    assert(hso_urma_poll_many(&q, 1, 32, 2, &sweeps) == 0 && sweeps == 3);
    puts("scoped URMA WRITE, SGE gather and batched CQE checks passed");
    return 0;
}
#endif
