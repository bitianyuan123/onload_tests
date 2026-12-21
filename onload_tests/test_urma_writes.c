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
    const bool read = wr->opcode == URMA_OPC_READ;
    assert((read || wr->opcode == URMA_OPC_WRITE) && wr->flag.bs.complete_enable);
    const urma_sg_t *local = read ? &wr->rw.dst : &wr->rw.src;
    const urma_sg_t *remote = read ? &wr->rw.src : &wr->rw.dst;
    assert(local->num_sge > 0 && remote->num_sge == 1);
    assert(wr->tjetty->urma_ctx == send->urma_ctx);
    urma_sge_t single = remote->sge[0];
    assert(single.tseg->urma_ctx == send->urma_ctx && !single.user_tseg);
    if (read) {
        assert(local->num_sge <= HSO_URMA_MAX_READ_DST_SGE);
        assert(single.tseg->seg.ubva.uasid == wr->tjetty->id.uasid);
    }
    uint32_t size = 0;
    for (uint32_t i = 0; i < local->num_sge; ++i) {
        urma_sge_t part = local->sge[i];
        assert(part.tseg->urma_ctx == send->urma_ctx && !part.user_tseg && part.len <= single.len - size);
        void *remote_addr = (void *)(uintptr_t)(single.addr + size);
        void *local_addr = (void *)(uintptr_t)part.addr;
        if (read) {
            assert(part.tseg->seg.ubva.uasid == send->urma_ctx->uasid);
            memcpy(local_addr, remote_addr, part.len);
        } else {
            memcpy(remote_addr, local_addr, part.len);
        }
        size += part.len;
    }
    assert(size == single.len && n_pending < 128);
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

hso_urma_binding *test_sibling_source(hso_urma_binding *primary, uint8_t *src, uint32_t size)
{
    hso_urma_binding *other = test_queue_new(primary->local_jetty_id, src, src, size);
    other->lane = primary->lane;
    other->destination = primary->destination;
    other->source->segment->urma_ctx = primary->lane->send->urma_ctx;
    return other;
}

hso_urma_binding *test_read_queue_new(uint32_t id, uint8_t *src, uint8_t *dst, uint32_t size)
{
    test_queue *q = (test_queue *)test_queue_new(id, src, dst, size);
    q->src_seg.seg.ubva.uasid = q->peer.id.uasid;
    q->src_seg.seg.attr.bs.access = URMA_ACCESS_READ;
    q->dst_seg.seg.ubva.uasid = q->ctx.uasid;
    q->dst_seg.seg.attr.bs.access = URMA_ACCESS_LOCAL_ONLY;
    q->lane.max_src_sge = q->send.jetty_cfg.jfs_cfg.max_sge = HSO_URMA_MAX_READ_DST_SGE;
    return &q->binding;
}

hso_urma_binding *test_read_sibling(hso_urma_binding *primary, uint8_t *src, uint32_t size)
{
    hso_urma_binding *other = test_sibling_source(primary, src, size);
    other->source->segment->seg.attr.bs.access = URMA_ACCESS_READ;
    other->source->segment->seg.ubva.uasid = primary->lane->peer->id.uasid;
    return other;
}

hso_urma_binding *test_read_lease(uint32_t id, uint8_t *src, uint8_t *dst, uint32_t size, uint32_t local_size)
{
    test_queue *q = (test_queue *)test_read_queue_new(id, src, dst, size);
    q->source.offset = 0;
    q->source.size = size;
    q->dst_seg.seg.len = local_size;
    q->destination.offset = 0;
    q->destination.size = local_size;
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
    hso_urma_range authorized[] = {{(uintptr_t)src + 3, a.size}, {(uintptr_t)src + 3, a.size}};
    uint32_t per_rail[] = {1, 1};
    assert(hso_urma_validate_routed_bindings(connections, authorized, per_rail, 1, 1, b.size) == 0);
    assert(hso_urma_validate_routed_bindings(connections, authorized, per_rail, 2, 2, b.size) == -EINVAL);
    assert(hso_urma_validate_routed_bindings(connections, authorized, per_rail, 1, 2, b.size) == -EINVAL);
    per_rail[0] = 2;
    assert(hso_urma_validate_routed_bindings(connections, authorized, per_rail, 1, 2, b.size) == 0);
    assert(hso_urma_validate_routed_bindings(connections, authorized, per_rail, 1, 1, b.size) == -EINVAL);
    authorized[1].offset++;
    assert(hso_urma_validate_routed_bindings(connections, authorized, per_rail, 1, 2, b.size) == -EXDEV);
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

    lose_post_reply = false;
    n_posts = post_calls = 0;
    memset(dst, 0xfa, sizeof(dst));
    lane.max_src_sge = send.jetty_cfg.jfs_cfg.max_sge = 7;
    source.seg.ubva.uasid = peer.id.uasid;
    source.seg.attr.bs.access = URMA_ACCESS_READ;
    dest.seg.ubva.uasid = ctx.uasid;
    dest.seg.attr.bs.access = URMA_ACCESS_LOCAL_ONLY;
    hso_urma_read reads[] = {{1, 91, 6}, {11, 92, 1}};
    hso_urma_range scatter[] = {{14, 1}, {0, 1}, {4, 1}, {6, 1}, {8, 1}, {10, 1}, {12, 2}};
#define READ_CHAIN(n, m) hso_urma_post_read_chain(&lane, &a, &b, reads, n, scatter, m, &accepted, &raw_status)
    assert(READ_CHAIN(33, 7) == -E2BIG);
    assert(READ_CHAIN(2, 257) == -E2BIG);
    assert(READ_CHAIN(2, 6) == -EINVAL && READ_CHAIN(1, 7) == -EINVAL);
    reads[0].count = 7;
    assert(READ_CHAIN(1, 7) == -E2BIG);
    reads[0].count = 6;
    send.jetty_cfg.jfs_cfg.max_sge = 5;
    assert(READ_CHAIN(2, 7) == -E2BIG);
    lane.max_src_sge = send.jetty_cfg.jfs_cfg.max_sge = 6;
    lane.max_write_bytes = 5;
    assert(READ_CHAIN(2, 7) == -E2BIG);
    lane.max_write_bytes = 16;
    reads[1].src_offset = UINT64_MAX;
    assert(READ_CHAIN(2, 7) == -ERANGE);
    reads[1].src_offset = 15;
    assert(READ_CHAIN(2, 7) == -ERANGE);
    reads[1].src_offset = 11;
    reads[1].wr_id = 91;
    assert(READ_CHAIN(2, 7) == -EINVAL);
    reads[1].wr_id = 92;
    scatter[1].offset = 4;
    assert(READ_CHAIN(2, 7) == -EINVAL);
    scatter[1].offset = 0;
    scatter[6].offset = 13;
    assert(READ_CHAIN(2, 7) == -EINVAL);
    scatter[6].offset = 16;
    assert(READ_CHAIN(2, 7) == -ERANGE);
    scatter[6].offset = 12;
    scatter[6].length = 0;
    assert(READ_CHAIN(2, 7) == -ERANGE);
    scatter[6].length = 2;
    source.seg.ubva.uasid++;
    assert(READ_CHAIN(2, 7) == -EXDEV);
    source.seg.ubva.uasid--;
    dest.seg.ubva.uasid++;
    assert(READ_CHAIN(2, 7) == -EXDEV);
    dest.seg.ubva.uasid--;
    source.seg.attr.bs.access = URMA_ACCESS_WRITE;
    assert(READ_CHAIN(2, 7) == -EACCES);
    source.seg.attr.bs.access = URMA_ACCESS_READ | URMA_ACCESS_WRITE;
    assert(READ_CHAIN(2, 7) == -EACCES);
    source.seg.attr.bs.access = URMA_ACCESS_READ | URMA_ACCESS_ATOMIC;
    assert(READ_CHAIN(2, 7) == -EACCES);
    source.seg.attr.bs.access = URMA_ACCESS_READ | URMA_ACCESS_LOCAL_ONLY;
    assert(READ_CHAIN(2, 7) == -EACCES);
    source.seg.attr.bs.access = URMA_ACCESS_READ;
    dest.seg.attr.bs.access = URMA_ACCESS_READ | URMA_ACCESS_WRITE | URMA_ACCESS_ATOMIC;
    assert(READ_CHAIN(2, 7) == -EACCES);
    dest.seg.attr.bs.access = URMA_ACCESS_LOCAL_ONLY;
    assert(!accepted && !raw_status && !n_posts && !post_calls);

    assert(READ_CHAIN(2, 7) == 0 && accepted == 2 && !raw_status && post_calls == 1);
    memset(expected, 0xfa, sizeof(expected));
    for (unsigned i = 0; i < 6; ++i)
        expected[5 + scatter[i].offset] = src[4 + i];
    memcpy(expected + 17, src + 14, 2);
    assert(!memcmp(dst, expected, sizeof(dst)));
    assert(hso_urma_poll(&lane, records, 32) == 2);
    assert(records[0].wr_id == 92 && records[0].nbytes == 2 && records[0].is_send_wr);
    assert(records[1].wr_id == 91 && records[1].nbytes == 6 && records[1].local_id == 42);
    memset(dst, 0xfa, sizeof(dst));
    reject_at = 0;
    assert(READ_CHAIN(2, 7) == HSO_URMA_POST_PARTIAL && !accepted && raw_status == URMA_FAIL && !n_pending);
    reject_at = 1;
    assert(READ_CHAIN(2, 7) == HSO_URMA_POST_PARTIAL && accepted == 1 && raw_status == URMA_FAIL);
    memset(expected + 17, 0xfa, 2);
    assert(!memcmp(dst, expected, sizeof(dst)));
    assert(hso_urma_poll(&lane, records, 32) == 1 && records[0].wr_id == 91);
    reject_at = -1;
    lose_post_reply = true;
    assert(READ_CHAIN(2, 7) == HSO_URMA_POST_UNKNOWN && !accepted && raw_status == URMA_FAIL);
    assert(hso_urma_poll(&lane, records, 32) == 2 && !n_pending);
#undef READ_CHAIN
    puts("scoped URMA READ, SGE scatter and partial post checks passed");
    return 0;
}
#endif
