#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif
#include "urma_binding.h"

#include <errno.h>
#include <string.h>
#include <time.h>

static int check_lane(const hso_urma_lane *lane)
{
    if (!lane || !lane->send || !lane->send->urma_ctx || !lane->peer || !lane->cq)
        return -EINVAL;
    if (lane->send->urma_ctx != lane->peer->urma_ctx || lane->send->urma_ctx != lane->cq->urma_ctx ||
        lane->send->jetty_cfg.jfs_cfg.jfc != lane->cq)
        return -EXDEV;
    return 0;
}

static int slice_base(const hso_urma_slice *slice, urma_context_t *ctx, uint64_t *base)
{
    if (!slice || !slice->segment || !slice->size)
        return -EINVAL;
    if (slice->segment->urma_ctx != ctx)
        return -EXDEV;
    const urma_seg_t *seg = &slice->segment->seg;
    if (seg->len > UINT64_MAX - seg->ubva.va || slice->offset > seg->len ||
        slice->size > seg->len - slice->offset)
        return -ERANGE;
    *base = seg->ubva.va + slice->offset;
    return 0;
}

int hso_urma_validate_bindings(const hso_urma_binding *const *bindings, uint32_t count,
                               uint64_t source_size, uint64_t destination_size)
{
    if (!bindings || !count || !source_size || !destination_size)
        return -EINVAL;
    for (uint32_t i = 0; i < count; i++) {
        const hso_urma_binding *b = bindings[i];
        if (!b)
            return -EINVAL;
        int ret = check_lane(b->lane);
        if (ret)
            return ret;
        if (b->local_jetty_id != b->lane->send->jetty_id.id)
            return -EXDEV;
        uint64_t base;
        urma_context_t *ctx = b->lane->send->urma_ctx;
        ret = slice_base(b->source, ctx, &base);
        if (ret)
            return ret;
        ret = slice_base(b->destination, ctx, &base);
        if (ret)
            return ret;
        if (b->source->size != source_size || b->destination->size != destination_size)
            return -ERANGE;
        for (uint32_t j = 0; j < i; j++) {
            if (bindings[j]->lane->cq == b->lane->cq)
                return -EINVAL;
        }
    }
    return 0;
}

int hso_urma_validate_routed_bindings(const hso_urma_binding *const *bindings, const hso_urma_range *views,
                                      const uint32_t *counts, uint32_t rails, uint32_t total,
                                      uint64_t destination_size)
{
    if (!bindings || !views || !counts || !rails || rails > 256 || total < rails || total > rails * 64)
        return -EINVAL;
    uint32_t start = 0;
    for (uint32_t i = 0; i < rails; ++i) {
        if (!counts[i] || counts[i] > 64 || counts[i] > total - start)
            return -EINVAL;
        const hso_urma_binding *first = bindings[start];
        for (uint32_t j = start; j < start + counts[i]; ++j) {
            int ret = hso_urma_validate_bindings(bindings + j, 1, views[j].length, destination_size);
            if (ret)
                return ret;
            const hso_urma_binding *b = bindings[j];
            if (b->lane != first->lane || b->destination != first->destination ||
                b->source->segment->seg.ubva.va + b->source->offset != views[j].offset)
                return -EXDEV;
        }
        uint32_t previous = 0;
        for (uint32_t j = 0; j < i; ++j) {
            if (first->lane->cq == bindings[previous]->lane->cq)
                return -EINVAL;
            previous += counts[j];
        }
        start += counts[i];
    }
    return start == total ? 0 : -EINVAL;
}

static int prepare_rw(const hso_urma_lane *lane, const hso_urma_slice *local_slice,
                      const hso_urma_slice *remote_slice, uint64_t remote_offset,
                      const hso_urma_range *ranges, uint32_t count, uint64_t wr_id,
                      urma_jfs_wr_t *wr, urma_sge_t *sges, urma_sge_t *single, bool read,
                      const hso_urma_slice *const *sources)
{
    int ret = check_lane(lane);
    if (ret)
        return ret;
    const urma_jfs_cfg_t *jfs = &lane->send->jetty_cfg.jfs_cfg;
    if (!ranges || !count || !lane->max_write_bytes || !lane->max_src_sge)
        return -EINVAL;
    if (count > (read ? HSO_URMA_MAX_READ_DST_SGE : HSO_URMA_MAX_SRC_SGE) ||
        count > lane->max_src_sge || (jfs->max_sge && count > jfs->max_sge))
        return -E2BIG;
    if (jfs->trans_mode != lane->peer->trans_mode ||
        (jfs->trans_mode != URMA_TM_RM && jfs->trans_mode != URMA_TM_RC))
        return -EINVAL;
    if (jfs->trans_mode == URMA_TM_RC && lane->send->remote_jetty != lane->peer)
        return -EXDEV;
    urma_context_t *ctx = lane->send->urma_ctx;
    uint64_t local_base, remote_base;
    ret = slice_base(local_slice, ctx, &local_base);
    if (ret)
        return ret;
    ret = slice_base(remote_slice, ctx, &remote_base);
    if (ret)
        return ret;
    const urma_ubva_t *local = &local_slice->segment->seg.ubva;
    const urma_ubva_t *remote = &remote_slice->segment->seg.ubva;
    if (local->uasid != ctx->uasid || memcmp(local->eid.raw, ctx->eid.raw, URMA_EID_SIZE) ||
        remote->uasid != lane->peer->id.uasid ||
        memcmp(remote->eid.raw, lane->peer->id.eid.raw, URMA_EID_SIZE))
        return -EXDEV;
    /* A self-imported BAR1 tseg may match the local EID but lacks a local token_id. */
    if (read && local_slice->segment->seg.attr.bs.access != URMA_ACCESS_LOCAL_ONLY &&
        !local_slice->segment->token_id)
        return -EACCES;
    uint32_t access = remote_slice->segment->seg.attr.bs.access;
    if (!(access & (read ? URMA_ACCESS_READ : URMA_ACCESS_WRITE)) || (access & URMA_ACCESS_LOCAL_ONLY))
        return -EACCES;
    if (read && (access & (URMA_ACCESS_WRITE | URMA_ACCESS_ATOMIC)))
        return -EACCES;
    uint32_t bytes = 0;
    for (uint32_t i = 0; i < count; ++i) {
        if (sources && sources[i] != local_slice) {
            local_slice = sources[i];
            ret = slice_base(local_slice, ctx, &local_base);
            if (ret)
                return ret;
            local = &local_slice->segment->seg.ubva;
            if (local->uasid != ctx->uasid || memcmp(local->eid.raw, ctx->eid.raw, URMA_EID_SIZE))
                return -EXDEV;
        }
        uint64_t off = ranges[i].offset, len = ranges[i].length;
        if (!len || off > local_slice->size || len > local_slice->size - off)
            return -ERANGE;
        if (len > lane->max_write_bytes - bytes)
            return -E2BIG;
        sges[i] = (urma_sge_t){.addr = local_base + off, .len = (uint32_t)len, .tseg = local_slice->segment};
        bytes += (uint32_t)len;
    }
    if (remote_offset > remote_slice->size || bytes > remote_slice->size - remote_offset)
        return -ERANGE;
    *single = (urma_sge_t){.addr = remote_base + remote_offset, .len = bytes, .tseg = remote_slice->segment};
    *wr = (urma_jfs_wr_t){
        .opcode = read ? URMA_OPC_READ : URMA_OPC_WRITE, .tjetty = lane->peer, .user_ctx = wr_id,
        .rw = {.src = {.sge = read ? single : sges, .num_sge = read ? 1 : count},
               .dst = {.sge = read ? sges : single, .num_sge = read ? count : 1}},
    };
    wr->flag.bs.complete_enable = URMA_COMPLETE_ENABLE;
    return 0;
}

int hso_urma_post_write(const hso_urma_lane *lane, const hso_urma_slice *source,
                        const hso_urma_slice *destination, uint64_t dst_offset,
                        const hso_urma_range *src_sges, uint32_t count, uint64_t wr_id,
                        int *provider_status)
{
    if (provider_status)
        *provider_status = 0;
    if (!count || count > HSO_URMA_MAX_SRC_SGE)
        return count ? -E2BIG : -EINVAL;
    urma_sge_t sges[count], dst;
    urma_jfs_wr_t wr;
    int ret = prepare_rw(lane, source, destination, dst_offset, src_sges, count, wr_id, &wr, sges, &dst, false, NULL);
    if (ret)
        return ret;
    urma_jfs_wr_t *bad_wr = NULL;
    ret = urma_post_jetty_send_wr(lane->send, &wr, &bad_wr);
    if (provider_status)
        *provider_status = ret;
    return ret == URMA_SUCCESS && !bad_wr ? 0 : HSO_URMA_POST_UNKNOWN;
}

static int post_chain(const hso_urma_lane *lane, urma_jfs_wr_t *wrs, uint32_t count, uint32_t *accepted,
                      int *provider_status)
{
    urma_jfs_wr_t *bad = NULL;
    *provider_status = urma_post_jetty_send_wr(lane->send, wrs, &bad);
    if (*provider_status == URMA_SUCCESS && !bad) {
        *accepted = count;
        return 0;
    }
    if (*provider_status != URMA_SUCCESS && bad) {
        for (uint32_t i = 0; i < count; ++i) {
            if (bad == &wrs[i]) {
                *accepted = i;
                return HSO_URMA_POST_PARTIAL;
            }
        }
    }
    return HSO_URMA_POST_UNKNOWN;
}

static int write_chain(const hso_urma_lane *lane, const hso_urma_slice *source,
                        const hso_urma_slice *destination, const hso_urma_write *writes, uint32_t count,
                        const hso_urma_range *src_sges, uint32_t range_count, uint32_t *accepted,
                        int *provider_status, const hso_urma_slice *const *sources)
{
    if (!accepted || !provider_status)
        return -EINVAL;
    *accepted = 0;
    *provider_status = 0;
    if (!writes || !src_sges || !count || !range_count)
        return -EINVAL;
    if (count > HSO_URMA_CHAIN_MAX || range_count > HSO_URMA_CHAIN_SGES)
        return -E2BIG;
    urma_jfs_wr_t wrs[count];
    urma_sge_t dst[count], src[range_count];
    uint32_t at = 0;
    for (uint32_t i = 0; i < count; ++i) {
        const hso_urma_write *req = &writes[i];
        if (!req->count || req->count > range_count - at)
            return -EINVAL;
        int rc = prepare_rw(lane, sources ? sources[at] : source, destination, req->dst_offset,
                            src_sges + at, req->count, req->wr_id, &wrs[i], src + at, &dst[i], false,
                            sources ? sources + at : NULL);
        if (rc)
            return rc;
        if (i)
            wrs[i - 1].next = &wrs[i];
        at += req->count;
    }
    if (at != range_count)
        return -EINVAL;
    return post_chain(lane, wrs, count, accepted, provider_status);
}

int hso_urma_post_chain(const hso_urma_lane *lane, const hso_urma_slice *source,
                        const hso_urma_slice *destination, const hso_urma_write *writes, uint32_t count,
                        const hso_urma_range *src_sges, uint32_t range_count, uint32_t *accepted,
                        int *provider_status)
{
    return write_chain(lane, source, destination, writes, count, src_sges, range_count, accepted, provider_status, NULL);
}

int hso_urma_post_vector_chain(const hso_urma_lane *lane, const hso_urma_slice *const *sources,
                        const hso_urma_slice *destination, const hso_urma_write *writes, uint32_t count,
                        const hso_urma_range *src_sges, uint32_t range_count, uint32_t *accepted,
                        int *provider_status)
{
    return write_chain(lane, NULL, destination, writes, count, src_sges, range_count, accepted, provider_status, sources);
}

static int read_chain(const hso_urma_lane *lane, const hso_urma_slice *source,
                             const hso_urma_slice *destination, const hso_urma_read *reads, uint32_t count,
                             const hso_urma_range *dst_sges, uint32_t range_count, uint32_t *accepted,
                             int *provider_status, const hso_urma_slice *const *sources)
{
    if (!accepted || !provider_status)
        return -EINVAL;
    *accepted = 0;
    *provider_status = 0;
    if (!reads || !dst_sges || !count || !range_count)
        return -EINVAL;
    if (count > HSO_URMA_CHAIN_MAX || range_count > HSO_URMA_CHAIN_SGES)
        return -E2BIG;
    urma_jfs_wr_t wrs[count];
    urma_sge_t src[count], dst[range_count];
    uint32_t at = 0;
    uint64_t end = 0;
    for (uint32_t i = 0; i < count; ++i) {
        const hso_urma_read *req = &reads[i];
        if (req->count > range_count - at)
            return -EINVAL;
        for (uint32_t j = 0; j < i; ++j) {
            if (req->wr_id == reads[j].wr_id)
                return -EINVAL;
        }
        int rc = prepare_rw(lane, destination, sources ? sources[i] : source, req->src_offset, dst_sges + at,
                            req->count, req->wr_id, &wrs[i], dst + at, &src[i], true, NULL);
        if (rc)
            return rc;
        if (i)
            wrs[i - 1].next = &wrs[i];
        for (uint32_t next = at + req->count; at < next; ++at) {
            uint64_t lo = dst_sges[at].offset, hi = lo + dst_sges[at].length;
            if (lo < end) {
                for (uint32_t j = 0; j < at; ++j) {
                    if (lo < dst_sges[j].offset + dst_sges[j].length && dst_sges[j].offset < hi)
                        return -EINVAL;
                }
            }
            if (hi > end)
                end = hi;
        }
    }
    if (at != range_count)
        return -EINVAL;
    return post_chain(lane, wrs, count, accepted, provider_status);
}

int hso_urma_post_read_chain(const hso_urma_lane *lane, const hso_urma_slice *source,
                             const hso_urma_slice *destination, const hso_urma_read *reads, uint32_t count,
                             const hso_urma_range *dst_sges, uint32_t range_count, uint32_t *accepted,
                             int *provider_status)
{
    return read_chain(lane, source, destination, reads, count, dst_sges, range_count, accepted, provider_status, NULL);
}

int hso_urma_post_read_vector_chain(const hso_urma_lane *lane, const hso_urma_slice *const *sources,
                             const hso_urma_slice *destination, const hso_urma_read *reads, uint32_t count,
                             const hso_urma_range *dst_sges, uint32_t range_count, uint32_t *accepted,
                             int *provider_status)
{
    return read_chain(lane, NULL, destination, reads, count, dst_sges, range_count, accepted, provider_status, sources);
}

static int poll_bounded(const hso_urma_lane *lane, hso_urma_cqe *events, uint32_t capacity)
{
    int ret = check_lane(lane);
    if (ret)
        return ret;
    if (!events || !capacity)
        return -EINVAL;
    int limit = (int)capacity;
    urma_cr_t records[capacity];
    memset(records, 0, sizeof(records));
    int count = urma_poll_jfc(lane->cq, limit, records);
    if (count > limit)
        return -EPROTO;
    for (int i = 0; i < count; ++i) {
        const urma_cr_t *cr = &records[i];
        bool send_wr = !cr->flag.bs.s_r && cr->flag.bs.jetty &&
                       cr->status != URMA_CR_WR_SUSPEND_DONE && cr->status != URMA_CR_WR_FLUSH_ERR_DONE;
        events[i] = (hso_urma_cqe){
            .wr_id = send_wr ? cr->user_ctx : 0, .local_id = cr->local_id,
            .status = (uint32_t)cr->status, .nbytes = cr->completion_len, .is_send_wr = send_wr,
        };
    }
    return count;
}

int hso_urma_poll(const hso_urma_lane *lane, hso_urma_cqe *events, uint32_t capacity)
{
    return poll_bounded(lane, events, capacity < HSO_URMA_POLL_BATCH ? capacity : HSO_URMA_POLL_BATCH);
}

int hso_urma_poll_many(hso_urma_poll_queue *queues, uint32_t count, uint32_t capacity,
                       uint32_t spin_polls, uint32_t *sweeps)
{
    if (!queues || !sweeps || !count || count > 256 || !capacity ||
        capacity > HSO_URMA_CQ_MAX || spin_polls > HSO_URMA_SPIN_MAX)
        return -EINVAL;
    int total = 0;
    *sweeps = 0;
    do {
        ++*sweeps;
        for (uint32_t i = 0; i < count; ++i) {
            int rc = poll_bounded(queues[i].lane, queues[i].events, capacity);
            if (rc < 0)
                return rc;
            queues[i].count = (uint32_t)rc;
            total += rc;
        }
    } while (!total && *sweeps <= spin_polls);
    return total;
}

static uint64_t append_clock_ns(void)
{
    struct timespec t;
    return clock_gettime(CLOCK_MONOTONIC, &t) ? 0 : (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

int hso_urma_append_one(const hso_urma_binding *b, uint64_t src_offset, uint64_t dst_offset,
                        uint64_t length, uint64_t wr_id, uint32_t spins, hso_urma_append_result *r)
{
    if (!b || !r || spins > HSO_URMA_SPIN_MAX)
        return -EINVAL;
    *r = (hso_urma_append_result){0};
    hso_urma_write wr = {wr_id, dst_offset, 1};
    hso_urma_range range = {src_offset, length};
    uint64_t start = append_clock_ns();
    int status = 0;
    int ret = hso_urma_post_chain(b->lane, b->source, b->destination, &wr, 1, &range, 1, &r->accepted, &status);
    uint64_t posted = append_clock_ns();
    r->provider_status = status;
    if (start && posted >= start)
        r->post_ns = posted - start;
    if (ret)
        return ret;
    hso_urma_cqe events[2];
    int n;
    do {
        ++r->polls;
        n = poll_bounded(b->lane, events, 2);
    } while (!n && r->polls <= spins);
    uint64_t end = append_clock_ns();
    if (posted && end >= posted)
        r->poll_ns = end - posted;
    if (n < 0 || n > 1)
        return HSO_URMA_POST_UNKNOWN;
    if (n) {
        r->completion = events[0];
        r->completed = 1;
    }
    return 0;
}
