#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif

#include "lab_batch.h"

#include <errno.h>
#include <stdatomic.h>
#include <string.h>
#include <time.h>

enum { SLOT_BITS = 12, MAX_DEPTH = 1 << SLOT_BITS, READ_SGES = 6, WRITE_SGES = 13 };

typedef struct {
    uint64_t id;
    uint32_t bytes;
} pending_wr;

typedef struct {
    const hso_urma_lane *lane;
    const hso_urma_slice *sources, *dst;
    const hso_lab_range *ranges;
    const uint32_t *compact;
    uint32_t count, index, sge_limit, max_wrs;
    uint64_t consumed, serial;
    bool read;
} plan;

static _Atomic uint64_t next_serial = 1;

static uint64_t monotonic_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000 + ts.tv_nsec;
}

static uint32_t min_u32(uint32_t a, uint32_t b)
{
    return a < b ? a : b;
}

static int check_slice(const hso_urma_lane *lane, const hso_urma_slice *slice, uint32_t access)
{
    const urma_context_t *ctx = lane->send->urma_ctx;
    if (!slice->segment || !slice->size || slice->segment->urma_ctx != ctx)
        return -EINVAL;
    const urma_seg_t *seg = &slice->segment->seg;
    if (seg->len > UINT64_MAX - seg->ubva.va || slice->offset > seg->len ||
        slice->size > seg->len - slice->offset)
        return -ERANGE;
    const urma_eid_t *eid = access ? &lane->peer->id.eid : &ctx->eid;
    uint32_t uasid = access ? lane->peer->id.uasid : ctx->uasid;
    if (seg->ubva.uasid != uasid || memcmp(seg->ubva.eid.raw, eid->raw, URMA_EID_SIZE))
        return -EXDEV;
    if (access && (!(seg->attr.bs.access & access) || (seg->attr.bs.access & URMA_ACCESS_LOCAL_ONLY)))
        return -EACCES;
    if (access == URMA_ACCESS_READ && seg->attr.bs.access != URMA_ACCESS_READ)
        return -EACCES;
    return 0;
}

static inline hso_lab_range range_at(const plan *p, uint32_t index)
{
    if (!p->compact)
        return p->ranges[index];
    const uint32_t *r = p->compact + (size_t)index * 4;
    return (hso_lab_range){r[1], r[2], r[3], r[0], 0};
}

static int validate(plan *p, uint32_t source_count)
{
    const hso_urma_lane *lane = p->lane;
    if (!lane || !lane->send || !lane->send->urma_ctx || !lane->peer || !lane->cq ||
        !lane->max_write_bytes || !lane->max_src_sge || !p->dst || !p->sources ||
        !source_count || (!p->ranges && !p->compact) || !p->count)
        return -EINVAL;
    const urma_jfs_cfg_t *sq = &lane->send->jetty_cfg.jfs_cfg;
    if (lane->send->urma_ctx != lane->peer->urma_ctx || lane->send->urma_ctx != lane->cq->urma_ctx ||
        sq->jfc != lane->cq || sq->trans_mode != lane->peer->trans_mode ||
        (sq->trans_mode != URMA_TM_RM && sq->trans_mode != URMA_TM_RC) ||
        (sq->trans_mode == URMA_TM_RC && lane->send->remote_jetty != lane->peer))
        return -EXDEV;
    int rc = check_slice(lane, p->dst, p->read ? 0 : URMA_ACCESS_WRITE);
    if (rc)
        return rc;
    uint64_t next_dst = 0, max_wrs = 0;
    uint32_t previous = UINT32_MAX;
    for (uint32_t i = 0; i < p->count; ++i) {
        hso_lab_range row = range_at(p, i);
        const hso_lab_range *r = &row;
        if (r->source_index >= source_count || r->reserved || !r->length || r->dst_offset < next_dst ||
            (p->compact && r->dst_offset != next_dst))
            return -EINVAL;
        const hso_urma_slice *source = &p->sources[r->source_index];
        if (r->source_index != previous) {
            previous = r->source_index;
            rc = check_slice(lane, source, p->read ? URMA_ACCESS_READ : 0);
            if (rc)
                return rc;
        }
        if (r->src_offset > source->size || r->length > source->size - r->src_offset ||
            r->dst_offset > p->dst->size || r->length > p->dst->size - r->dst_offset)
            return -ERANGE;
        next_dst = r->dst_offset + r->length;
        max_wrs += 1 + (r->length - 1) / lane->max_write_bytes;
        if (max_wrs > UINT32_MAX)
            return -E2BIG;
    }
    p->max_wrs = (uint32_t)max_wrs;
    p->serial = atomic_fetch_add_explicit(&next_serial, max_wrs, memory_order_relaxed);
    p->sge_limit = min_u32(p->sge_limit, lane->max_src_sge);
    if (sq->max_sge)
        p->sge_limit = min_u32(p->sge_limit, sq->max_sge);
    return 0;
}

static uint64_t base(const hso_urma_slice *s)
{
    return s->segment->seg.ubva.va + s->offset;
}

static void build_wr(plan *p, uint32_t slot, urma_jfs_wr_t *wr,
                     urma_sge_t *remote, urma_sge_t *local)
{
    uint32_t bytes = 0, n = 0;
    while (p->index < p->count && bytes < p->lane->max_write_bytes) {
        hso_lab_range row = range_at(p, p->index);
        const hso_lab_range *r = &row;
        const hso_urma_slice *source = &p->sources[r->source_index];
        uint64_t src = base(source) + r->src_offset + p->consumed;
        uint64_t dst = base(p->dst) + r->dst_offset + p->consumed;
        uint64_t ra = p->read ? src : dst, la = p->read ? dst : src;
        urma_target_seg_t *rs = (p->read ? source : p->dst)->segment;
        urma_target_seg_t *ls = (p->read ? p->dst : source)->segment;
        if (!bytes)
            *remote = (urma_sge_t){.addr = ra, .tseg = rs};
        if (remote->tseg != rs || remote->addr + bytes != ra)
            break;

        uint32_t size = p->lane->max_write_bytes - bytes;
        if (r->length - p->consumed < size)
            size = (uint32_t)(r->length - p->consumed);
        if (n && local[n - 1].tseg == ls && local[n - 1].addr + local[n - 1].len == la)
            local[n - 1].len += size;
        else if (n < p->sge_limit)
            local[n++] = (urma_sge_t){.addr = la, .tseg = ls, .len = size};
        else
            break;
        bytes += size;
        p->consumed += size;
        if (p->consumed == r->length) {
            p->consumed = 0;
            ++p->index;
        }
    }
    remote->len = bytes;
    urma_sg_t rsg = {.sge = remote, .num_sge = 1}, lsg = {.sge = local, .num_sge = n};
    *wr = (urma_jfs_wr_t){
        .opcode = p->read ? URMA_OPC_READ : URMA_OPC_WRITE,
        .tjetty = p->lane->peer, .user_ctx = (p->serial++ << SLOT_BITS) | slot,
        .rw = {.src = p->read ? rsg : lsg, .dst = p->read ? lsg : rsg},
    };
    wr->flag.bs.complete_enable = URMA_COMPLETE_ENABLE;
}

static int post_chain(plan *p, uint32_t limit, const uint16_t *free_slots, pending_wr *pending,
                      uint32_t *inflight, uint64_t *stats)
{
    urma_jfs_wr_t wrs[HSO_URMA_CHAIN_MAX], *bad = NULL;
    urma_sge_t remotes[HSO_URMA_CHAIN_MAX], locals[HSO_URMA_CHAIN_MAX][WRITE_SGES];
    uint32_t n = 0;
    while (p->index < p->count && n < limit) {
        build_wr(p, free_slots[n], &wrs[n], &remotes[n], locals[n]);
        if (n)
            wrs[n - 1].next = &wrs[n];
        ++n;
    }
    uint64_t start = monotonic_ns();
    int rc = urma_post_jetty_send_wr(p->lane->send, wrs, &bad);
    stats[HSO_LAB_POST_NS] += monotonic_ns() - start;
    ++stats[HSO_LAB_POSTS];
    if (rc != URMA_SUCCESS || bad) {
        uint32_t i = 0;
        while (i < n && bad != &wrs[i])
            ++i;
        if (rc == URMA_SUCCESS || i == n)
            return EPROTO;
        n = i;
    }
    for (uint32_t i = 0; i < n; ++i) {
        pending[free_slots[i]] = (pending_wr){wrs[i].user_ctx, remotes[i].len};
        stats[HSO_LAB_BYTES] += remotes[i].len;
        stats[HSO_LAB_SGES] += p->read ? wrs[i].rw.dst.num_sge : wrs[i].rw.src.num_sge;
    }
    *inflight += n;
    stats[HSO_LAB_WRS] += n;
    if (stats[HSO_LAB_PEAK] < *inflight)
        stats[HSO_LAB_PEAK] = *inflight;
    return rc == URMA_SUCCESS ? 0 : -EIO;
}

static int poll_batch(const hso_urma_lane *lane, uint32_t limit, uint64_t deadline,
                      pending_wr *pending, uint16_t *free_slots, uint32_t depth,
                      uint32_t *inflight, uint64_t *stats)
{
    urma_cr_t records[HSO_URMA_CQ_MAX];
    uint64_t start = monotonic_ns();
    int count;
    do {
        count = urma_poll_jfc(lane->cq, (int)limit, records);
        ++stats[HSO_LAB_POLLS];
        if (!count) {
            ++stats[HSO_LAB_EMPTY_POLLS];
            if ((stats[HSO_LAB_EMPTY_POLLS] & 63u) == 0 && monotonic_ns() >= deadline) {
                stats[HSO_LAB_POLL_NS] += monotonic_ns() - start;
                return ETIMEDOUT;
            }
        }
    } while (!count);
    stats[HSO_LAB_POLL_NS] += monotonic_ns() - start;
    if (count < 0 || count > (int)limit || (uint32_t)count > *inflight)
        return EPROTO;
    ++stats[HSO_LAB_BATCHES];
    int error = 0;
    for (int i = 0; i < count; ++i) {
        const urma_cr_t *cr = &records[i];
        if (cr->flag.bs.s_r || !cr->flag.bs.jetty || cr->local_id != lane->send->jetty_id.id ||
            cr->status == URMA_CR_WR_SUSPEND_DONE || cr->status == URMA_CR_WR_FLUSH_ERR_DONE)
            return EPROTO;
        uint32_t slot = cr->user_ctx & (MAX_DEPTH - 1);
        if (slot >= depth || !pending[slot].bytes || cr->user_ctx != pending[slot].id)
            return EPROTO;
        if (cr->status != URMA_CR_SUCCESS ||
            (cr->completion_len && cr->completion_len != pending[slot].bytes))
            error = -EIO;
        else if (!cr->completion_len)
            ++stats[HSO_LAB_ZERO_LEN];
        pending[slot].bytes = 0;
        free_slots[--*inflight] = (uint16_t)slot;
        ++stats[HSO_LAB_CQES];
    }
    return error;
}

static int transfer(const hso_urma_lane *lane, uint32_t read_op, const hso_urma_slice *sources,
                    uint32_t source_count, const hso_urma_slice *destination,
                    const hso_lab_range *ranges, const uint32_t *compact, uint32_t count, uint32_t depth,
                    uint32_t chain, uint32_t cq_batch, uint32_t max_sge, uint32_t timeout_ms,
                    uint64_t *stats, uint64_t *validate_ns)
{
    if (!stats)
        return -EINVAL;
    memset(stats, 0, HSO_LAB_COUNTERS * sizeof(*stats));
    if (read_op > 1 || !depth || depth > MAX_DEPTH || !chain || chain > HSO_URMA_CHAIN_MAX ||
        !cq_batch || cq_batch > HSO_URMA_CQ_MAX || !max_sge || max_sge > WRITE_SGES || !timeout_ms)
        return -EINVAL;
    plan p = {.lane = lane, .sources = sources, .dst = destination, .ranges = ranges, .compact = compact,
              .count = count, .sge_limit = min_u32(max_sge, read_op ? READ_SGES : WRITE_SGES),
              .read = read_op != 0};
    uint64_t start = validate_ns ? monotonic_ns() : 0;
    int error = validate(&p, source_count);
    if (validate_ns)
        *validate_ns = monotonic_ns() - start;
    if (error)
        return error;
    if (lane->send->jetty_cfg.jfs_cfg.depth)
        depth = min_u32(depth, lane->send->jetty_cfg.jfs_cfg.depth);
    if (lane->cq->jfc_cfg.depth)
        depth = min_u32(depth, lane->cq->jfc_cfg.depth);
    depth = min_u32(depth, p.max_wrs);
    pending_wr pending[depth];
    uint16_t free_slots[depth];
    memset(pending, 0, sizeof(pending));
    for (uint32_t i = 0; i < depth; ++i)
        free_slots[i] = (uint16_t)i;

    uint64_t deadline = monotonic_ns() + (uint64_t)timeout_ms * 1000000;
    uint32_t inflight = 0;
    while (inflight || (!error && p.index < count)) {
        if (monotonic_ns() >= deadline)
            return inflight ? ETIMEDOUT : -ETIMEDOUT;
        if (!error && p.index < count && inflight < depth)
            error = post_chain(&p, min_u32(chain, depth - inflight), free_slots + inflight,
                               pending, &inflight, stats);
        else {
            int rc = poll_batch(lane, cq_batch, deadline, pending, free_slots, depth, &inflight, stats);
            if (rc)
                error = rc;
        }
        if (error > 0)
            return error;
    }
    if (!error && monotonic_ns() >= deadline)
        return -ETIMEDOUT;
    return error;
}

int hso_lab_transfer(const hso_urma_lane *lane, uint32_t read_op, const hso_urma_slice *sources,
                     uint32_t source_count, const hso_urma_slice *destination,
                     const hso_lab_range *ranges, uint32_t count, uint32_t depth,
                     uint32_t chain, uint32_t cq_batch, uint32_t max_sge, uint32_t timeout_ms,
                     uint64_t *stats)
{
    return transfer(lane, read_op, sources, source_count, destination, ranges, NULL, count, depth,
                    chain, cq_batch, max_sge, timeout_ms, stats, NULL);
}

int hso_lab_transfer_compact(const hso_urma_lane *lane, uint32_t read_op, const hso_urma_slice *sources,
                             uint32_t source_count, const hso_urma_slice *destination,
                             const uint32_t *rows, uint32_t count, uint32_t depth,
                             uint32_t chain, uint32_t cq_batch, uint32_t max_sge, uint32_t timeout_ms,
                             uint64_t *stats)
{
    return hso_lab_transfer_compact_timed(lane, read_op, sources, source_count, destination, rows, count,
                                          depth, chain, cq_batch, max_sge, timeout_ms, stats, NULL);
}

int hso_lab_transfer_compact_timed(const hso_urma_lane *lane, uint32_t read_op, const hso_urma_slice *sources,
                                   uint32_t source_count, const hso_urma_slice *destination,
                                   const uint32_t *rows, uint32_t count, uint32_t depth,
                                   uint32_t chain, uint32_t cq_batch, uint32_t max_sge, uint32_t timeout_ms,
                                   uint64_t *stats, uint64_t *validate_ns)
{
    if (count > 65536 || source_count > 4096)
        return -E2BIG;
    return transfer(lane, read_op, sources, source_count, destination, NULL, rows, count, depth,
                    chain, cq_batch, max_sge, timeout_ms, stats, validate_ns);
}

int hso_lab_transfer_compact_split_timed(const hso_urma_lane *lane, uint32_t read_op,
                                         const hso_urma_slice *sources, uint32_t source_count,
                                         const hso_urma_slice *destination, const uint32_t *rows, uint32_t count,
                                         uint32_t depth, uint32_t chain, uint32_t cq_batch,
                                         uint32_t max_sge, uint32_t timeout_ms, uint64_t *stats,
                                         uint64_t *validate_ns, hso_lab_split *split)
{
    if (read_op != 1 || !sources || !rows || !count || count > 65536 || source_count > 4096 ||
        !split || !split->tails || !split->workspace || !split->logical_count ||
        split->logical_count >= source_count || split->capacity < count || split->capacity > 65536)
        return -EINVAL;
    uint64_t start = monotonic_ns();
    uint32_t used = 0;
    for (uint32_t i = 0; i < count; ++i) {
        const uint32_t *row = rows + 4 * i;
        uint32_t idx = row[0], off = row[1], dst = row[2], length = row[3];
        if (idx >= split->logical_count || !length || length > UINT32_MAX - dst)
            return -EINVAL;
        uint64_t cut = sources[idx].size;
        if ((uint64_t)off + length > cut) {
            uint32_t tail = split->tails[idx];
            if (tail < split->logical_count || tail >= source_count ||
                (uint64_t)off + length - cut > sources[tail].size)
                return -ERANGE;
            if (off < cut) {
                if (used == split->capacity)
                    return -E2BIG;
                uint32_t first = (uint32_t)(cut - off);
                uint32_t *out = split->workspace + 4 * used++;
                out[0] = idx;
                out[1] = off;
                out[2] = dst;
                out[3] = first;
                dst += first;
                length -= first;
                off = 0;
            } else {
                off -= (uint32_t)cut;
            }
            idx = tail;
        }
        if (used == split->capacity)
            return -E2BIG;
        uint32_t *out = split->workspace + 4 * used++;
        out[0] = idx;
        out[1] = off;
        out[2] = dst;
        out[3] = length;
    }
    split->extra_rows = used - count;
    split->plan_ns = monotonic_ns() - start;
    return hso_lab_transfer_compact_timed(lane, read_op, sources, source_count, destination,
                                          split->workspace, used, depth, chain, cq_batch, max_sge,
                                          timeout_ms, stats, validate_ns);
}

int hso_lab_issuer_read(const void *table, const uint32_t *ranges, uint32_t count,
                        uint64_t selected, uint64_t *stats)
{
    const hso_lab_read_table *t = table;
    if (!t || !stats || !selected || !t->acquire || t->source_count < 64 || t->source_count > 128)
        return -EINVAL;
    _Static_assert(HSO_LAB_COUNTERS == 12 && HSO_LAB_BYTES == 7, "issuer counter ABI");
    uint64_t *extra = stats + HSO_LAB_COUNTERS;
    memset(extra, 0, 4 * sizeof(*extra));
    int rc;
    if (selected & t->split_pages) {
        rc = hso_lab_transfer_compact_split_timed(t->lane, 1, t->sources, t->source_count, t->destination,
                                                  ranges, count, t->depth, t->chain, t->cq_batch, t->max_sge,
                                                  t->timeout_ms, stats, extra, t->split);
        if (!rc) {
            extra[1] = 1;
            extra[2] = t->split->extra_rows;
            extra[3] = t->split->plan_ns;
        }
    } else {
        rc = hso_lab_transfer_compact_timed(t->lane, 1, t->sources, 64, t->destination, ranges, count,
                                            t->depth, t->chain, t->cq_batch, t->max_sge, t->timeout_ms,
                                            stats, extra);
    }
    if (rc) return rc;
    if (!stats[HSO_LAB_WRS] || stats[HSO_LAB_WRS] != stats[HSO_LAB_CQES]) return EPROTO;
    t->acquire();
    return 0;
}
