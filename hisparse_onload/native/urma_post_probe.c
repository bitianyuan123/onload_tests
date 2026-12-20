#define _POSIX_C_SOURCE 200809L
#include "urma_post_probe.h"

#include <errno.h>
#include <time.h>

enum { MAX_SGE = 13, MAX_SEGMENTS = 4096, MAX_DEPTH = 64 };

static uint64_t now_ns(void)
{
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t))
        return UINT64_MAX;
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}

static uint32_t smaller(uint32_t a, uint32_t b)
{
    return a < b ? a : b;
}

static int validate(const hso_urma_binding *b, const hso_urma_probe_config *c, uint64_t first_id)
{
    if (!c || c->read > 1 || !c->segments || c->segments > MAX_SEGMENTS || !c->segment_bytes ||
        !c->depth || c->depth > MAX_DEPTH || !c->sge || c->sge > MAX_SGE ||
        (c->read && c->sge > HSO_URMA_MAX_READ_DST_SGE) || !c->chain || c->chain > c->depth ||
        c->chain > HSO_URMA_CHAIN_MAX || c->chain * c->sge > HSO_URMA_CHAIN_SGES ||
        !c->cq_batch || c->cq_batch > HSO_URMA_CQ_MAX || !c->timeout_ms || c->timeout_ms > 60000 ||
        c->verified_zero_write > 1 || (c->verified_zero_write && c->read) ||
        !first_id || first_id > UINT64_MAX - c->segments)
        return -EINVAL;
    uint64_t bytes = ((uint64_t)c->segment_bytes + c->gap_bytes) * c->segments;
    int rc = hso_urma_validate_bindings(&b, 1, bytes, bytes);
    if (rc)
        return rc;
    const urma_jfs_cfg_t *sq = &b->lane->send->jetty_cfg.jfs_cfg;
    uint32_t cq_depth = b->lane->cq->jfc_cfg.depth;
    if ((sq->depth && c->depth > sq->depth) || (cq_depth && c->depth > cq_depth) ||
        (sq->max_sge && c->sge > sq->max_sge) || c->sge > b->lane->max_src_sge ||
        c->segment_bytes > b->lane->max_write_bytes / c->sge)
        return -E2BIG;
    return 0;
}

static int reap(const hso_urma_binding *b, const hso_urma_probe_config *c, uint64_t first_id,
                uint32_t count, uint32_t offset, uint64_t deadline, hso_urma_probe_sample *s)
{
    hso_urma_cqe events[HSO_URMA_CQ_MAX];
    hso_urma_poll_queue q = {b->lane, events, 0};
    uint64_t seen = 0;
    uint32_t left = count;
    while (left) {
        if (now_ns() >= deadline)
            return -ETIMEDOUT;
        uint32_t sweeps = 0;
        int n = hso_urma_poll_many(&q, 1, c->cq_batch, 0, &sweeps);
        s->polls++;
        if (n < 0)
            return n;
        if (!n)
            s->empty_polls++;
        for (int i = 0; i < n; i++) {
            const hso_urma_cqe *e = &events[i];
            uint64_t idx = e->wr_id - first_id;
            if (idx >= count || !e->is_send_wr || e->local_id != b->local_jetty_id ||
                e->status || (seen & (UINT64_C(1) << idx)))
                return -EPROTO;
            uint32_t len = smaller(c->sge, c->segments - offset - (uint32_t)idx * c->sge);
            if (e->nbytes == 0 && c->verified_zero_write)
                s->zero_length++;
            else if (e->nbytes != len * c->segment_bytes)
                return -EMSGSIZE;
            seen |= UINT64_C(1) << idx;
            left--;
            s->completions++;
        }
    }
    return 0;
}

int hso_urma_post_probe(const hso_urma_binding *b, const hso_urma_probe_config *c,
                        uint64_t first_id, hso_urma_probe_sample *s)
{
    if (!s)
        return -EINVAL;
    *s = (hso_urma_probe_sample){0};
    int rc = validate(b, c, first_id);
    if (rc)
        return rc;
    hso_urma_range local[MAX_DEPTH * MAX_SGE];
    hso_urma_read reads[MAX_DEPTH];
    hso_urma_write writes[MAX_DEPTH];
    uint64_t stride = (uint64_t)c->segment_bytes + c->gap_bytes;
    uint64_t start = now_ns();
    if (start == UINT64_MAX)
        return -EIO;
    uint64_t deadline = start + (uint64_t)c->timeout_ms * 1000000;
    for (uint32_t off = 0; off < c->segments; off += c->depth * c->sge) {
        uint32_t segments = smaller(c->depth * c->sge, c->segments - off);
        uint32_t wrs = (segments + c->sge - 1) / c->sge;
        for (uint32_t j = 0; j < segments; j++)
            local[j] = (hso_urma_range){(off + j) * stride, c->segment_bytes};
        for (uint32_t j = 0; j < wrs; j++) {
            uint32_t n = smaller(c->sge, segments - j * c->sge);
            uint64_t remote = (uint64_t)(off + j * c->sge) * c->segment_bytes;
            if (c->read)
                reads[j] = (hso_urma_read){remote, first_id + j, n};
            else
                writes[j] = (hso_urma_write){first_id + j, remote, n};
        }
        uint64_t begin = now_ns();
        if (begin >= deadline)
            return -ETIMEDOUT;
        uint32_t issued = 0;
        s->windows++;
        s->uncertain = 1;
        while (issued < wrs) {
            uint32_t n = smaller(c->chain, wrs - issued);
            uint32_t at = issued * c->sge, sg = smaller(n * c->sge, segments - at), accepted = 0;
            int status = 0;
            if (c->read)
                rc = hso_urma_post_read_chain(b->lane, b->source, b->destination, reads + issued,
                                              n, local + at, sg, &accepted, &status);
            else
                rc = hso_urma_post_chain(b->lane, b->source, b->destination, writes + issued,
                                         n, local + at, sg, &accepted, &status);
            s->provider_status = status;
            if (rc >= 0)
                s->posts++;
            if (rc == HSO_URMA_POST_UNKNOWN || accepted > n || (!rc && accepted != n))
                return -EIO;
            issued += accepted;
            s->accepted += accepted;
            if (rc)
                break;
        }
        s->submit_ns += now_ns() - begin;
        int err = reap(b, c, first_id, issued, off, deadline, s);
        if (err)
            return err;
        uint64_t end = now_ns();
        if (end >= deadline)
            return -ETIMEDOUT;
        s->total_ns += end - begin;
        s->uncertain = 0;
        if (rc)
            return rc;
        first_id += wrs;
    }
    return 0;
}
