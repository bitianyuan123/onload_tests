// SPDX-License-Identifier: Apache-2.0
// Only isolated, ordered CTP READs may infer a group's prefix from its final CQE.
#ifndef BW10_SCHEDULE_H
#define BW10_SCHEDULE_H

static unsigned bw10_row(const shape *s, unsigned sq, unsigned offset)
{
    unsigned lanes = s->jettys / s->issuers, width = s->schedule == 1 ? s->chain : 1;
    unsigned core_base = (sq % s->issuers) * (s->nwr / s->issuers);
    return core_base + (offset / width * lanes + sq / s->issuers) * width + offset % width;
}

static void bw10_layout(const shape *s, urma_jfs_wr_t *wrs)
{
    unsigned span = s->nwr / s->jettys;
    urma_jfs_wr_t *tmp = malloc(s->nwr * sizeof(*tmp));
    if (!tmp) fail("schedule_layout", 0, 0);
    for (unsigned b = 0; b < s->burst; ++b, wrs += s->nwr) {
        memcpy(tmp, wrs, s->nwr * sizeof(*tmp));
        for (unsigned i = 0; i < s->jettys; ++i) {
            for (unsigned k = 0; k < span; ++k) {
                urma_jfs_wr_t *w = wrs + i * span + k;
                *w = tmp[bw10_row(s, i, k)];
                w->next = (k + 1) % s->chain ? w + 1 : NULL;
            }
        }
    }
    free(tmp);
}

static inline void bw10_post(lane *l, unsigned step, unsigned issued)
{
    const shape *s = l->s;
    const unsigned period = l->span * s->burst, id = issued % period;
    const uint64_t token = tag(step + issued / period, l->rank) + id;
    sample *x = &l->x;
    if (issued - x->completed + s->chain > l->depth || issued - x->completed + s->chain > period)
        fail("schedule_credit", step, issued);
    if (issued && !id && issued > x->completed) ++x->crossings;
    uint64_t t = s->trace ? tick(CLOCK_MONOTONIC) : 0;
    if (l->wqe_plan) {
        int rc = api.post(l->wqe_plan, id, s->chain, token);
        if (rc) provider_error("wqe_post", step, l->rank, rc);
    } else {
        urma_jfs_wr_t *wr = l->wrs + l->first + id / l->span * s->nwr + id % l->span, *bad = NULL;
        stamp_chain(l, wr, s->chain, token);
        if (s->trace) {
            uint64_t now = tick(CLOCK_MONOTONIC);
            x->stamp_ns += now - t;
            t = now;
        }
        if (post_list(l->ctx->jetty[l->rank], wr, &bad) != URMA_SUCCESS || bad)
            fail(bad ? "partial" : "post", step, issued);
    }
#ifdef SPARSE_FAKE
    if (schedule_audit && !step) {
        const urma_jfs_wr_t *w = l->wrs + l->first + id / l->span * s->nwr + id % l->span;
        uint64_t dst = (uintptr_t)l->ctx->local_buf[0] + GUARD;
        printf("BW10_POST %u %u %u %u\n", l->rank, issued,
               (unsigned)((w[0].rw.dst.sge->addr - dst) / s->bytes),
               (unsigned)((w[1].rw.dst.sge->addr - dst) / s->bytes));
    }
#endif
    unsigned pending = issued + s->chain - x->completed;
    if (s->trace || l->clock.enabled) {
        uint64_t now = tick(CLOCK_MONOTONIC);
        if (s->trace) {
            x->last_post = now;
            x->post_ns += now - t;
        }
        if (l->clock.enabled) sq_post(&l->clock, now, pending);
    }
    ++x->submissions;
    ++x->posts;
    if (pending > x->peak) x->peak = pending;
}

static inline unsigned bw10_poll(lane *l, unsigned step, unsigned issued, unsigned goal, unsigned count)
{
    const shape *s = l->s;
    sample *x = &l->x;
    unsigned period = l->span * s->burst;
    unsigned limit = s->poll;
    if (s->schedule == 1) {
        unsigned left = s->cqe_group ? 1 : goal - x->completed;
        if (limit > left) limit = left;
    } else if (s->cqe_group && limit > 8) limit = 8;
    urma_cr_t cr[POLL];
    uint64_t t = s->trace ? tick(CLOCK_MONOTONIC) : 0;
    int n = poll_cq(l->ctx->jfc_s[l->rank], limit, cr);
    if (n < 0 || n > (int)limit) fail("poll", step, n);
    uint64_t now = s->trace || (n && l->clock.enabled) ? tick(CLOCK_MONOTONIC) : 0;
    if (s->trace) {
        x->pending_sum += issued - x->completed;
        if (n > 0) {
            x->full_polls += (unsigned)n == limit;
            if (!x->completed) x->first_cr = now;
            x->last_cr = now;
        }
        x->poll_ns += now - t;
    }
    ++x->polls;
    x->cqes += (unsigned)n;
    x->empty += n == 0;
    if ((unsigned)n > x->max_polled) x->max_polled = n;
    for (int j = 0; j < n; ++j) {
        if (cr[j].status != URMA_CR_SUCCESS) fail("status", step, cr[j].status);
        if (x->completed >= goal || cr[j].flag.bs.s_r || !cr[j].flag.bs.jetty ||
            cr[j].local_id != l->ctx->jetty[l->rank]->jetty_id.id) fail("completion", step, j);
        unsigned last = s->cqe_group ? goal - 1 : x->completed;
        if (cr[j].user_ctx != tag(step + last / period, l->rank) + last % period)
            fail("schedule_completion", step, last);
        x->completed = last + 1;
    }
    if (n) {
#if defined(__aarch64__)
        __asm__ volatile("dmb oshld" ::: "memory");
#else
        __atomic_thread_fence(__ATOMIC_ACQUIRE);
#endif
#ifdef SPARSE_FAKE
        if (schedule_audit && !step && x->completed == goal)
            printf("BW10_RETIRE %u %u\n", l->rank, goal);
#endif
        if (l->clock.enabled) {
            sq_reap(&l->clock, now, issued - x->completed, x->completed, count);
            l->clock.group_tails += x->completed == goal;
        }
    }
    if (s->trace) {
        x->drains += n && issued == x->completed && issued < count;
        x->reap_ns += tick(CLOCK_MONOTONIC) - now;
    }
    return n;
}

#include "bw13_jfc.h"

static inline void bw10_wait(lane *leader, unsigned step, unsigned issued, unsigned goal,
                             unsigned count, unsigned *next_poll)
{
    const shape *s = leader->s;
    const unsigned queues = s->jettys / s->issuers;
    unsigned pending = queues, delay = 0, empty = 0;
    uint64_t last_progress = 0;
    if (s->shared_jfc) bw13_wait(leader, step, issued, goal, count);
    else while (pending) {
        unsigned progress = 0;
        lane *idle = NULL;
        for (unsigned k = 0; k < queues; ++k) {
            lane *l = leader + ((*next_poll + k) % queues) * s->issuers;
            if (l->x.completed == goal) continue;
            progress |= bw10_poll(l, step, issued, goal, count);
            if (l->x.completed == goal) --pending;
            else {
                idle = l;
                if (s->schedule == 1) break;  // AIV waits in the group's SQ order.
            }
        }
        if (s->schedule == 2) *next_poll = (*next_poll + 1) % queues;
        if (pending && s->backoff) poll_delay(s, &idle->x, &delay, progress);
        if (progress) {
            empty = 0;
        } else if (!(empty++ % 1024)) {
            uint64_t now = tick(CLOCK_MONOTONIC);
            if (empty == 1) last_progress = now;
            else if (now - last_progress > UINT64_C(5000000000)) fail("timeout", step, goal);
        }
    }
    if (leader->clock.enabled) {
        uint64_t first = UINT64_MAX, last = 0;
        for (unsigned i = 0; i < queues; ++i) {
            sq_clock *q = &leader[i * s->issuers].clock;
            uint64_t end = q->updated;
            if (s->shared_jfc) {
                end = q->tail_ns[0];
                if (!end) fail("shared_tail_time", step, goal);
                q->tail_ns[0] = q->tail_ns[1];
                q->tail_ns[1] = 0;
            }
            if (end < first) first = end;
            if (end > last) last = end;
        }
        for (unsigned i = 0; i < queues; ++i) {
            sq_clock *q = &leader[i * s->issuers].clock;
            if (last - first > q->max_group_skew_ns) q->max_group_skew_ns = last - first;
        }
    }
}

static void bw10_issue(lane *leader, unsigned step)
{
    const shape *s = leader->s;
    const unsigned queues = s->jettys / s->issuers, span = leader->span;
    const unsigned width = (s->order_group | s->cqe_group) * s->chain;
    const unsigned count = span * s->burst * rounds(s, step);
    const unsigned slots = s->schedule == 1 ? 2 : 1;
    unsigned issued = 0, oldest = 0, in_flight = 0, goals[2];
    uint64_t cpu = tick(CLOCK_THREAD_CPUTIME_ID);
    leader->issuer_start = tick(CLOCK_MONOTONIC);
    for (unsigned i = 0; i < queues; ++i) {
        lane *l = leader + i * s->issuers;
        l->x = (sample){.start = leader->issuer_start};
        sq_begin(l, step, leader->issuer_start);
    }
    while (issued < count || in_flight) {
        while (issued < count && in_flight < slots) {
            unsigned n = span - issued % span;
            if (n > width) n = width;
            unsigned chains = n / s->chain;
            for (unsigned j = 0; j < queues * chains; ++j) {
                unsigned sq = s->schedule == 1 ? j % queues : j / chains;
                unsigned offset = s->schedule == 1 ? j / queues : j % chains;
                bw10_post(leader + sq * s->issuers, step, issued + offset * s->chain);
            }
            issued += n;
            goals[(oldest + in_flight++) % slots] = issued;
        }
        bw10_wait(leader, step, issued, goals[oldest], count, &leader->next_poll);
        oldest = (oldest + 1) % slots;
        --in_flight;
    }
    __atomic_thread_fence(__ATOMIC_SEQ_CST);
    for (unsigned i = 0; i < queues; ++i) {
        lane *l = leader + i * s->issuers;
        sample *x = &l->x;
        if (x->completed != count || x->cqes != l->expected_cqes * rounds(s, step))
            fail("cqe_count", step, x->cqes);
        urma_cr_t cr[POLL];
        if (poll_cq(l->ctx->jfc_s[l->rank], s->poll, cr) != 0) fail("residual", step, i);
        x->elapsed = tick(CLOCK_MONOTONIC) - x->start;
        if (l->clock.enabled) sq_end(l, x);
    }
    leader->issuer_end = tick(CLOCK_MONOTONIC);
    cpu = tick(CLOCK_THREAD_CPUTIME_ID) - cpu;
    if (queues == 1) leader->x.cpu = cpu;
    if (!s->stream || step == WARM) leader->issuer_cpu = cpu;
}
#endif
