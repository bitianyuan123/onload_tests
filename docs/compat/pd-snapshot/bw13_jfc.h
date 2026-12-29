// SPDX-License-Identifier: Apache-2.0
#ifndef BW13_JFC_H
#define BW13_JFC_H

// Each issuer drains one TX JFC. Only the issuing SQ can retire its credits.
static void bw13_wait(lane *leader, unsigned step, unsigned issued, unsigned goal, unsigned count)
{
    const shape *s = leader->s;
    const unsigned width = (s->order_group | s->cqe_group) * s->chain;
    const unsigned period = leader->span * s->burst;
    sample *owner = &leader->x;
    unsigned pending = 0, empty = 0, delay = 0;
    uint64_t last_progress = 0;
    for (unsigned i = 0; i < s->jettys; i += s->issuers)
        if (leader[i].x.completed < goal) pending |= 1U << i;
    while (pending) {
        urma_cr_t cr[POLL];
        uint64_t t = s->trace ? tick(CLOCK_MONOTONIC) : 0;
        int n = poll_cq(leader->ctx->jfc_s[leader->rank], s->poll, cr);
        if (n < 0 || n > (int)s->poll) fail("poll", step, n);
        uint64_t now = s->trace || (n && leader->clock.enabled) ? tick(CLOCK_MONOTONIC) : 0;
        ++owner->polls;
        owner->empty += !n;
        if ((unsigned)n > owner->max_polled) owner->max_polled = n;
        if (s->trace) {
            owner->poll_ns += now - t;
            owner->full_polls += (unsigned)n == s->poll;
            for (unsigned i = 0; i < s->jettys; i += s->issuers)
                leader[i].x.pending_sum += issued - leader[i].x.completed;
        }
        unsigned touched = 0;
        for (int j = 0; j < n; ++j) {
            if (cr[j].status != URMA_CR_SUCCESS) fail("status", step, cr[j].status);
            unsigned rank = (cr[j].user_ctx >> 32) % MAX_SQ;
            if (rank >= s->jettys || rank % s->issuers != leader->rank ||
                cr[j].flag.bs.s_r || !cr[j].flag.bs.jetty ||
                cr[j].local_id != leader->ctx->jetty[rank]->jetty_id.id)
                fail("shared_owner", step, j);
            unsigned i = rank - leader->rank;
            lane *l = leader + i;
            sample *x = &l->x;
            // A fast SQ can complete both AIV waves while its sibling is still in the first.
            unsigned room = l->span - x->completed % l->span;
            unsigned advance = s->cqe_group ? (room < width ? room : width) : 1;
            if (x->completed >= issued || advance > issued - x->completed) fail("shared_credit", step, j);
            unsigned last = x->completed + advance - 1;
            if (cr[j].user_ctx != tag(step + last / period, rank) + last % period)
                fail("shared_order", step, last);
            if (s->trace) {
                if (!x->completed) x->first_cr = now;
                x->last_cr = now;
            }
            ++x->cqes;
            x->completed = last + 1;
            if (x->completed >= goal) pending &= ~(1U << i);
            if (l->clock.enabled && !(x->completed % l->span % width)) {
                ++l->clock.group_tails;
                l->clock.tail_ns[x->completed > goal] = now;
            }
            touched |= 1U << i;
        }
        if (n) {
#if defined(__aarch64__)
            __asm__ volatile("dmb oshld" ::: "memory");
#else
            __atomic_thread_fence(__ATOMIC_ACQUIRE);
#endif
            if (s->trace || leader->clock.enabled) {
                while (touched) {
                    lane *l = leader + __builtin_ctz(touched);
                    touched &= touched - 1;
                    if (l->clock.enabled) sq_reap(&l->clock, now, issued - l->x.completed, l->x.completed, count);
                    if (s->trace) l->x.drains += issued == l->x.completed && issued < count;
                }
            }
        }
        if (s->trace) owner->reap_ns += tick(CLOCK_MONOTONIC) - now;
        if (pending && s->backoff) poll_delay(s, owner, &delay, n);
        if (n) {
            empty = 0;
        } else if (!(empty++ % 1024)) {
            uint64_t ts = tick(CLOCK_MONOTONIC);
            if (empty == 1) last_progress = ts;
            else if (ts - last_progress > UINT64_C(5000000000)) fail("timeout", step, goal);
        }
    }
}
#endif
