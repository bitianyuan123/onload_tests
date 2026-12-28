// SPDX-License-Identifier: Apache-2.0
#ifndef BW10_PACK_H
#define BW10_PACK_H

static size_t pack_offset(const shape *s)
{
    return ((size_t)s->slots * s->stride + 63) & ~(size_t)63;
}

static void prepare_packed(perftest_context_t *c, const shape *s, plan *p, int issuer)
{
    positions(s, 0, p->pos);
    if (p->expected) {
        for (unsigned i = 0; i < s->rows; ++i)
            fill_slot(p->expected + (size_t)i * s->bytes, s->bytes, p->pos[i]);
    }
    if (!issuer) return;
    for (unsigned i = 0; i < s->nwr; ++i) {
        unsigned first = i * s->pack_rows, rows = s->rows - first;
        if (rows > s->pack_rows) rows = s->pack_rows;
        size_t offset = (size_t)first * s->bytes;
        p->src[i] = (urma_sge_t){.addr=p->from + pack_offset(s) + offset,
                                 .len=rows * s->bytes, .tseg=c->local_tseg[0]};
        p->dst[i] = (urma_sge_t){.addr=p->to + GUARD + offset,
                                 .len=rows * s->bytes, .tseg=c->import_tseg[0]};
        urma_jfs_wr_t *w = &p->wr[i];
        w->opcode = URMA_OPC_WRITE;
        w->flag.bs.complete_enable = 1;
        w->rw.src = (urma_sg_t){&p->src[i], 1};
        w->rw.dst = (urma_sg_t){&p->dst[i], 1};
        w->next = i + 1 < s->nwr && (i + 1) % s->chain ? w + 1 : NULL;
    }
}

static void dispatch_packed(lane *l, const plan *p, unsigned step, sample *x)
{
    const shape *s = l->s;
    const unsigned char *src = (const unsigned char *)(uintptr_t)p->from;
    unsigned char *dst = (unsigned char *)(uintptr_t)(p->from + pack_offset(s));
    uint64_t start = tick(CLOCK_MONOTONIC), cpu = tick(CLOCK_THREAD_CPUTIME_ID);
    for (unsigned i = 0; i < s->rows; ++i) {
        memcpy(dst + (size_t)i * s->bytes, src + (size_t)p->pos[i] * s->stride, s->bytes);
    }
#if defined(__aarch64__)
    __asm__ volatile("dmb oshst" ::: "memory");
#else
    __atomic_thread_fence(__ATOMIC_SEQ_CST);
#endif
    x->pack_cpu_ns = tick(CLOCK_THREAD_CPUTIME_ID) - cpu;
    dispatch(l, step, x);
    x->pack_ns = x->start - start;
    x->start = start;
    x->elapsed += x->pack_ns;
    x->cpu += x->pack_cpu_ns;
#ifdef SPARSE_FAKE
    if (!strcmp(fault, "pack_poison")) {
        if (p->expected && memcmp(p->out + GUARD, p->expected, p->payload)) fail("repack", step, 0);
        memset(dst, 0xa5, p->payload);
        printf("BW10_PACK %u\n", step);
    }
#endif
}

static void report_pack(const sample *x, uint64_t bytes)
{
    printf("\"pack_ns\":%" PRIu64 ",\"pack_cpu_ns\":%" PRIu64
           ",\"transport_ns\":%" PRIu64 ",\"pack_bytes\":%" PRIu64,
           x->pack_ns, x->pack_cpu_ns, x->elapsed - x->pack_ns, bytes);
}
#endif
