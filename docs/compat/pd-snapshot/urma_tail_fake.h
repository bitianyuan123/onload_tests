// SPDX-License-Identifier: Apache-2.0
// CPU-only completion injection for urma_tail_probe.c
static const char *fake_case;
static enum policy fake_policy;
static urma_cr_t queue[WIDTH];
static int used;
static urma_status_t post_chain(urma_jetty_t *jetty, urma_jfs_wr_t *wr, urma_jfs_wr_t **bad)
{
    for (int i = 0; wr; i++, wr = wr->next) {
        if (i == 3 && !strcmp(fake_case, "partial")) {
            *bad = wr;
            return URMA_EINVAL;
        }
        int last = !wr->next;
        if (wr->flag.bs.comp_order != (fake_policy != PLAIN) ||
            wr->flag.bs.fence != (fake_policy != PLAIN && last && i) ||
            wr->flag.bs.place_order != (fake_policy == PLAIN ? 0 : last ? 2 : 1) ||
            wr->flag.bs.complete_enable != (fake_policy != TAIL || last))
            stop("flags", 0, i);
        unsigned char *p = (void *)(uintptr_t)wr->rw.dst.sge->addr;
        if (i || strcmp(fake_case, "missing"))
            memcpy(p, (const void *)(uintptr_t)wr->rw.src.sge->addr, ROW);
        if (!strcmp(fake_case, "guard"))
            p[ROW] ^= 1;
        if (wr->flag.bs.complete_enable || (!i && !strcmp(fake_case, "error"))) {
            urma_cr_t *cr = &queue[used++];
            cr->status = i || strcmp(fake_case, "error") ? URMA_CR_SUCCESS : URMA_CR_LOC_ACCESS_ERR;
            cr->user_ctx = wr->user_ctx - (!strcmp(fake_case, "stale") ? 64 : 0);
            cr->local_id = jetty->jetty_id.id;
            cr->flag.bs.jetty = 1;
        }
    }
    return URMA_SUCCESS;
}

static int read_cq(urma_jfc_t *cq, int size, urma_cr_t *cr)
{
    (void)cq;
    int n = 0;
    while (used && n < size)
        cr[n++] = queue[--used];
    return n;
}
