// SPDX-License-Identifier: Apache-2.0
// RAM transport with LIFO completions for the B089 sparse transfer probe.
static unsigned char local_buf[32 << 20], peer_buf[32 << 20];
static const char *fault;
static urma_cr_t cq[MAX_ROWS];
static unsigned used;

static size_t fake_setup(int argc, char **argv, perftest_context_t *c, shape *s)
{
    static urma_jetty_t jetty;
    static urma_jetty_t *j = &jetty;
    static urma_jfc_t *q;
    static urma_target_seg_t *seg;
    static urma_target_jetty_t *target;
    static urma_seg_t remote;
    static void *p = local_buf;
    if (argc != 3) fail("arguments", 0, 0);
    fault = argv[2];
    s->write = !strcmp(argv[1], "write");
    s->steps = 8;
    s->chain = option("HS_CHAIN", 16, 1, 32);
    remote.ubva.va = (uintptr_t)peer_buf;
    c->remote_seg = &remote;
    c->local_buf = &p;
    c->jetty = &j;
    c->jfc_s = &q;
    c->import_tjetty = &target;
    c->local_tseg = c->import_tseg = &seg;
    c->buf_len = remote.len = sizeof(peer_buf);
    return sizeof(peer_buf);
}

static urma_status_t post_list(urma_jetty_t *jetty, urma_jfs_wr_t *w, urma_jfs_wr_t **bad)
{
    for (unsigned k = 0; w; ++k, w = w->next) {
        if (k == 3 && !strcmp(fault, "partial")) {
            *bad = w;
            return URMA_EINVAL;
        }
        const int read = w->opcode == URMA_OPC_READ;
        if (!w->flag.bs.complete_enable || (read ? w->rw.src.num_sge : w->rw.dst.num_sge) != 1)
            fail("sg_shape", 0, k);
        urma_sge_t *many = read ? w->rw.dst.sge : w->rw.src.sge;
        urma_sge_t *one = read ? w->rw.src.sge : w->rw.dst.sge;
        size_t off = 0;
        for (unsigned i = 0; i < (read ? w->rw.dst.num_sge : w->rw.src.num_sge); ++i) {
            unsigned char *a = (unsigned char *)(uintptr_t)one->addr + off;
            unsigned char *b = (unsigned char *)(uintptr_t)many[i].addr;
            if (strcmp(fault, "missing") || k) memcpy(read ? b : a, read ? a : b, many[i].len);
            off += many[i].len;
        }
        if (one->len != off) fail("sg_bytes", 0, k);
        if (!strcmp(fault, "guard") && !(uint32_t)w->user_ctx)
            ((unsigned char *)(uintptr_t)w->rw.dst.sge[0].addr)[-1] ^= 1;
        if (used == MAX_ROWS) fail("queue_overflow", 0, k);
        urma_cr_t *cr = cq + used++;
        cr->user_ctx = w->user_ctx - (!strcmp(fault, "old") ? UINT64_C(1) << 32 : 0);
        if (!strcmp(fault, "duplicate")) cr->user_ctx &= ~UINT64_C(1);
        cr->local_id = jetty->jetty_id.id;
        cr->flag.bs.jetty = 1;
        cr->status = strcmp(fault, "error") ? URMA_CR_SUCCESS : URMA_CR_LOC_ACCESS_ERR;
    }
    return URMA_SUCCESS;
}

static int poll_cq(urma_jfc_t *queue, int n, urma_cr_t *cr)
{
    (void)queue;
    int k = 0;
    while (used && k < n) cr[k++] = cq[--used];
    return k;
}
