// SPDX-License-Identifier: Apache-2.0
// RAM transport with LIFO completions for the B089 sparse transfer probe.
static unsigned char local_buf[256 << 20], peer_buf[256 << 20];
static const char *fault;
static unsigned last_timed;
static int rolling, check_rotation;
static unsigned fake_issuers;
static __thread unsigned rotation;
typedef struct {
    urma_jfc_t jfc;
    unsigned used, empty_polls, head, rank, timed;
    urma_jfs_wr_t *posted[15000];
    urma_cr_t cq[15000];
} fake_cq;
static fake_cq queues[MAX_SQ];
static urma_target_jetty_t targets[MAX_SQ];

static size_t fake_setup(int argc, char **argv, perftest_context_t *c, shape *s)
{
    static urma_jetty_t jets[MAX_SQ], *j[MAX_SQ];
    static urma_jfc_t *q[MAX_SQ];
    static urma_target_seg_t *seg;
    static urma_target_jetty_t *target[MAX_SQ];
    static urma_seg_t remote;
    static void *p = local_buf;
    if (argc != 3) fail("arguments", 0, 0);
    fault = argv[2];
    check_rotation = !strcmp(fault, "rotate");
    rolling = check_rotation || !strcmp(fault, "rolling");
    s->write = !strcmp(argv[1], "write");
    s->steps = option("HS_STEPS", 8, 1, MAX_STEPS);
    last_timed = WARM + s->steps - 1;
    s->chain = option("HS_CHAIN", 16, 1, MAX_CHAIN);
    s->jettys = option("HS_JETTYS", 1, 1, MAX_SQ);
    fake_issuers = option("HS_ISSUERS", s->jettys, 1, MAX_SQ);
    s->jfc = s->jfs = s->depth / s->jettys;
    for (unsigned i = 0; i < s->jettys; ++i) {
        j[i] = &jets[i];
        j[i]->jetty_id.id = i + 1;
        queues[i].rank = i;
        q[i] = &queues[i].jfc;
        q[i]->jfc_cfg.depth = s->jfc;
        j[i]->jetty_cfg.jfs_cfg.jfc = q[i];
        target[i] = &targets[i];
    }
    remote.ubva.va = (uintptr_t)peer_buf;
    c->remote_seg = &remote;
    c->local_buf = &p;
    c->jetty = j;
    c->jfc_s = q;
    c->import_tjetty = target;
    c->local_tseg = c->import_tseg = &seg;
    c->buf_len = remote.len = s->pattern ? sizeof(peer_buf) : 32 << 20;
    return c->buf_len;
}

static urma_status_t post_list(urma_jetty_t *jetty, urma_jfs_wr_t *w, urma_jfs_wr_t **bad)
{
    unsigned rank = jetty->jetty_id.id - 1;
    fake_cq *q = &queues[rank];
    for (unsigned k = 0; w; ++k, w = w->next) {
        if (w->tjetty != &targets[rank]) fail("wrong_target", 0, rank);
        if (k == 3 && !strcmp(fault, "partial")) {
            *bad = w;
            return URMA_EINVAL;
        }
        unsigned step = (unsigned)(w->user_ctx >> 32) / MAX_SQ - 1;
        q->timed = step >= WARM && step <= last_timed;
        int drop = !strcmp(fault, "missing") ||
                   (!strcmp(fault, "no_replay") && step >= WARM && step <= last_timed) ||
                   (!strcmp(fault, "no_postflight") && step == last_timed + 1);
        const int read = w->opcode == URMA_OPC_READ;
        if (!w->flag.bs.complete_enable || (read ? w->rw.src.num_sge : w->rw.dst.num_sge) != 1)
            fail("sg_shape", 0, k);
        urma_sge_t *many = read ? w->rw.dst.sge : w->rw.src.sge;
        urma_sge_t *one = read ? w->rw.src.sge : w->rw.dst.sge;
        size_t off = 0;
        for (unsigned i = 0; i < (read ? w->rw.dst.num_sge : w->rw.src.num_sge); ++i) {
            unsigned char *a = (unsigned char *)(uintptr_t)one->addr + off;
            unsigned char *b = (unsigned char *)(uintptr_t)many[i].addr;
            if (!drop || k) memcpy(read ? b : a, read ? a : b, many[i].len);
            off += many[i].len;
        }
        if (one->len != off) fail("sg_bytes", 0, k);
        if (!rank && !(uint32_t)w->user_ctx &&
            (!strcmp(fault, "guard") || (!strcmp(fault, "final_guard") && step == last_timed)))
            ((unsigned char *)(uintptr_t)w->rw.dst.sge[0].addr)[-1] ^= 1;
        if (q->used >= q->jfc.jfc_cfg.depth) fail("queue_overflow", 0, k);
        unsigned tail = (q->head + q->used) % 15000;
        ++q->used;
        q->posted[tail] = w;
        urma_cr_t *cr = q->cq + tail;
        cr->user_ctx = w->user_ctx - (!strcmp(fault, "old") ? (uint64_t)MAX_SQ << 32 : 0);
        if (!strcmp(fault, "old_replay") && step == WARM + 1) cr->user_ctx -= (uint64_t)MAX_SQ << 32;
        if (step == WARM + 1 && !strcmp(fault, "stream_duplicate")) cr->user_ctx &= ~UINT64_C(1);
        if (step == WARM + 1 && !strcmp(fault, "stream_future")) cr->user_ctx += (uint64_t)MAX_SQ << 32;
        if (rank == 1 && !strcmp(fault, "cross")) cr->user_ctx -= UINT64_C(1) << 32;
        if (!strcmp(fault, "duplicate")) cr->user_ctx &= ~UINT64_C(1);
        cr->local_id = jetty->jetty_id.id + (!strcmp(fault, "foreign") ? 1 : 0);
        cr->flag.bs.s_r = !strcmp(fault, "receive");
        cr->flag.bs.jetty = 1;
        cr->status = strcmp(fault, "error") ? URMA_CR_SUCCESS : URMA_CR_LOC_ACCESS_ERR;
    }
    return URMA_SUCCESS;
}

static int poll_cq(urma_jfc_t *queue, int n, urma_cr_t *cr)
{
    fake_cq *q = (fake_cq *)queue;
    if (!strcmp(fault, "poll")) return -1;
    if (q->used && !strcmp(fault, "slow") && ++q->empty_polls % 5) return 0;
    // The first SQ must yield after an empty poll. Its sibling must run on this same thread.
    if (check_rotation && q->timed && q->used && rotation < 2) {
        if (q->rank < fake_issuers) {
            if (rotation) fail("round_robin", 0, q->rank);
            rotation = 1;
            return 0;
        }
        if (rotation != 1) fail("issuer", 0, q->rank);
        rotation = 2;
    }
    if (rolling) {
        int batch = q->used < (unsigned)n ? (int)q->used : n;
        for (int i = batch - 1; i >= 0; --i) {
            unsigned slot = q->head;
            if (q->posted[slot]->user_ctx != q->cq[slot].user_ctx) fail("premature_reuse", 0, slot);
            cr[i] = q->cq[slot];
            q->head = (slot + 1) % 15000;
            --q->used;
        }
        return batch;
    }
    int k = 0;
    while (q->used && k < n) {
        unsigned slot = --q->used;
        if (!strcmp(fault, "held") && q->posted[slot]->user_ctx != q->cq[slot].user_ctx)
            fail("premature_reuse", 0, slot);
        cr[k++] = q->cq[slot];
    }
    return k;
}
