// SPDX-License-Identifier: Apache-2.0
// RAM transport with LIFO completions for the B089 sparse transfer probe.
static unsigned char local_buf[256 << 20] __attribute__((aligned(65536))), peer_buf[256 << 20];
static const char *fault;
static unsigned last_timed;
static int rolling, check_rotation;
static unsigned fake_issuers;
static const shape *fake_shape;
static __thread unsigned rotation;
typedef struct {
    urma_jfc_t jfc;
    unsigned used, empty_polls, head, rank, timed, late;
    unsigned sq_slots, next_wr;
    uint64_t posted_id[15000];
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
    fake_shape = s;
    check_rotation = !strcmp(fault, "rotate");
    rolling = check_rotation || !strcmp(fault, "rolling");
    s->write = !strcmp(argv[1], "write");
    s->steps = option("HS_STEPS", 8, 1, s->stream ? MAX_STREAM_STEPS : MAX_STEPS);
    last_timed = WARM + s->steps - 1;
    s->chain = option("HS_CHAIN", 16, 1, MAX_CHAIN);
    s->jettys = option("HS_JETTYS", 1, 1, MAX_SQ);
    fake_issuers = option("HS_ISSUERS", s->jettys, 1, MAX_SQ);
    s->jfs = s->sq_reuse ? option("HS_FAKE_JFS", 8192, 1, 32768) : s->depth / s->jettys;
    shared_issuers = option("HS_SHARED_JFC", 0, 0, 1) ? fake_issuers : 0;
    s->jfc = s->depth / (shared_issuers ? shared_issuers : s->jettys);
    if (s->jfc > 15000) fail("fake_jfc_depth", 0, s->jfc);
    for (unsigned i = 0; i < s->jettys; ++i) {
        j[i] = &jets[i];
        j[i]->jetty_id.id = i + 1;
        queues[i].rank = i;
        q[i] = &queues[i].jfc;
        q[i]->jfc_cfg.depth = s->jfc;
        j[i]->jetty_cfg.jfs_cfg.jfc = q[sparse_send_jfc(i)];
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
    fake_cq *q = (fake_cq *)jetty->jetty_cfg.jfs_cfg.jfc;
    for (unsigned k = 0; w; ++k, w = w->next) {
        if (w->tjetty != &targets[rank]) fail("wrong_target", 0, rank);
        if (k == 3 && !strcmp(fault, "partial")) {
            *bad = w;
            return URMA_EINVAL;
        }
        unsigned step = (unsigned)(w->user_ctx >> 32) / MAX_SQ - 1;
        q->timed = step >= WARM && step <= last_timed;
        const shape *s = fake_shape;
        if (!strcmp(fault, "late_error") && step == last_timed +
            (s->sq_reuse ? 2 * q->sq_slots / (s->nwr / s->jettys * s->burst) : 1)) q->late = 1;
        if (step == last_timed + 1 && !strcmp(fault, "residual_error")) q->late = 1;
        int drop = !strcmp(fault, "missing") ||
                   (!strcmp(fault, "no_replay") && step >= WARM && step <= last_timed) ||
                   (!strcmp(fault, "no_postflight") && step == last_timed + 1) ||
                   (!strcmp(fault, "second_lap") && s->sq_reuse && step == last_timed + 1 +
                       q->sq_slots / (s->nwr / s->jettys * s->burst)) ||
                   (!strcmp(fault, "no_bank") && step == last_timed + 3);
        const int read = w->opcode == URMA_OPC_READ;
        unsigned group = s->order_group | s->cqe_group;
        unsigned expected = 1;
        if (group) {
            unsigned chains = (s->nwr + s->chain - 1) / s->chain;
            unsigned start = chains * rank / s->jettys * s->chain;
            unsigned end = rank + 1 == s->jettys ? s->nwr : chains * (rank + 1) / s->jettys * s->chain;
            unsigned index = (uint32_t)w->user_ctx % (end - start);
            unsigned width = group * s->chain;
            int last = index + 1 == end - start || (index + 1) % width == 0;
            if (w->flag.bs.comp_order != (s->order_bits & 1) ||
                w->flag.bs.place_order != ((s->order_bits & 2) ? (last ? URMA_STRONG_ORDER : URMA_RELAX_ORDER) : 0) ||
                w->flag.bs.fence != ((s->order_bits & 4) && last && index % width != 0)) fail("group_flags", step, index);
            expected = !s->cqe_group || last;
        }
        if (w->flag.bs.complete_enable != expected || (read ? w->rw.src.num_sge : w->rw.dst.num_sge) != 1)
            fail("sg_shape", 0, k);
        urma_sge_t *many = read ? w->rw.dst.sge : w->rw.src.sge;
        urma_sge_t *one = read ? w->rw.src.sge : w->rw.dst.sge;
        if (read && !strcmp(fault, "audit_banks") && q->timed) {
            uintptr_t off = (uintptr_t)many->addr - (uintptr_t)local_buf - GUARD;
            uintptr_t src = (uintptr_t)one->addr - (uintptr_t)peer_buf - s->source_offset;
            printf("BW11_ROW %u %zu %zu\n", step - WARM, (size_t)off, (size_t)src);
        }
        if (s->source_order && w->next && one->addr >= w->next->rw.src.sge[0].addr)
            fail("unsorted_source", 0, k);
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
        int early = !expected && q->timed && (!strcmp(fault, "prefix_error") || !strcmp(fault, "non_tail"));
        unsigned physical = q->next_wr++ & (q->sq_slots - 1);
        if ((!expected && !early) || (step == WARM && !strcmp(fault, "missing_tail"))) continue;
        if (q->used >= q->jfc.jfc_cfg.depth) fail("queue_overflow", 0, k);
        unsigned tail = (q->head + q->used) % 15000;
        ++q->used;
        q->posted[tail] = w;
        q->posted_id[tail] = w->user_ctx;
        urma_cr_t *cr = q->cq + tail;
        cr->user_ctx = s->sq_reuse == BW8_STATIC_ID ? bw8_slot_id(rank, physical) : w->user_ctx;
        if (!strcmp(fault, "old")) cr->user_ctx -= (uint64_t)MAX_SQ << 32;
        if (q->timed && !strcmp(fault, "wrong_slot")) cr->user_ctx ^= 1;
        if (!strcmp(fault, "old_replay") && step == WARM + 1) cr->user_ctx -= (uint64_t)MAX_SQ << 32;
        if (step == WARM + 1 && !strcmp(fault, "stream_duplicate")) cr->user_ctx &= ~UINT64_C(1);
        if (step == WARM + 1 && !strcmp(fault, "stream_future")) cr->user_ctx += (uint64_t)MAX_SQ << 32;
        if (rank == 1 && !strcmp(fault, "cross")) cr->user_ctx -= UINT64_C(1) << 32;
        if (!strcmp(fault, "duplicate")) cr->user_ctx &= ~UINT64_C(1);
        cr->local_id = jetty->jetty_id.id + (!strcmp(fault, "foreign") ? 1 : 0);
        cr->flag.bs.s_r = !strcmp(fault, "receive");
        cr->flag.bs.jetty = 1;
        cr->status = !strcmp(fault, "error") || (early && !strcmp(fault, "prefix_error")) ?
                     URMA_CR_LOC_ACCESS_ERR : URMA_CR_SUCCESS;
        if (q->timed && !strcmp(fault, "tail_duplicate") && q->used > 1)
            cr->user_ctx = q->cq[q->head].user_ctx;
    }
    return URMA_SUCCESS;
}

static int poll_cq(urma_jfc_t *queue, int n, urma_cr_t *cr)
{
    fake_cq *q = (fake_cq *)queue;
    if (!strcmp(fault, "poll")) return -1;
    if (!q->used && q->late && ++q->late == 3) {
        cr[0] = (urma_cr_t){.status = URMA_CR_LOC_ACCESS_ERR};
        return 1;
    }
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
    int ordered = fake_shape->cqe_group || fake_shape->order_group;
    if (rolling || ordered) {
        int batch = q->used < (unsigned)n ? (int)q->used : n;
        for (int i = batch - 1; i >= 0; --i) {
            unsigned slot = q->head;
            if (rolling && q->posted[slot]->user_ctx != q->posted_id[slot])
                fail("premature_reuse", 0, slot);
            int reverse = !ordered || (!strcmp(fault, "out_of_order") && q->timed);
            cr[reverse ? i : batch - 1 - i] = q->cq[slot];
            q->head = (slot + 1) % 15000;
            --q->used;
        }
        if (batch && !strcmp(fault, "shared_skew")) {
            urma_cr_t sorted[POLL];
            int pos = 0;
            for (unsigned r = 0; r < fake_shape->jettys; ++r)
                for (int j = 0; j < batch; ++j)
                    if (cr[j].local_id == r + 1) sorted[pos++] = cr[j];
            if (pos != batch) fail("skew_fixture", 0, pos);
            memcpy(cr, sorted, pos * sizeof(*cr));
        }
        return batch;
    }
    int k = 0;
    while (q->used && k < n) {
        unsigned slot = --q->used;
        if (!strcmp(fault, "held") && q->posted[slot]->user_ctx != q->posted_id[slot])
            fail("premature_reuse", 0, slot);
        cr[k++] = q->cq[slot];
    }
    return k;
}

typedef struct {
    urma_jetty_t *jetty;
    bw8_stats stats;
    unsigned head;
    urma_jfs_wr_t wr[];
} fake_plan;

static int fake_prepare(urma_jetty_t *j, const urma_jfs_wr_t *w, uint32_t n, void **out)
{
    if (!strcmp(fault, "prepare_fail") || !n || !j || !w || !out || *out) return EINVAL;
    fake_plan *p = calloc(1, sizeof(*p) + n * sizeof(*w));
    if (!p) return ENOMEM;
    p->jetty = j;
    p->stats.prepared = n;
    memcpy(p->wr, w, n * sizeof(*w));
    *out = p;
    return 0;
}

static int fake_prefill(void *plan, uint32_t mode, uint32_t group, uint32_t rank, uint32_t *slots)
{
    fake_plan *p = plan;
    unsigned ring = 2 * fake_shape->jfs;
    if (!strcmp(fault, "prefill_fail") || rank != p->jetty->jetty_id.id - 1 || !group ||
        (ring & (ring - 1)) || ring % p->stats.prepared || p->stats.prepared % group)
        return EINVAL;
    p->stats.reuse = mode;
    p->stats.prefilled = p->stats.ring_slots = queues[rank].sq_slots = *slots = ring;
    return 0;
}

static int fake_post(void *plan, uint32_t first, uint32_t n, uint64_t token)
{
    fake_plan *p = plan;
    bw8_stats *t = &p->stats;
    if (!strcmp(fault, "post_fail") || !n || first != p->head || n > t->prepared - first ||
        (uint32_t)token != first || n > fake_shape->db_group * fake_shape->chain)
        return EINVAL;
    urma_jfs_wr_t *w = p->wr + first;
    for (unsigned i = 0; i < n; ++i) {
        w[i].user_ctx = token + i;
        w[i].next = i + 1 == n ? NULL : w + i + 1;
    }
    urma_jfs_wr_t *bad = NULL;
    if (post_list(p->jetty, w, &bad) != URMA_SUCCESS || bad) return EIO;
    unsigned depth = p->jetty->jetty_cfg.jfs_cfg.jfc->jfc_cfg.depth;
    if (t->reuse) {
        depth = t->ring_slots;
        t->owner_stores += n;
        if (t->reuse == BW8_TAIL_ID) {
            unsigned width = fake_shape->chain * fake_shape->cqe_group;
            t->wrid_stores += (first + n) / width - first / width;
        }
    }
    t->wraps += (t->wrs % depth + n) >= depth;
    ++t->doorbells;
    ++t->posts;
    t->wrs += n;
    p->head = (first + n) % t->prepared;
    return 0;
}

static int fake_stats(void *plan, bw8_stats *stats)
{
    *stats = ((fake_plan *)plan)->stats;
    if (!strcmp(fault, "deferred")) ++stats->deferred;
    if (!strcmp(fault, "bad_owner")) ++stats->owner_stores;
    if (!strcmp(fault, "bad_wrid")) ++stats->wrid_stores;
    if (!strcmp(fault, "bad_db")) ++stats->doorbells;
    return 0;
}

static int fake_release(void *plan)
{
    fake_plan *p = plan;
    if (p->head || queues[p->jetty->jetty_id.id - 1].used || !strcmp(fault, "release_fail")) return EBUSY;
    free(p);
    return 0;
}

static int fake_provider(bw8_api *a)
{
    *a = (bw8_api){fake_prepare, fake_post, fake_stats, fake_release, fake_prefill};
    return !strcmp(fault, "load_fail");
}
