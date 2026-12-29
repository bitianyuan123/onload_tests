// SPDX-License-Identifier: MIT
// Included by the private UDMA provider after its ordinary READ encoder.
#define BW8_BUILD_PROVIDER
#include "bw8_provider.h"
#include "urma_api.h"

struct bw8_block {
    struct udma_jfs_sqe_ctl ctl;
    struct udma_wqe_sge dst;
};
_Static_assert(sizeof(struct bw8_block) == UDMA_JFS_WQEBB, "BW8 requires a one-BB READ");
_Static_assert(offsetof(struct bw8_block, dst) == SQE_NORMAL_CTL_LEN, "unexpected READ format");
_Static_assert(sizeof(uintptr_t) == sizeof(uint64_t), "WRID width");

struct bw8_plan {
    struct udma_u_jetty_queue *sq;
    urma_jetty_t *jetty;
    urma_target_jetty_t *peer;
    urma_target_seg_t *source, *destination;
    struct bw8_block *images;
    struct bw8_plan *next;
    uint32_t cursor, pi, count, group;
    uint32_t publish[2][2];
    bool busy;
    bw8_stats counters;
};

static struct bw8_plan *bw8_live;
static unsigned bw8_count;
static pthread_mutex_t bw8_registry = PTHREAD_MUTEX_INITIALIZER;

static bool bw8_contains(const void *resource)
{
    for (const struct bw8_plan *p = bw8_live; p; p = p->next) {
        if (resource == p->jetty || resource == p->sq || resource == p->peer ||
            resource == p->source || resource == p->destination)
            return true;
    }
    return false;
}

bool bw8_borrowed(const void *resource)
{
    if (!__atomic_load_n(&bw8_count, __ATOMIC_ACQUIRE)) return false;
    pthread_mutex_lock(&bw8_registry);
    bool found = bw8_contains(resource);
    pthread_mutex_unlock(&bw8_registry);
    return found;
}

static bool bw8_sge(const urma_sge_t *s, const urma_target_seg_t *tseg)
{
    if (!s || !tseg || !s->len || s->tseg != tseg || s->user_tseg || s->addr < tseg->seg.ubva.va)
        return false;
    uint64_t off = s->addr - tseg->seg.ubva.va;
    return off < tseg->seg.len && s->len <= tseg->seg.len - off && s->len <= UINT64_MAX - s->addr;
}

static bool bw8_order(const urma_jfs_wr_t *wr, bool ordered, uint32_t *pending)
{
    urma_jfs_wr_flag_t expected = {0};
    if (!ordered) {
        expected.bs.complete_enable = 1;
    } else {
        expected.bs.comp_order = 1;
        if (wr->flag.bs.place_order == URMA_STRONG_ORDER) {
            expected.bs.place_order = URMA_STRONG_ORDER;
            expected.bs.complete_enable = 1;
            expected.bs.fence = *pending != 0;
            *pending = 0;
        } else {
            expected.bs.place_order = URMA_RELAX_ORDER;
            expected.bs.complete_enable = wr->flag.bs.complete_enable;
            ++*pending;
        }
    }
    return wr->flag.value == expected.value;
}

static int bw8_encode(struct bw8_plan *p, const urma_jfs_wr_t *wrs, uint64_t max_msg)
{
    struct udma_u_jetty_queue shadow = {
        .baseblk_cnt = p->sq->baseblk_cnt, .max_sge_num = p->sq->max_sge_num,
        .baseblk_shift = UDMA_JFS_WQEBB_SHIFT, .trans_mode = URMA_TM_RM
    };
    const bool ordered = wrs[0].flag.bs.comp_order;
    uint32_t pending = 0;
    for (uint32_t i = 0; i < p->count; ++i) {
        urma_jfs_wr_t wr = wrs[i];
        if (wr.opcode != URMA_OPC_READ || wr.tjetty != p->peer ||
            wr.rw.src.num_sge != 1 || wr.rw.dst.num_sge != 1 ||
            !bw8_sge(wr.rw.src.sge, p->source) || !bw8_sge(wr.rw.dst.sge, p->destination) ||
            wr.rw.src.sge->len != wr.rw.dst.sge->len || wr.rw.src.sge->len > max_msg ||
            !bw8_order(&wr, ordered, &pending))
            return EINVAL;
        struct udma_jfs_sqe_ctl *ctl = NULL;
        bool dwqe = false;
        uintptr_t id = 0;
        shadow.pi = 0;
        shadow.wrid = &id;
        struct bw8_block *image = &p->images[p->count + i];
        shadow.qbuf = image;
        shadow.qbuf_curr = image;
        shadow.qbuf_end = image + 1;
        if (udma_u_post_one_wr(to_udma_u_ctx(p->jetty->urma_ctx), &shadow, &wr,
                               &ctl, &dwqe) != URMA_SUCCESS ||
            shadow.pi != 1 || ctl != &image->ctl || image->ctl.opcode != UDMA_OPCODE_READ ||
            image->ctl.sge_num != 1 || !image->ctl.owner)
            return EPROTO;
        p->images[i] = *image;
        p->images[i].ctl.owner = 0;
    }
    return pending ? EINVAL : 0;
}

static void bw8_free_images(struct bw8_plan *p)
{
    if (p->images) {
        explicit_bzero(p->images, (size_t)p->count * 2 * sizeof(*p->images));
        free(p->images);
        p->images = NULL;
    }
}

static void bw8_destroy(struct bw8_plan *p)
{
    bw8_free_images(p);
    free(p);
}

static int bw8_prepare(urma_jetty_t *j, const urma_jfs_wr_t *w, uint32_t count, void **out)
{
    if (!out || *out || !j || !w || !count || count > (1U << 24) || !j->urma_ctx ||
        !j->urma_ctx->dev || !j->urma_ctx->ops ||
        j->urma_ctx->ops->post_jetty_send_wr != udma_u_post_jetty_send_wr ||
        j->jetty_cfg.jfs_cfg.flag.bs.outorder_comp || j->jetty_cfg.jfs_cfg.flag.bs.multi_path ||
        j->jetty_cfg.jfs_cfg.trans_mode != URMA_TM_RM || w->opcode != URMA_OPC_READ ||
        w->rw.src.num_sge != 1 || w->rw.dst.num_sge != 1 ||
        !w->tjetty || w->tjetty->urma_ctx != j->urma_ctx || w->tjetty->trans_mode != URMA_TM_RM ||
        w->tjetty->type != URMA_JETTY || !w->rw.src.sge || !w->rw.dst.sge)
        return EINVAL;
    urma_target_seg_t *src = w->rw.src.sge->tseg, *dst = w->rw.dst.sge->tseg;
    if (!src || !dst || src->token_id || !dst->token_id ||
        src->urma_ctx != j->urma_ctx || dst->urma_ctx != j->urma_ctx ||
        !(src->seg.attr.bs.access & URMA_ACCESS_READ))
        return EACCES;
    struct udma_u_jetty_queue *sq = &to_udma_u_jetty(j)->sq;
    if (sq->trans_mode != URMA_TM_RM || sq->cstm || sq->flush_flag || !sq->db.addr ||
        !sq->max_sge_num || !j->jetty_cfg.jfs_cfg.max_rsge || !j->jetty_cfg.jfs_cfg.max_sge ||
        sq->db_status || sq->need_ring_db || !sq->qbuf || !sq->wrid || sq->pi != sq->ci ||
        sq->baseblk_shift != UDMA_JFS_WQEBB_SHIFT || sq->baseblk_cnt < UDMA_MIN_JFS_WQEBB_CNT ||
        (sq->baseblk_cnt & (sq->baseblk_cnt - 1)) ||
        sq->qbuf_size != (uint64_t)sq->baseblk_cnt * UDMA_JFS_WQEBB ||
        sq->qbuf_end != (uint8_t *)sq->qbuf + sq->qbuf_size || !j->jetty_cfg.jfs_cfg.depth)
        return ENOTSUP;
    urma_device_attr_t attr = {0};
    if (urma_query_device(j->urma_ctx->dev, &attr) != URMA_SUCCESS || !attr.dev_cap.max_msg_size)
        return ENOTSUP;
    struct bw8_plan *p = calloc(1, sizeof(*p));
    if (!p) return ENOMEM;
    p->sq = sq;
    p->jetty = j;
    p->peer = w->tjetty;
    p->source = src;
    p->destination = dst;
    p->count = count;
    p->pi = sq->pi;
    size_t bytes = (size_t)count * 2 * sizeof(*p->images);
    if (posix_memalign((void **)&p->images, UDMA_JFS_WQEBB, bytes)) {
        free(p);
        return ENOMEM;
    }
    memset(p->images, 0, bytes);
    int rc = bw8_encode(p, w, attr.dev_cap.max_msg_size);
    pthread_mutex_lock(&bw8_registry);
    if (!rc && bw8_contains(sq)) rc = EBUSY;
    if (!rc) {
        p->counters.prepared = count;
        p->next = bw8_live;
        bw8_live = p;
        __atomic_add_fetch(&bw8_count, 1U, __ATOMIC_RELEASE);
        *out = p;
    }
    pthread_mutex_unlock(&bw8_registry);
    if (rc) bw8_destroy(p);
    return rc;
}

// Use the encoder's first words for both owner phases. Only the ordered tails may signal.
static int bw8_headers(struct bw8_plan *p, uint32_t group)
{
    for (uint32_t i = 0; i < p->count; ++i) {
        const unsigned tail = (i + 1) % group == 0;
        urma_jfs_wr_flag_t expected = {0};
        expected.bs.comp_order = 1;
        expected.bs.place_order = tail ? URMA_STRONG_ORDER : URMA_RELAX_ORDER;
        expected.bs.fence = tail;
        expected.bs.complete_enable = tail;
        for (unsigned phase = 0; phase < 2; ++phase) {
            const struct udma_jfs_sqe_ctl *ctl = &p->images[phase * p->count + i].ctl;
            uint32_t word;
            memcpy(&word, ctl, sizeof(word));
            if (ctl->owner != phase || ctl->sqe_bb_idx || ctl->flag != expected.value)
                return EINVAL;
            if (i == (tail ? group - 1 : 0)) p->publish[phase][tail] = word;
            if (p->publish[phase][tail] != word) return ENOTSUP;
        }
    }
    return 0;
}

static int bw8_prefill(void *opaque, uint32_t mode, uint32_t group, uint32_t rank, uint32_t *slots)
{
    struct bw8_plan *p = opaque;
    if (!p || !slots || rank >= 8 || (mode != BW8_TAIL_ID && mode != BW8_STATIC_ID) ||
        group < 2 || p->count % group) return EINVAL;
    if (__atomic_test_and_set(&p->busy, __ATOMIC_ACQUIRE)) return EBUSY;
    struct udma_u_jetty_queue *sq = p->sq;
    if (!sq->lock_free) pthread_spin_lock(&sq->lock);
    const uint32_t ring = sq->baseblk_cnt;
    int rc = 0;
    if (p->group || !p->images || p->counters.posts || sq->pi || sq->ci || sq->flush_flag ||
        sq->db_status || sq->need_ring_db || sq->qbuf_curr != sq->qbuf) {
        rc = EBUSY;
#ifdef UDMA_CCU_SQE_BB_CNT
    } else if (sq->is_wqe_lock_buf_jetty) {
        rc = ENOTSUP;
#endif
    } else if (sq->pi_type || ring > 65536 || sq->baseblk_mask != ring - 1 || ring % p->count ||
               (uintptr_t)sq->qbuf % UDMA_JFS_WQEBB || group > p->jetty->jetty_cfg.jfs_cfg.depth) {
        rc = ENOTSUP;
    } else {
        rc = bw8_headers(p, group);
    }
    if (!rc) {
        // PI=CI=0. The first traversal expects owner=1. Nothing is live until post.
        for (uint32_t i = 0; i < ring; i += p->count)
            memcpy((uint8_t *)sq->qbuf + i * UDMA_JFS_WQEBB, p->images, p->count * sizeof(*p->images));
        for (uint32_t i = 0; i < ring; ++i) sq->wrid[i] = bw8_slot_id(rank, i);
        UDMA_TO_DEVICE_BARRIER();
        p->group = group;
        p->counters.reuse = mode;
        p->counters.ring_slots = p->counters.prefilled = *slots = ring;
        bw8_free_images(p);
    }
    if (!sq->lock_free) pthread_spin_unlock(&sq->lock);
    __atomic_clear(&p->busy, __ATOMIC_RELEASE);
    return rc;
}

static inline void bw8_publish(struct bw8_plan *p, uint32_t offset, uint32_t index, uint32_t n,
                               uint32_t owner, uint64_t first_id)
{
    struct udma_u_jetty_queue *sq = p->sq;
    const uint32_t *header = p->publish[owner];
    uint8_t *base = sq->qbuf_curr;
    uint32_t i = 0, next = (p->group - 1) & ~offset;
    while (i < n) {
        const uint32_t stop = UDMA_MIN(n, next);
        for (; i < stop; ++i)
            __atomic_store_n((uint32_t *)(base + i * UDMA_JFS_WQEBB), header[0], __ATOMIC_RELAXED);
        if (i == n) break;
        if (p->counters.reuse == BW8_TAIL_ID) {
            sq->wrid[index + i] = first_id + i;
            ++p->counters.wrid_stores;
        }
        __atomic_store_n((uint32_t *)(base + i * UDMA_JFS_WQEBB), header[1], __ATOMIC_RELAXED);
        next += p->group;
        ++i;
    }
    p->counters.owner_stores += n;
}

// Each span stays within one owner generation. No SQ memory is modified until the entire post fits.
static void bw8_copy(struct bw8_plan *p, uint32_t offset, uint32_t n, uint64_t first_id)
{
    struct udma_u_jetty_queue *sq = p->sq;
    const uint32_t index = sq->pi & (sq->baseblk_cnt - 1);
    const uint32_t owner = !(sq->pi & sq->baseblk_cnt);
    uint32_t size = n * UDMA_JFS_WQEBB;
    if (p->group) {
        bw8_publish(p, offset, index, n, owner, first_id);
    } else {
        memcpy(sq->qbuf_curr, &p->images[owner * p->count + offset], size);
        for (uint32_t i = 0; i < n; ++i) sq->wrid[index + i] = first_id + i;
    }
    sq->qbuf_curr = udma_inc_ptr_wrap(sq->qbuf_curr, size, sq->qbuf, sq->qbuf_end);
    sq->pi += n;
    p->counters.wraps += index + n == sq->baseblk_cnt;
}

static int bw8_post(void *opaque, uint32_t offset, uint32_t n, uint64_t first_id)
{
    struct bw8_plan *p = opaque;
    if (!p) return EINVAL;
    if (__atomic_test_and_set(&p->busy, __ATOMIC_ACQUIRE)) return EBUSY;
    struct udma_u_jetty_queue *sq = p->sq;
    if (!sq->lock_free) pthread_spin_lock(&sq->lock);
    const uint32_t index = sq->pi & (sq->baseblk_cnt - 1);
    const uint32_t used = sq->pi - sq->ci;
    const uint32_t depth = p->jetty->jetty_cfg.jfs_cfg.depth;
    int rc = 0;
    if (!n || offset != p->cursor || n > p->count - p->cursor || n - 1 > UINT64_MAX - first_id) {
        rc = EINVAL;
    } else if (sq->flush_flag || sq->pi != p->pi ||
               sq->qbuf_curr != (uint8_t *)sq->qbuf + index * UDMA_JFS_WQEBB) {
        rc = EIO;
    } else if (sq->db_status || sq->need_ring_db) {
        ++p->counters.deferred;
        rc = EBUSY;
    } else if ((p->group && (used > p->count || n > p->count - used)) ||
               used > depth || n > depth - used || used > sq->baseblk_cnt ||
               n > sq->baseblk_cnt - used || udma_sq_overflow(sq, n)) {
        rc = EAGAIN;
    } else {
        uint32_t head = UDMA_MIN(n, sq->baseblk_cnt - index);
        bw8_copy(p, offset, head, first_id);
        if (head < n) bw8_copy(p, offset + head, n - head, first_id + head);
        UDMA_TO_DEVICE_BARRIER();
        udma_update_sq_db(sq);
        p->pi = sq->pi;
        p->cursor = offset + n == p->count ? 0 : offset + n;
        ++p->counters.posts;
        ++p->counters.doorbells;
        p->counters.wrs += n;
    }
    if (rc) ++p->counters.rejected;
    if (!sq->lock_free) pthread_spin_unlock(&sq->lock);
    __atomic_clear(&p->busy, __ATOMIC_RELEASE);
    return rc;
}

static int bw8_get_stats(void *opaque, bw8_stats *out)
{
    struct bw8_plan *p = opaque;
    if (!p || !out) return EINVAL;
    if (__atomic_test_and_set(&p->busy, __ATOMIC_ACQUIRE)) return EBUSY;
    *out = p->counters;
    __atomic_clear(&p->busy, __ATOMIC_RELEASE);
    return 0;
}

static int bw8_release(void *opaque)
{
    struct bw8_plan *p = opaque;
    pthread_mutex_lock(&bw8_registry);
    struct bw8_plan **link = &bw8_live;
    while (*link && *link != p) link = &(*link)->next;
    if (!*link || __atomic_test_and_set(&p->busy, __ATOMIC_ACQUIRE)) {
        pthread_mutex_unlock(&bw8_registry);
        return EBUSY;
    }
    if (p->sq->pi != p->sq->ci || p->sq->need_ring_db || p->sq->flush_flag) {
        __atomic_clear(&p->busy, __ATOMIC_RELEASE);
        pthread_mutex_unlock(&bw8_registry);
        return EBUSY;
    }
    *link = p->next;
    __atomic_sub_fetch(&bw8_count, 1U, __ATOMIC_RELEASE);
    pthread_mutex_unlock(&bw8_registry);
    bw8_destroy(p);
    return 0;
}

int bw8_provider_v1(size_t api_size, size_t stats_size, size_t wr_size, size_t jetty_size, bw8_api *api)
{
    const char *exclusive = getenv("HS_BW8_EXCLUSIVE");
    if (!exclusive || strcmp(exclusive, "1")) return ENOTSUP;
    if (!api || api_size != sizeof(*api) || stats_size != sizeof(bw8_stats) ||
        wr_size != sizeof(urma_jfs_wr_t) || jetty_size != sizeof(urma_jetty_t)) return EPROTO;
    *api = (bw8_api){bw8_prepare, bw8_post, bw8_get_stats, bw8_release, bw8_prefill};
    return 0;
}
